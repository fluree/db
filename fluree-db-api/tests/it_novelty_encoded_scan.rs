//! A scan over an index with novelty pending binds subjects and IRI objects
//! by id, as it does over the index alone. A subject minted since the last
//! index carries the id the dictionary novelty gave it, which every reader of
//! the binding decodes or compares through the same dictionaries.
//!
//! Each query here runs over the index plus a novelty tail, in one graph and
//! across graphs of the ledger (a graph the writes touched beside one they
//! did not), asserts explicit rows, then runs again over the same ledger
//! fully reindexed.

#![cfg(feature = "native")]

use crate::support::{normalize_rows, placement};
use fluree_db_api::{Fluree, FlureeBuilder, GraphDb, LedgerHandle, QueryInput, ReindexOptions};
use fluree_db_query::Binding;
use serde_json::{json, Value};

const P: &str = "PREFIX ex: <http://example.org/>\n";

/// The default graph and two named graphs, joined by refs.
const BASE: &str = r#"
    @prefix ex: <http://example.org/> .
    ex:a ex:p ex:b ; ex:name "a" .
    ex:b ex:name "b" .
    GRAPH <urn:g1> { ex:b ex:q ex:c . ex:c ex:name "c" . }
    GRAPH <urn:g2> { ex:c ex:r ex:a . }
"#;

/// Written after the index, as an upsert: a subject's values of a predicate
/// are the ones listed. `ex:n1` and `ex:n2` exist only in novelty; the
/// default graph and `urn:g2` take the writes, `urn:g1` takes none.
const TAIL: &str = r#"
    @prefix ex: <http://example.org/> .
    ex:n1 ex:p ex:n2 ; ex:name "n1" .
    ex:a ex:p ex:b, ex:n2 .
    ex:n2 ex:name "n2" .
    GRAPH <urn:g2> { ex:n2 ex:r ex:n1 . ex:b ex:r ex:n2 . }
"#;

async fn upsert(fluree: &Fluree, handle: &LedgerHandle, trig: &str) {
    fluree
        .stage(handle)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("upsert");
}

/// `ledger_id` holding [`BASE`] indexed and [`TAIL`] in novelty. `dedicated`
/// gives each named graph trees of its own; otherwise they are pooled.
async fn ledger(fluree: &Fluree, ledger_id: &str, dedicated: bool) -> LedgerHandle {
    fluree.create_ledger(ledger_id).await.expect("create");
    let handle = fluree.ledger_cached(ledger_id).await.expect("cache");
    let pin = if dedicated {
        placement::dedicated_named_graphs_trig(ledger_id)
    } else {
        String::new()
    };
    upsert(fluree, &handle, &format!("{BASE}\n{pin}")).await;
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("index");
    fluree.disconnect_ledger(ledger_id).await;
    let handle = fluree.ledger_cached(ledger_id).await.expect("reload");
    upsert(fluree, &handle, TAIL).await;
    handle
}

async fn view(handle: &LedgerHandle) -> GraphDb {
    GraphDb::from_ledger_state(&handle.snapshot().await.to_ledger_state())
}

async fn rows(fluree: &Fluree, view: &GraphDb, sparql: &str) -> Vec<Value> {
    let sparql = format!("{P}{sparql}");
    let result = fluree
        .query(view, QueryInput::Sparql(&sparql))
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
    normalize_rows(&result.to_jsonld(&view.snapshot).expect("to_jsonld"))
}

/// `(query, rows)`. Rows are in [`normalize_rows`] order.
fn cases() -> Vec<(&'static str, Value)> {
    vec![
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o }",
            json!([["ex:a", "ex:b"], ["ex:a", "ex:n2"], ["ex:n1", "ex:n2"]]),
        ),
        (
            "SELECT ?s ?n WHERE { ?s ex:p ?o . ?o ex:name ?n }",
            json!([["ex:a", "b"], ["ex:a", "n2"], ["ex:n1", "n2"]]),
        ),
        // A graph the writes touched into one they did not: a novelty-only
        // subject matches nothing there.
        (
            "SELECT ?s ?o ?c WHERE { ?s ex:p ?o . GRAPH <urn:g1> { ?o ex:q ?c } }",
            json!([["ex:a", "ex:b", "ex:c"]]),
        ),
        // The untouched graph into a touched one.
        (
            "SELECT ?b ?x WHERE { GRAPH <urn:g1> { ?b ex:q ?c } GRAPH <urn:g2> { ?c ex:r ?x } }",
            json!([["ex:b", "ex:a"]]),
        ),
        // Novelty-only subjects across two touched graphs.
        (
            "SELECT ?s ?o ?x WHERE { ?s ex:p ?o . GRAPH <urn:g2> { ?o ex:r ?x } }",
            json!([
                ["ex:a", "ex:b", "ex:n2"],
                ["ex:a", "ex:n2", "ex:n1"],
                ["ex:n1", "ex:n2", "ex:n1"]
            ]),
        ),
        (
            "SELECT ?s ?o ?x WHERE { ?s ex:p ?o OPTIONAL { GRAPH <urn:g1> { ?o ex:q ?x } } }",
            json!([
                ["ex:a", "ex:b", "ex:c"],
                ["ex:a", "ex:n2", null],
                ["ex:n1", "ex:n2", null]
            ]),
        ),
        (
            "SELECT ?g ?s WHERE { GRAPH ?g { ?s ex:r ?o } }",
            json!([["urn:g2", "ex:b"], ["urn:g2", "ex:c"], ["urn:g2", "ex:n2"]]),
        ),
        // The union of the three graphs as the default graph.
        (
            "SELECT DISTINCT ?s FROM <urn:default> FROM <urn:g1> FROM <urn:g2> WHERE { ?s ?p ?o }",
            json!([["ex:a"], ["ex:b"], ["ex:c"], ["ex:n1"], ["ex:n2"]]),
        ),
        (
            "SELECT ?x ?y ?z FROM <urn:default> FROM <urn:g1> FROM <urn:g2> \
             WHERE { ?x ex:p ?y . ?y ex:r ?z }",
            json!([
                ["ex:a", "ex:b", "ex:n2"],
                ["ex:a", "ex:n2", "ex:n1"],
                ["ex:n1", "ex:n2", "ex:n1"]
            ]),
        ),
        // Equality surfaces over a novelty-only id against a decoded term.
        (
            "SELECT ?s WHERE { VALUES ?o { ex:n2 } ?s ex:p ?o }",
            json!([["ex:a"], ["ex:n1"]]),
        ),
        (
            "SELECT ?s WHERE { ?s ex:p ?o FILTER(?o = ex:n2) }",
            json!([["ex:a"], ["ex:n1"]]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o FILTER(?o IN (ex:n2, ex:c)) }",
            json!([["ex:a", "ex:n2"], ["ex:n1", "ex:n2"]]),
        ),
        (
            "SELECT ?s WHERE { ?s ex:p ?o FILTER(sameTerm(?s, ex:n1)) }",
            json!([["ex:n1"]]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o FILTER(STRENDS(STR(?o), \"n2\")) }",
            json!([["ex:a", "ex:n2"], ["ex:n1", "ex:n2"]]),
        ),
        (
            "SELECT ?o (COUNT(?s) AS ?n) WHERE { ?s ex:p ?o } GROUP BY ?o",
            json!([["ex:b", 1], ["ex:n2", 2]]),
        ),
        (
            "SELECT (COUNT(DISTINCT ?o) AS ?n) WHERE { { ?s ex:p ?o } UNION { VALUES ?o { ex:n2 ex:b } } }",
            json!([[2]]),
        ),
        (
            "SELECT DISTINCT ?o WHERE { { ?s ex:p ?o } UNION { VALUES ?o { ex:n2 ex:c } } }",
            json!([["ex:b"], ["ex:c"], ["ex:n2"]]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o MINUS { GRAPH <urn:g2> { ?o ex:r ?x } } }",
            json!([]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o MINUS { VALUES ?o { ex:n2 } } }",
            json!([["ex:a", "ex:b"]]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p ?o FILTER NOT EXISTS { GRAPH <urn:g2> { ?o ex:r ex:n1 } } }",
            json!([["ex:a", "ex:b"]]),
        ),
        (
            "SELECT (MAX(?o) AS ?m) (MIN(?s) AS ?n) WHERE { ?s ex:p ?o }",
            json!([["ex:n2", "ex:a"]]),
        ),
        (
            "SELECT ?s ?o WHERE { ?s ex:p+ ?o }",
            json!([["ex:a", "ex:b"], ["ex:a", "ex:n2"], ["ex:n1", "ex:n2"]]),
        ),
        (
            "SELECT ?s ?n WHERE { { SELECT ?s ?o WHERE { ?s ex:p ?o } } ?o ex:name ?n }",
            json!([["ex:a", "b"], ["ex:a", "n2"], ["ex:n1", "n2"]]),
        ),
        (
            "SELECT ?o WHERE { ?s ex:p ?o } ORDER BY DESC(?o) LIMIT 1",
            json!([["ex:n2"]]),
        ),
    ]
}

/// The default graph's own name, which `FROM` needs beside named graphs.
fn with_default_graph(sparql: &str, ledger_id: &str) -> String {
    sparql.replace("<urn:default>", &format!("<{ledger_id}>"))
}

async fn check_cases(fluree: &Fluree, ledger_id: &str, dedicated: bool) {
    let handle = ledger(fluree, ledger_id, dedicated).await;

    let mut failures: Vec<String> = Vec::new();
    let novelty = view(&handle).await;
    for (sparql, want) in cases() {
        let sparql = with_default_graph(sparql, ledger_id);
        let got = rows(fluree, &novelty, &sparql).await;
        if got != normalize_rows(&want) {
            failures.push(format!("novelty: {sparql}\n  got  {got:?}\n  want {want}"));
        }
    }

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree.disconnect_ledger(ledger_id).await;
    let handle = fluree.ledger_cached(ledger_id).await.expect("reload");
    let indexed = view(&handle).await;
    for (sparql, want) in cases() {
        let sparql = with_default_graph(sparql, ledger_id);
        let got = rows(fluree, &indexed, &sparql).await;
        if got != normalize_rows(&want) {
            failures.push(format!("indexed: {sparql}\n  got  {got:?}\n  want {want}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test]
async fn novelty_ids_join_and_compare_across_pooled_graphs() {
    let fluree = FlureeBuilder::memory().build_memory();
    check_cases(&fluree, "it/novelty-encoded-scan-pooled:main", false).await;
}

#[tokio::test]
async fn novelty_ids_join_and_compare_across_dedicated_graphs() {
    let fluree = FlureeBuilder::memory().build_memory();
    check_cases(&fluree, "it/novelty-encoded-scan-dedicated:main", true).await;
}

/// The scan binds a subject and an IRI object by id with novelty pending, a
/// novelty-only one included, and a literal decoded.
#[tokio::test]
async fn a_scan_under_novelty_binds_iris_by_id() {
    let fluree = FlureeBuilder::memory().build_memory();
    const LEDGER: &str = "it/novelty-encoded-scan-form:main";
    let handle = ledger(&fluree, LEDGER, false).await;
    let view = view(&handle).await;
    let gv = view.binary_graph().expect("an indexed view");

    let sparql = format!("{P}SELECT ?s ?o WHERE {{ ?s ex:p ?o }}");
    let of_view = fluree
        .query(&view, QueryInput::Sparql(&sparql))
        .await
        .expect("query");
    // The same ledger as a dataset's one member, which a query through the
    // connection reads.
    let of_dataset = fluree
        .query_connection(&json!({
            "@context": {"ex": "http://example.org/"},
            "from": LEDGER,
            "select": ["?s", "?o"],
            "where": {"@id": "?s", "ex:p": "?o"}
        }))
        .await
        .expect("dataset query");
    for (label, result) in [("view", &of_view), ("dataset", &of_dataset)] {
        let (mut cells, mut novelty_only) = (0, 0);
        for batch in &result.batches {
            for var in batch.schema().to_vec() {
                for row in 0..batch.len() {
                    let binding = batch.get(row, var).expect("bound");
                    let Binding::EncodedSid { s_id, .. } = binding else {
                        panic!("{label}: a subject or IRI object bound decoded: {binding:?}");
                    };
                    cells += 1;
                    // The persisted dictionary alone cannot name it.
                    if gv.store().resolve_subject_iri(*s_id).is_err() {
                        novelty_only += 1;
                    }
                }
            }
        }
        assert_eq!(cells, 6, "{label}");
        assert_eq!(novelty_only, 3, "{label}: ex:n1 once and ex:n2 twice");
    }

    let sparql = format!("{P}SELECT ?n WHERE {{ ?s ex:name ?n }}");
    let result = fluree
        .query(&view, QueryInput::Sparql(&sparql))
        .await
        .expect("query");
    for batch in &result.batches {
        for var in batch.schema().to_vec() {
            for row in 0..batch.len() {
                let binding = batch.get(row, var).expect("bound");
                assert!(
                    matches!(binding, Binding::Lit { .. }),
                    "a literal under novelty bound encoded: {binding:?}"
                );
            }
        }
    }
}

/// One ledger held at two times: each time reads its own dictionary novelty,
/// so an id minted after the earlier time must not reach a scope that reads
/// the earlier one, nor leave the later one for a reader of the earlier.
#[tokio::test]
async fn novelty_ids_do_not_cross_between_two_times_of_one_ledger() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/novelty-encoded-scan-times:main";
    let handle = ledger(&fluree, ledger_id, false).await;
    let earlier = handle.snapshot().await.to_ledger_state().t();
    upsert(
        &fluree,
        &handle,
        r#"@prefix ex: <http://example.org/> .
           ex:n1 ex:p ex:n2, ex:n3 . ex:n3 ex:name "n3" . ex:n2 ex:name "n2 again" ."#,
    )
    .await;

    let context = json!({"ex": "http://example.org/"});
    let at = |t: Option<i64>| match t {
        Some(t) => format!("{ledger_id}@t:{t}"),
        None => ledger_id.to_string(),
    };
    let run = |query: Value| {
        let fluree = &fluree;
        async move {
            let result = fluree
                .query_from()
                .jsonld(&query)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            normalize_rows(&result)
        }
    };

    // The latest state outside, the earlier inside: `ex:n3` is not there.
    let got = run(json!({
        "@context": context,
        "from": at(None),
        "fromNamed": {"earlier": {"@id": at(Some(earlier))}},
        "select": ["?s", "?o", "?n"],
        "where": [
            {"@id": "?s", "ex:p": "?o"},
            ["graph", "earlier", {"@id": "?o", "ex:name": "?n"}]
        ]
    }))
    .await;
    assert_eq!(
        got,
        normalize_rows(&json!([
            ["ex:a", "ex:b", "b"],
            ["ex:a", "ex:n2", "n2"],
            ["ex:n1", "ex:n2", "n2"]
        ]))
    );

    // The earlier state outside, the latest inside: `ex:n3` leaves the scope
    // and is formatted by a reader of the earlier state.
    let got = run(json!({
        "@context": context,
        "from": at(Some(earlier)),
        "fromNamed": {"latest": {"@id": at(None)}},
        "select": ["?s", "?o"],
        "where": [
            ["graph", "latest", {"@id": "?s", "ex:p": "?o"}]
        ]
    }))
    .await;
    assert_eq!(
        got,
        normalize_rows(&json!([
            ["ex:a", "ex:b"],
            ["ex:a", "ex:n2"],
            ["ex:n1", "ex:n2"],
            ["ex:n1", "ex:n3"]
        ]))
    );

    // Both times as one default graph.
    let got = run(json!({
        "@context": context,
        "from": [at(Some(earlier)), at(None)],
        "select": ["?s", "?n"],
        "where": [{"@id": "?s", "ex:p": "?o"}, {"@id": "?o", "ex:name": "?n"}]
    }))
    .await;
    assert_eq!(
        got,
        normalize_rows(&json!([
            ["ex:a", "b"],
            ["ex:a", "n2"],
            ["ex:a", "n2 again"],
            ["ex:n1", "n2"],
            ["ex:n1", "n2 again"],
            ["ex:n1", "n3"]
        ]))
    );
}
