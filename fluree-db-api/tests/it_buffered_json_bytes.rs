//! `execute_formatted_json_bytes` writes the bytes `serde_json` writes for
//! `execute_formatted`'s value, on every builder, whether the answer is
//! written by the string formatter (a non-pretty SELECT in a JSON format) or
//! still built as a tree (ASK, CONSTRUCT, selectOne, hydration, Cypher JSON),
//! and whether the rows come from novelty, the index or both. So does every
//! other route that writes an answer as text: the tracked terminals, the
//! graph builder, the dataset route's runner, policy-scoped queries and a
//! multi-query envelope.

use crate::support;
use fluree_db_api::query::multi::MultiQueryRequest;
use fluree_db_api::{DataSetDb, FlureeBuilder, FormatterConfig, GraphDb, QueryExecutionOptions};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;

const LEDGER: &str = "it/buffered-json-bytes:main";
const OTHER: &str = "it/buffered-json-bytes-other:main";

const DATA: &str = r#"
@prefix ex: <http://example.org/ns/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
ex:a a ex:Thing ;
    ex:name "Alpha \"quoted\"\n\ttab \\ slash é ✓ \u0001" ;
    ex:label "colour"@en-GB , "couleur"@fr ;
    ex:int 42 , -7 ;
    ex:dec 3.25 ;
    ex:dbl 1.0e300 , 2.5e-8 , "NaN"^^xsd:double , "INF"^^xsd:double ;
    ex:big 123456789012345678901234567890 ;
    ex:flag true ;
    ex:day "2024-02-29"^^xsd:date ;
    ex:when "2024-02-29T12:34:56.789Z"^^xsd:dateTime ;
    ex:json "{\"k\":[1,2,{\"z\":null}]}"^^rdf:JSON ;
    ex:knows ex:b , [ ex:name "anon" ] ;
    ex:custom "x"^^<http://other.example/dt> .
ex:b a ex:Thing ;
    ex:name "Beta" ;
    ex:int 1 ;
    ex:knows ex:a .
"#;

const MORE: &str = r#"
@prefix ex: <http://example.org/ns/> .
ex:c a ex:Thing ; ex:name "Gamma" ; ex:int 3 ; ex:knows ex:a .
"#;

fn sparql_queries() -> Vec<(&'static str, String, Option<FormatterConfig>)> {
    let p = "PREFIX ex: <http://example.org/ns/> PREFIX o: <http://other.example/> ";
    let q = |s: &str| format!("{p}{s}");
    vec![
        ("spo", q("SELECT ?s ?p ?o WHERE { ?s ?p ?o }"), None),
        (
            "ordered",
            q("SELECT ?s ?n WHERE { ?s ex:name ?n } ORDER BY DESC(?n) LIMIT 2"),
            None,
        ),
        (
            "optional_unbound",
            q("SELECT * WHERE { ?s a ex:Thing OPTIONAL { ?s ex:dec ?d } }"),
            None,
        ),
        (
            "computed",
            q(
                "SELECT ?s (IRI(\"http://other.example/x\") AS ?made) (COUNT(?o) AS ?n) \
               WHERE { ?s ex:knows ?o } GROUP BY ?s",
            ),
            None,
        ),
        ("ask", q("ASK { ex:a ex:int 42 }"), None),
        (
            "construct",
            q("CONSTRUCT { ?s ex:seen ?o } WHERE { ?s ex:knows ?o }"),
            None,
        ),
        (
            "as_jsonld",
            q("SELECT ?s ?o WHERE { ?s ex:label ?o }"),
            Some(FormatterConfig::jsonld()),
        ),
        (
            "as_typed",
            q("SELECT ?s ?o WHERE { ?s ?p ?o }"),
            Some(FormatterConfig::typed_json()),
        ),
        (
            "compact_iris",
            q("SELECT ?s ?o WHERE { ?s ex:knows ?o }"),
            Some(FormatterConfig::sparql_json().with_compact_iris()),
        ),
        (
            "agent_json",
            q("SELECT ?s ?o WHERE { ?s ex:int ?o } ORDER BY ?s ?o"),
            Some(FormatterConfig::agent_json()),
        ),
        (
            "agent_json_truncated",
            q("SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o"),
            Some(FormatterConfig::agent_json().with_max_bytes(120)),
        ),
    ]
}

fn jsonld_queries() -> Vec<(&'static str, JsonValue, Option<FormatterConfig>)> {
    let ctx = json!({"ex": "http://example.org/ns/", "xsd": "http://www.w3.org/2001/XMLSchema#"});
    vec![
        (
            "spo",
            json!({"@context": ctx, "select": ["?s", "?p", "?o"],
                   "where": {"@id": "?s", "?p": "?o"}}),
            None,
        ),
        (
            "scalar",
            json!({"@context": ctx, "select": "?n", "where": {"@id": "?s", "ex:name": "?n"},
                   "orderBy": "?n"}),
            None,
        ),
        (
            "select_one",
            json!({"@context": ctx, "selectOne": ["?s", "?n"],
                   "where": {"@id": "?s", "ex:name": "?n"}}),
            None,
        ),
        (
            "hydration",
            json!({"@context": ctx, "select": {"?s": ["*"]},
                   "where": {"@id": "?s", "@type": "ex:Thing"}}),
            None,
        ),
        (
            "grouped",
            json!({"@context": ctx, "select": ["?s", "(count ?o)"],
                   "where": {"@id": "?s", "ex:knows": "?o"}, "groupBy": "?s"}),
            None,
        ),
        (
            "as_sparql_json",
            json!({"@context": ctx, "select": ["?s", "?o"],
                   "where": {"@id": "?s", "ex:int": "?o"}}),
            Some(FormatterConfig::sparql_json()),
        ),
        (
            "cypher_json",
            json!({"@context": ctx, "select": ["?s", "?o"],
                   "where": {"@id": "?s", "ex:int": "?o"}}),
            Some(FormatterConfig::cypher_json()),
        ),
    ]
}

/// The two terminals agree on every query, on a view.
async fn check_view(fluree: &fluree_db_api::Fluree, graph: &GraphDb, state: &str) {
    for (name, sparql, config) in sparql_queries() {
        let tree = {
            let b = graph.query(fluree).sparql(&sparql);
            let b = match &config {
                Some(c) => b.format(c.clone()),
                None => b,
            };
            b.execute_formatted().await.expect(name)
        };
        let bytes = {
            let b = graph.query(fluree).sparql(&sparql);
            let b = match &config {
                Some(c) => b.format(c.clone()),
                None => b,
            };
            b.execute_formatted_json_bytes().await.expect(name)
        };
        if name == "construct" {
            // Both terminals build this tree. Its `@context` key order is not
            // stable from one execution to the next on an indexed ledger, so
            // compare it as a value.
            let text = String::from_utf8(bytes).unwrap();
            if text != serde_json::to_string(&tree).unwrap() {
                eprintln!("{state}: construct @context order differs between two executions");
            }
            assert_eq!(
                serde_json::from_str::<JsonValue>(&text).unwrap(),
                tree,
                "{state}: view sparql {name}"
            );
            continue;
        }
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            serde_json::to_string(&tree).unwrap(),
            "{state}: view sparql {name}"
        );
    }
    for (name, query, config) in jsonld_queries() {
        let tree = {
            let b = graph.query(fluree).jsonld(&query);
            let b = match &config {
                Some(c) => b.format(c.clone()),
                None => b,
            };
            b.execute_formatted().await.expect(name)
        };
        let bytes = {
            let b = graph.query(fluree).jsonld(&query);
            let b = match &config {
                Some(c) => b.format(c.clone()),
                None => b,
            };
            b.execute_formatted_json_bytes().await.expect(name)
        };
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            serde_json::to_string(&tree).unwrap(),
            "{state}: view jsonld {name}"
        );
    }
}

/// The two terminals agree on the FROM-driven builder: SPARQL `FROM`, a
/// JSON-LD `from` of one ledger, and of two (a dataset target).
async fn check_from(fluree: &fluree_db_api::Fluree, state: &str) {
    for (name, sparql, config) in sparql_queries() {
        let sparql = sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
        let sparql = if name == "ask" || name == "construct" {
            continue;
        } else {
            sparql
        };
        let run = |bytes: bool| {
            let config = config.clone();
            let sparql = sparql.clone();
            async move {
                let b = fluree.query_from().sparql(&sparql);
                let b = match config {
                    Some(c) => b.format(c),
                    None => b,
                };
                if bytes {
                    String::from_utf8(b.execute_formatted_json_bytes().await.expect(name)).unwrap()
                } else {
                    serde_json::to_string(&b.execute_formatted().await.expect(name)).unwrap()
                }
            }
        };
        assert_eq!(
            run(true).await,
            run(false).await,
            "{state}: from sparql {name}"
        );
    }
    for from in [json!(LEDGER), json!([LEDGER, OTHER])] {
        for (name, mut query, config) in jsonld_queries() {
            query["from"] = from.clone();
            let run = |bytes: bool| {
                let config = config.clone();
                let query = query.clone();
                async move {
                    let b = fluree.query_from().jsonld(&query);
                    let b = match config {
                        Some(c) => b.format(c),
                        None => b,
                    };
                    if bytes {
                        String::from_utf8(b.execute_formatted_json_bytes().await.expect(name))
                            .unwrap()
                    } else {
                        serde_json::to_string(&b.execute_formatted().await.expect(name)).unwrap()
                    }
                }
            };
            assert_eq!(
                run(true).await,
                run(false).await,
                "{state}: from jsonld {name} over {from}"
            );
        }
    }
}

#[tokio::test]
async fn json_bytes_match_the_tree_on_every_builder() {
    let fluree = FlureeBuilder::memory().build_memory();
    for id in [LEDGER, OTHER] {
        fluree.create_ledger(id).await.expect("create");
        fluree
            .graph(id)
            .transact()
            .insert_turtle(DATA)
            .commit()
            .await
            .expect("insert");
    }

    let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    check_view(&fluree, &graph, "novelty").await;
    check_from(&fluree, "novelty").await;

    for id in [LEDGER, OTHER] {
        support::rebuild_and_publish_index(&fluree, id).await;
    }
    let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    check_view(&fluree, &graph, "indexed").await;
    check_from(&fluree, "indexed").await;

    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(MORE)
        .commit()
        .await
        .expect("insert more");
    let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    check_view(&fluree, &graph, "index+novelty").await;
    check_from(&fluree, "index+novelty").await;
}

/// The dataset builder's two terminals agree, over a two-ledger default graph.
async fn check_dataset(fluree: &fluree_db_api::Fluree, state: &str) {
    let dataset = DataSetDb::new()
        .with_default(support::graphdb_from_ledger(
            &fluree.ledger(LEDGER).await.unwrap(),
        ))
        .with_default(support::graphdb_from_ledger(
            &fluree.ledger(OTHER).await.unwrap(),
        ));
    for (name, sparql, config) in sparql_queries() {
        if name == "construct" {
            continue;
        }
        let run = |bytes: bool| {
            let config = config.clone();
            let sparql = sparql.clone();
            let dataset = &dataset;
            async move {
                let b = dataset.query(fluree).sparql(&sparql);
                let b = match config {
                    Some(c) => b.format(c),
                    None => b,
                };
                if bytes {
                    String::from_utf8(b.execute_formatted_json_bytes().await.expect(name)).unwrap()
                } else {
                    serde_json::to_string(&b.execute_formatted().await.expect(name)).unwrap()
                }
            }
        };
        assert_eq!(
            run(true).await,
            run(false).await,
            "{state}: dataset sparql {name}"
        );
    }
}

/// The graph builder (`fluree.graph(id).query()`, which the server falls
/// back to for an id that names a graph source) agrees with its tree.
async fn check_graph_builder(fluree: &fluree_db_api::Fluree, state: &str) {
    for (name, sparql, config) in sparql_queries() {
        if name == "construct" {
            continue;
        }
        let run = |bytes: bool| {
            let config = config.clone();
            let sparql = sparql.clone();
            async move {
                let g = fluree.graph(LEDGER);
                let b = g.query().sparql(&sparql);
                let b = match config {
                    Some(c) => b.format(c),
                    None => b,
                };
                if bytes {
                    String::from_utf8(b.execute_formatted_json_bytes().await.expect(name)).unwrap()
                } else {
                    serde_json::to_string(&b.execute_formatted().await.expect(name)).unwrap()
                }
            }
        };
        assert_eq!(
            run(true).await,
            run(false).await,
            "{state}: graph builder sparql {name}"
        );
    }
}

/// `text` (a tracked response) and `value` agree once the time each took is
/// set aside: everything else, key order included, is the same bytes.
fn assert_same_but_time(text: &str, value: &JsonValue, what: &str) {
    let mut a: JsonValue = serde_json::from_str(text).expect(what);
    let mut b = value.clone();
    for v in [&mut a, &mut b] {
        if let Some(time) = v.get_mut("time") {
            *time = json!("-");
        }
    }
    assert_eq!(
        serde_json::to_string(&a).unwrap(),
        serde_json::to_string(&b).unwrap(),
        "{what}"
    );
}

fn view_format<'a>(
    b: fluree_db_api::ViewQueryBuilder<'a>,
    config: &Option<FormatterConfig>,
) -> fluree_db_api::ViewQueryBuilder<'a> {
    match config {
        Some(c) => b.format(c.clone()),
        None => b,
    }
}

fn from_format<'a>(
    b: fluree_db_api::FromQueryBuilder<'a>,
    config: &Option<FormatterConfig>,
) -> fluree_db_api::FromQueryBuilder<'a> {
    match config {
        Some(c) => b.format(c.clone()),
        None => b,
    }
}

/// The tracked terminals agree: `execute_tracked_json`'s result is the text
/// `serde_json` writes for `execute_tracked`'s result, and its response
/// pieces are that response, on the view, FROM and dataset builders.
async fn check_tracked(fluree: &fluree_db_api::Fluree, graph: &GraphDb, state: &str) {
    for (name, sparql, config) in sparql_queries() {
        if name == "construct" {
            continue;
        }
        let with = |b| view_format(b, &config);
        let tree = with(graph.query(fluree).sparql(&sparql).track_all())
            .execute_tracked()
            .await
            .expect(name);
        let text = with(graph.query(fluree).sparql(&sparql).track_all())
            .execute_tracked_json()
            .await
            .expect(name);
        assert_eq!(
            text.result(),
            serde_json::to_string(&tree.result).unwrap(),
            "{state}: tracked view sparql {name}"
        );
        let parts = text.into_response_parts().expect(name);
        let body = String::from_utf8(parts.concat()).unwrap();
        assert_same_but_time(
            &body,
            &serde_json::to_value(&tree).unwrap(),
            &format!("{state}: tracked view sparql {name} response"),
        );
    }
    for (name, mut query, config) in jsonld_queries() {
        query["from"] = json!([LEDGER, OTHER]);
        query["opts"] = json!({"meta": true});
        let with = |b| from_format(b, &config);
        let tree = with(fluree.query_from().jsonld(&query))
            .execute_tracked()
            .await
            .expect(name);
        let text = with(fluree.query_from().jsonld(&query))
            .execute_tracked_json()
            .await
            .expect(name);
        assert_eq!(
            text.result(),
            serde_json::to_string(&tree.result).unwrap(),
            "{state}: tracked from jsonld {name}"
        );
        // The dataset route's runner writes the same response.
        let sub = fluree_db_api::query::multi::run_jsonld_subquery_json(
            fluree,
            &query,
            config.clone(),
            QueryExecutionOptions::default(),
        )
        .await
        .expect(name);
        let body = String::from_utf8(sub.into_tracked_response_parts().unwrap().concat()).unwrap();
        assert_same_but_time(
            &body,
            &serde_json::to_value(&tree).unwrap(),
            &format!("{state}: dataset-route tracked jsonld {name}"),
        );
    }
    let dataset = DataSetDb::new().with_default(graph.clone());
    let sparql = &sparql_queries()[0].1;
    let tree = dataset
        .query(fluree)
        .sparql(sparql)
        .track_all()
        .execute_tracked()
        .await
        .unwrap();
    let text = dataset
        .query(fluree)
        .sparql(sparql)
        .track_all()
        .execute_tracked_json()
        .await
        .unwrap();
    assert_eq!(
        text.result(),
        serde_json::to_string(&tree.result).unwrap(),
        "{state}: tracked dataset"
    );
}

/// The rows of a `select ["?s", "?p", "?o"]` answer whose property is
/// `property`.
fn properties(answer: &JsonValue, property: &str) -> usize {
    answer
        .as_array()
        .expect("an array of rows")
        .iter()
        .filter(|row| row[1] == property)
        .count()
}

/// The dataset route's untracked runner, and a policy-scoped JSON-LD query
/// (inline `opts.policy`), agree with their trees.
async fn check_policy_and_runner(fluree: &fluree_db_api::Fluree, state: &str) {
    let ctx = json!({"ex": "http://example.org/ns/"});
    let policy = json!([{
        "@id": "ex:hideInts",
        "f:required": true,
        "f:onProperty": [{"@id": "http://example.org/ns/int"}],
        "f:action": "f:view",
        "f:allow": false
    }]);
    for from in [json!(LEDGER), json!([LEDGER, OTHER])] {
        let query = json!({
            "@context": ctx,
            "from": from,
            "opts": {"policy": policy, "default-allow": true},
            "select": ["?s", "?p", "?o"],
            "where": {"@id": "?s", "?p": "?o"}
        });
        let tree = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap();
        // Structural, not a substring: a generated blank-node label can
        // contain "42" on its own.
        assert_eq!(
            properties(&tree, "ex:int"),
            0,
            "{state}: the policy hides ex:int: {tree}"
        );
        assert!(
            properties(&tree, "ex:name") > 0,
            "{state}: and only ex:int: {tree}"
        );
        let bytes = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted_json_bytes()
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            serde_json::to_string(&tree).unwrap(),
            "{state}: policy-scoped from {from}"
        );
        let value = fluree_db_api::query::multi::run_jsonld_subquery(
            fluree,
            &query,
            None,
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap();
        let text = fluree_db_api::query::multi::run_jsonld_subquery_json(
            fluree,
            &query,
            None,
            QueryExecutionOptions::default(),
        )
        .await
        .unwrap();
        assert!(value.tally.is_none() && text.tally.is_none());
        assert_eq!(
            text.text,
            serde_json::to_string(&value.data).unwrap(),
            "{state}: dataset-route runner from {from}"
        );
    }
}

/// A multi-query envelope written as text is what `serde_json` writes for the
/// response `execute` returns.
async fn check_multi(fluree: &Arc<fluree_db_api::Fluree>, state: &str) {
    let envelope = || -> MultiQueryRequest {
        serde_json::from_value(json!({
            "@context": {"ex": "http://example.org/ns/"},
            "queries": {
                "rows": {"language": "jsonld", "query": {
                    "from": LEDGER, "select": ["?s", "?o"],
                    "where": {"@id": "?s", "ex:int": "?o"}}},
                "hydrated": {"language": "jsonld", "query": {
                    "from": LEDGER, "select": {"?s": ["*"]},
                    "where": {"@id": "?s", "@type": "ex:Thing"}}},
                "sparql": {"language": "sparql", "query": format!(
                    "PREFIX ex: <http://example.org/ns/> SELECT ?s ?n FROM <{OTHER}> \
                     WHERE {{ ?s ex:name ?n }}")},
                "broken": {"language": "jsonld", "query": {
                    "from": LEDGER, "select": ["?s"], "limit": "many",
                    "where": {"@id": "?s", "ex:int": "?o"}}}
            }
        }))
        .unwrap()
    };
    let value = fluree
        .multi_query()
        .envelope(envelope())
        .execute()
        .await
        .unwrap();
    assert_eq!(value.errors.len(), 1, "{state}: the broken alias errors");
    let text = fluree
        .multi_query()
        .envelope(envelope())
        .execute_json()
        .await
        .unwrap();
    assert_eq!(text.status, value.status);
    // The two runs resolve "now" a few milliseconds apart; everything else,
    // key order included, is the same bytes.
    let body = String::from_utf8(text.body.concat()).unwrap();
    let pin = |mut doc: JsonValue| {
        doc["snapshot"]["asOf"] = json!("-");
        serde_json::to_string(&doc).unwrap()
    };
    assert_eq!(
        body.len(),
        serde_json::to_string(&value).unwrap().len(),
        "{state}: multi-query envelope length"
    );
    assert_eq!(
        pin(serde_json::from_str(&body).unwrap()),
        pin(serde_json::to_value(&value).unwrap()),
        "{state}: multi-query envelope"
    );
}

#[tokio::test]
async fn json_text_matches_the_tree_on_every_route() {
    let fluree = Arc::new(FlureeBuilder::memory().build_memory());
    for id in [LEDGER, OTHER] {
        fluree.create_ledger(id).await.expect("create");
        fluree
            .graph(id)
            .transact()
            .insert_turtle(DATA)
            .commit()
            .await
            .expect("insert");
    }
    for state in ["novelty", "indexed"] {
        if state == "indexed" {
            for id in [LEDGER, OTHER] {
                support::rebuild_and_publish_index(&fluree, id).await;
            }
        }
        let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
        check_dataset(&fluree, state).await;
        check_graph_builder(&fluree, state).await;
        check_tracked(&fluree, &graph, state).await;
        check_policy_and_runner(&fluree, state).await;
        check_multi(&fluree, state).await;
    }
}

/// `execute_formatted_string` in a W3C result format writes what the tree
/// path writes: SPARQL Results JSON with absolute IRIs (it wrote the query's
/// CURIEs, `ex:a`, where the tree writes `http://example.org/ns/a`), and
/// SPARQL Results XML with the datatype of every non-string literal, as the
/// synchronous formatter writes it.
#[tokio::test]
async fn string_terminal_writes_the_w3c_profile() {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(DATA)
        .commit()
        .await
        .expect("insert");
    let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    let sparql = "PREFIX ex: <http://example.org/ns/> SELECT ?s ?o WHERE { ?s ex:knows ?o }";
    let tree = graph
        .query(&fluree)
        .sparql(sparql)
        .execute_formatted()
        .await
        .unwrap();
    let text = graph
        .query(&fluree)
        .sparql(sparql)
        .format(FormatterConfig::sparql_json())
        .execute_formatted_string()
        .await
        .unwrap();
    assert!(
        text.contains("\"http://example.org/ns/a\""),
        "absolute IRIs: {text}"
    );
    assert_eq!(text, serde_json::to_string(&tree).unwrap());

    // The FROM builder's string terminal, too.
    let from = sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
    let text = fluree
        .query_from()
        .sparql(&from)
        .format(FormatterConfig::sparql_json())
        .execute_formatted_string()
        .await
        .unwrap();
    assert_eq!(text, serde_json::to_string(&tree).unwrap());

    // SPARQL Results XML: an integer keeps its datatype, as the synchronous
    // formatter writes it.
    let ints = "PREFIX ex: <http://example.org/ns/> SELECT ?o WHERE { ex:a ex:int ?o }";
    let xml = graph
        .query(&fluree)
        .sparql(ints)
        .format(FormatterConfig::sparql_xml())
        .execute_formatted_string()
        .await
        .unwrap();
    let result = graph.query(&fluree).sparql(ints).execute().await.unwrap();
    let sync = fluree_db_api::format::format_results_string(
        &result,
        &result.context,
        &graph.snapshot,
        &FormatterConfig::sparql_xml(),
    )
    .unwrap();
    assert!(
        xml.contains("datatype=\"http://www.w3.org/2001/XMLSchema#integer\""),
        "integer datatype: {xml}"
    );
    assert_eq!(xml, sync);
}

/// Every string form renders from the state the query read, whichever view the
/// caller passes: here one from before the namespace of the answer's IRIs was
/// allocated, which cannot decode them.
#[tokio::test]
async fn string_forms_render_from_the_state_the_query_read() {
    use fluree_db_api::format::{format_results_string, format_results_string_async};

    let fluree = FlureeBuilder::memory().build_memory();
    fluree.create_ledger(LEDGER).await.expect("create");
    let mut views = Vec::new();
    for ttl in [
        DATA,
        "<http://later-namespace.example/x/s> <http://later-namespace.example/x/p> \"v\" .",
    ] {
        fluree
            .graph(LEDGER)
            .transact()
            .insert_turtle(ttl)
            .commit()
            .await
            .expect("insert");
        views.push(support::graphdb_from_ledger(
            &fluree.ledger(LEDGER).await.unwrap(),
        ));
    }
    let (before, after) = (&views[0], &views[1]);

    let sparql = "SELECT ?s ?o WHERE { ?s <http://later-namespace.example/x/p> ?o }";
    let result = after.query(&fluree).sparql(sparql).execute().await.unwrap();
    for config in [
        FormatterConfig::sparql_json(),
        FormatterConfig::jsonld(),
        FormatterConfig::typed_json(),
        FormatterConfig::agent_json(),
        FormatterConfig::tsv(),
        FormatterConfig::csv(),
        FormatterConfig::sparql_xml(),
    ] {
        let what = format!("{:?}", config.format);
        let own = format_results_string_async(
            &result,
            &result.context,
            after.as_graph_db_ref(),
            &config,
            None,
        )
        .await
        .expect(&what);
        assert!(own.contains("later-namespace.example/x/s"), "{what}: {own}");
        let passed_before = format_results_string_async(
            &result,
            &result.context,
            before.as_graph_db_ref(),
            &config,
            None,
        )
        .await
        .expect(&what);
        assert_eq!(passed_before, own, "{what}: async");
        let sync = format_results_string(&result, &result.context, &before.snapshot, &config)
            .expect(&what);
        assert_eq!(sync, own, "{what}: sync");
    }
}
