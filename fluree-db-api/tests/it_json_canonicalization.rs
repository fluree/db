//! `rdf:JSON` literals are canonical, so one value is one fact.
//!
//! A literal's identity is its text. Before canonicalization, two spellings
//! of one value were two facts, and every comparison that followed worked on
//! the wrong unit. Retraction matching, upsert replace, and merge conflict
//! detection all missed.
//!
//! Regression coverage for #1781.

use crate::support;
use fluree_db_api::{ConflictStrategy, FlureeBuilder};
use serde_json::json;

fn ctx() -> serde_json::Value {
    json!({"ex": "http://example.org/ns/"})
}

/// `ex:config ex:items <value>`, with `value` given as a JSON document.
fn items(value: serde_json::Value) -> serde_json::Value {
    json!({
        "@context": ctx(),
        "@graph": [{
            "@id": "ex:config",
            "ex:items": {"@value": value, "@type": "@json"}
        }]
    })
}

/// Every `ex:items` value on the ledger, as stored.
async fn stored_items(fluree: &fluree_db_api::Fluree, ledger_id: &str) -> Vec<String> {
    let ledger = fluree.ledger(ledger_id).await.unwrap();
    let q = json!({
        "@context": ctx(),
        "select": ["?v"],
        "where": {"@id": "ex:config", "ex:items": "?v"}
    });
    let result = support::query_jsonld(fluree, &ledger, &q).await.unwrap();
    let rows = result.to_jsonld(&ledger.snapshot).unwrap();
    let mut out: Vec<String> = support::normalize_rows(&rows)
        .iter()
        .map(|row| {
            let value = row
                .as_array()
                .and_then(|a| a.first())
                .expect("row should hold one value");
            // The JSON-LD formatter hands a JSON literal back parsed. Both
            // shapes re-serialize to the stored lexical form, because
            // `serde_json` preserves member order as it parsed it.
            match value {
                serde_json::Value::String(s) => s.clone(),
                other => serde_json::to_string(other).expect("serializable"),
            }
        })
        .collect();
    out.sort();
    out
}

/// Member order in the written document does not change the stored term.
#[tokio::test]
async fn key_order_does_not_change_the_stored_value() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let a = fluree
        .insert(ledger, &items(json!([{"name": "alpha", "qty": 1}])))
        .await
        .unwrap()
        .ledger;

    assert_eq!(
        stored_items(&fluree, "mydb:main").await,
        vec![r#"[{"name":"alpha","qty":1}]"#]
    );

    // The same value, spelled the other way round: one fact, not two.
    fluree
        .insert(a, &items(json!([{"qty": 1, "name": "alpha"}])))
        .await
        .unwrap();
    assert_eq!(
        stored_items(&fluree, "mydb:main").await,
        vec![r#"[{"name":"alpha","qty":1}]"#],
        "re-asserting the same value in another key order must not add a second fact"
    );
}

/// A delete that names the value matches it however the writer spelled it.
#[tokio::test]
async fn delete_matches_the_same_value_spelled_differently() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let seeded = fluree
        .insert(ledger, &items(json!([{"name": "alpha", "qty": 1}])))
        .await
        .unwrap()
        .ledger;

    fluree
        .update(
            seeded,
            &json!({
                "@context": ctx(),
                "delete": {
                    "@id": "ex:config",
                    "ex:items": {"@value": [{"qty": 1, "name": "alpha"}], "@type": "@json"}
                }
            }),
        )
        .await
        .unwrap();

    assert!(
        stored_items(&fluree, "mydb:main").await.is_empty(),
        "the delete should have matched the stored value"
    );
}

/// The merge from the issue: a branch replaces the value while the target
/// rewrites the same value in another key order. With one term per value the
/// branch's retraction matches, so the merge replaces rather than duplicates.
#[tokio::test]
async fn merge_after_a_reserialized_rewrite_does_not_duplicate() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let main = fluree
        .insert(ledger, &items(json!([{"name": "alpha", "qty": 1}])))
        .await
        .unwrap()
        .ledger;
    fluree
        .create_branch("mydb", "feat", None, None)
        .await
        .unwrap();

    // The branch replaces the value.
    let replace = |value: serde_json::Value| {
        json!({
            "@context": ctx(),
            "where": {"@id": "ex:config", "ex:items": "?old"},
            "delete": {"@id": "ex:config", "ex:items": "?old"},
            "insert": {
                "@id": "ex:config",
                "ex:items": {"@value": value, "@type": "@json"}
            }
        })
    };
    let feat = fluree.ledger("mydb:feat").await.unwrap();
    fluree
        .update(feat, &replace(json!([{"name": "beta", "qty": 2}])))
        .await
        .unwrap();

    // Main rewrites the same logical value with the members the other way
    // round, which used to mint a second term.
    fluree
        .update(main, &replace(json!([{"qty": 1, "name": "alpha"}])))
        .await
        .unwrap();

    fluree
        .merge_branch("mydb", "feat", None, ConflictStrategy::default())
        .await
        .expect("merge");

    assert_eq!(
        stored_items(&fluree, "mydb:main").await,
        vec![r#"[{"name":"beta","qty":2}]"#],
        "the branch's retraction must match main's value, leaving one value"
    );
}

/// Whitespace and nesting are canonicalized too, not just top-level order.
#[tokio::test]
async fn spacing_and_nested_order_do_not_change_the_stored_value() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();

    // A pre-serialized document, passed as a string, is canonicalized in
    // place rather than serialized again.
    let ledger = fluree
        .insert(
            ledger,
            &json!({
                "@context": ctx(),
                "@graph": [{
                    "@id": "ex:config",
                    "ex:items": {
                        "@value": "{ \"b\" : [1, 2], \"a\" : {\"y\": 2, \"x\": 3} }",
                        "@type": "@json"
                    }
                }]
            }),
        )
        .await
        .unwrap()
        .ledger;
    assert_eq!(
        stored_items(&fluree, "mydb:main").await,
        vec![r#"{"a":{"x":3,"y":2},"b":[1,2]}"#]
    );

    fluree
        .insert(ledger, &items(json!({"a": {"y": 2, "x": 3}, "b": [1, 2]})))
        .await
        .unwrap();
    assert_eq!(
        stored_items(&fluree, "mydb:main").await,
        vec![r#"{"a":{"x":3,"y":2},"b":[1,2]}"#],
        "the document and its pre-serialized twin are one fact"
    );
}

/// A typed literal inside a TriG named graph reaches a different converter
/// than the JSON-LD path. It is canonicalized too.
#[tokio::test]
async fn trig_named_graph_literals_are_canonical() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let trig = r#"
        @prefix ex:  <http://example.org/ns/> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <http://example.org/g> {
            ex:config ex:items "{ \"b\" : 2, \"a\" : 1 }"^^rdf:JSON .
        }
    "#;
    fluree
        .stage_owned(ledger)
        .upsert_turtle(trig)
        .execute()
        .await
        .expect("trig insert");

    let ledger = fluree.ledger("mydb:main").await.unwrap();
    let q = json!({
        "@context": ctx(),
        "from": "mydb:main#http://example.org/g",
        "select": ["?v"],
        "where": {"@id": "ex:config", "ex:items": "?v"}
    });
    let result = fluree.query_connection(&q).await.expect("query");
    let rows = result
        .to_jsonld_async(ledger.as_graph_db_ref(0))
        .await
        .expect("to_jsonld");
    let values = support::normalize_rows(&rows);
    assert_eq!(
        values.len(),
        1,
        "expected the one value TriG wrote: {rows:?}"
    );
    let stored = match &values[0].as_array().expect("row")[0] {
        serde_json::Value::String(s) => s.clone(),
        other => serde_json::to_string(other).expect("serializable"),
    };
    assert_eq!(stored, r#"{"a":1,"b":2}"#);
}

/// A `@json`-typed term writes its value as one JSON literal, a string
/// included, and a `where` pattern under the same context finds it and
/// reads it back.
#[tokio::test]
async fn json_typed_term_values_round_trip_through_where() {
    let coerced = json!({
        "ex": "http://example.org/ns/",
        "doc": {"@id": "ex:doc", "@type": "@json"}
    });
    let values = [
        json!(null),
        json!("null"),
        json!("hello"),
        json!("5"),
        json!("{\"a\":1}"),
        json!(5),
        json!(true),
        json!([1, {"b": 2, "a": "x"}]),
        json!({"k": [1, 2]}),
    ];

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let mut graph: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, v)| json!({"@id": format!("ex:s{i}"), "doc": v}))
        .collect();
    graph.push(json!({"@id": "ex:missing", "ex:marker": true}));
    let ledger = fluree
        .insert(ledger, &json!({"@context": coerced, "@graph": graph}))
        .await
        .unwrap()
        .ledger;

    for (i, value) in values.iter().enumerate() {
        let q = json!({
            "@context": coerced,
            "select": ["?s", "?v"],
            "where": [{"@id": "?s", "doc": value}, {"@id": "?s", "doc": "?v"}]
        });
        let result = support::query_jsonld(&fluree, &ledger, &q).await.unwrap();
        let rows = result.to_jsonld(&ledger.snapshot).unwrap();
        assert_eq!(rows, json!([[format!("ex:s{i}"), value]]), "{value}");
    }

    for datatype in ["@json", fluree_vocab::rdf::JSON] {
        let literal = json!({"@value": null, "@type": datatype});
        let pattern = json!({"@id": "?s", "ex:doc": literal});
        assert_eq!(
            jsonld_subjects(&fluree, &ledger, &pattern).await,
            json!(["ex:s0"])
        );
        let q = json!({"@context": coerced, "select": "?s",
            "values": ["?v", [literal]], "where": {"@id": "?s", "doc": "?v"}});
        assert_eq!(
            support::query_jsonld_formatted(&fluree, &ledger, &q)
                .await
                .unwrap(),
            json!(["ex:s0"])
        );
    }
}

/// A variable under a `@json`-typed term in an update template is a
/// variable, not the JSON string of its name.
#[tokio::test]
async fn json_typed_term_binds_a_template_variable() {
    let coerced = json!({
        "ex": "http://example.org/ns/",
        "doc": {"@id": "ex:doc", "@type": "@json"}
    });
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree.create_ledger("mydb").await.unwrap();
    let ledger = fluree
        .insert(
            ledger,
            &json!({"@context": coerced, "@id": "ex:a", "doc": {"k": 1}}),
        )
        .await
        .unwrap()
        .ledger;
    let ledger = fluree
        .update(
            ledger,
            &json!({
                "@context": coerced,
                "where": {"@id": "ex:a", "doc": "?v"},
                "delete": {"@id": "ex:a", "doc": "?v"},
                "insert": {"@id": "ex:b", "doc": "?v"}
            }),
        )
        .await
        .unwrap()
        .ledger;

    let q = json!({
        "@context": coerced,
        "select": ["?s", "?v"],
        "where": {"@id": "?s", "doc": "?v"}
    });
    let result = support::query_jsonld(&fluree, &ledger, &q).await.unwrap();
    let rows = result.to_jsonld(&ledger.snapshot).unwrap();
    assert_eq!(rows, json!([["ex:b", {"k": 1}]]));
}

const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";

/// The rows of a SPARQL query under the `ex:` and `rdf:` prefixes.
async fn sparql_rows(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    body: &str,
) -> serde_json::Value {
    let q = format!("PREFIX ex: <http://example.org/ns/> PREFIX rdf: <{RDF}> {body}");
    support::query_sparql_formatted(fluree, ledger, &q)
        .await
        .unwrap_or_else(|e| panic!("{body}: {e}"))
}

/// The `?s` a JSON-LD query's `where` finds, under the `ex:` and `rdf:`
/// prefixes.
async fn jsonld_subjects(
    fluree: &fluree_db_api::Fluree,
    ledger: &fluree_db_api::LedgerState,
    wheres: &serde_json::Value,
) -> serde_json::Value {
    let q = json!({
        "@context": {"ex": "http://example.org/ns/", "rdf": RDF},
        "select": "?s",
        "where": wheres
    });
    support::query_jsonld_formatted(fluree, ledger, &q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// A JSON literal a query names is canonicalized before it is compared, as a
/// write canonicalizes it, so each spelling of the stored value names that
/// one term: SPARQL's typed literal and `STRDT`, and JSON-LD's `str-dt`,
/// under `sameTerm` and `=`, as a triple-pattern object and a VALUES row,
/// and bound by BIND into a join and a `DISTINCT`. On novelty and on the
/// index. A plain string is not a JSON value.
#[tokio::test]
async fn every_spelling_of_a_json_constant_names_the_stored_value() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "it/json-constant-spellings:main";
    let ledger = fluree.create_ledger(id).await.unwrap();
    fluree.insert(ledger, &items(json!([1, 2]))).await.unwrap();
    let mut failures = Vec::new();
    for phase in ["novelty", "index"] {
        if phase == "index" {
            support::rebuild_and_publish_index(&fluree, id).await;
        }
        let ledger = fluree.ledger(id).await.unwrap();
        let config = json!([["ex:config"]]);
        for spelling in ["[1,2]", "[1, 2]"] {
            let typed = format!(r#""{spelling}"^^rdf:JSON"#);
            let strdt = format!(r#"STRDT("{spelling}", rdf:JSON)"#);
            for (body, want) in [
                (
                    format!("SELECT ?s WHERE {{ ?s ex:items ?v FILTER(sameTerm(?v, {typed})) }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ ?s ex:items ?v FILTER(?v = {typed}) }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ ?s ex:items ?v FILTER(sameTerm(?v, {strdt})) }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ ?s ex:items ?v FILTER(?v = {strdt}) }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ ?s ex:items {typed} }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ VALUES ?v {{ {typed} }} ?s ex:items ?v }}"),
                    &config,
                ),
                (
                    format!("SELECT ?s WHERE {{ BIND({strdt} AS ?v) ?s ex:items ?v }}"),
                    &config,
                ),
                (
                    format!(
                        "SELECT (COUNT(DISTINCT ?v) AS ?n) \
                         WHERE {{ {{ ex:config ex:items ?v }} UNION {{ BIND({strdt} AS ?v) }} }}"
                    ),
                    &json!([[1]]),
                ),
                (
                    format!("SELECT (STR({strdt}) AS ?lex) WHERE {{}}"),
                    &json!([["[1,2]"]]),
                ),
            ] {
                let got = sparql_rows(&fluree, &ledger, &body).await;
                if &got != want {
                    failures.push(format!("{phase}: {body}: got {got}, want {want}"));
                }
            }

            let str_dt = format!(r#"(str-dt "{spelling}" rdf:JSON)"#);
            for wheres in [
                json!([{"@id": "?s", "ex:items": "?v"},
                       ["filter", format!("(sameTerm ?v {str_dt})")]]),
                json!([{"@id": "?s", "ex:items": "?v"}, ["filter", format!("(= ?v {str_dt})")]]),
                json!([["bind", "?v", str_dt], {"@id": "?s", "ex:items": "?v"}]),
            ] {
                let got = jsonld_subjects(&fluree, &ledger, &wheres).await;
                if got != json!(["ex:config"]) {
                    failures.push(format!("{phase}: JSON-LD {wheres}: got {got}"));
                }
            }
        }

        // A plain string of the same text is a different term, and `=`
        // against it is a type error.
        for body in [
            r#"SELECT ?s WHERE { ?s ex:items ?v FILTER(sameTerm(?v, "[1,2]")) }"#,
            r#"SELECT ?s WHERE { ?s ex:items ?v FILTER(?v = "[1,2]") }"#,
        ] {
            let got = sparql_rows(&fluree, &ledger, body).await;
            if got != json!([]) {
                failures.push(format!("{phase}: {body}: got {got}, want []"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
