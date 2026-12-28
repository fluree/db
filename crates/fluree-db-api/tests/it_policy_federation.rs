//! Policy + multi-ledger (dataset/from array) integration tests
//!
//! Ensures policy enforcement applies correctly when `query_connection` runs in
//! multi-ledger mode (`from: [..]`), which uses the dataset execution path.

use fluree_db_api::FlureeBuilder;
use serde_json::json;

use crate::support;
use crate::support::assert_index_defaults;

#[tokio::test]
async fn policy_applies_in_multi_ledger_query_connection() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();

    // Seed two ledgers with distinct subjects, both having schema:ssn.
    let alias1 = "policy/federation-1:main";
    let alias2 = "policy/federation-2:main";

    let _ = support::seed_user_with_ssn(&fluree, alias1, "ex:alice1", "111-11-1111").await;
    let _ = support::seed_user_with_ssn(&fluree, alias2, "ex:alice2", "222-22-2222").await;

    // Baseline: without policy, multi-ledger query returns 2 rows.
    let q = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/"},
        "from": [alias1, alias2],
        "select": ["?s", "?ssn"],
        "where": {"@id":"?s", "schema:ssn":"?ssn"},
        "orderBy": "?s"
    });

    let out = fluree.query_connection(&q).await.expect("query baseline");
    // Use ledger1 Db for formatting; JSON-LD formatting uses canonical IRIs for dataset joins.
    let ledger1 = fluree.ledger(alias1).await.expect("ledger1");
    let jsonld = out.to_jsonld(&ledger1.snapshot).expect("to_jsonld");
    let rows = jsonld.as_array().expect("rows");
    assert_eq!(rows.len(), 2, "expected 2 rows without policy: {rows:?}");

    // With policy denying schema:ssn, query should return 0 rows.
    let deny_ssn = json!([{
        "@id": "ex:denySsnPolicy",
        "@type": "f:AccessPolicy",
        "f:action": "f:view",
        "f:onProperty": [{"@id": "http://schema.org/ssn"}],
        "f:allow": false
    }]);

    let q_policy = json!({
        "@context": {"ex":"http://example.org/ns/","schema":"http://schema.org/","f":"https://ns.flur.ee/db#"},
        "from": [alias1, alias2],
        "opts": {"policy": deny_ssn, "default-allow": true},
        "select": ["?s", "?ssn"],
        "where": {"@id":"?s", "schema:ssn":"?ssn"}
    });

    let out = fluree
        .query_connection(&q_policy)
        .await
        .expect("query policy");
    let jsonld = out.to_jsonld(&ledger1.snapshot).expect("to_jsonld policy");
    assert_eq!(jsonld, json!([]), "policy should filter ssn across dataset");
}

/// A request's policy class applies to every ledger its dataset names, so one
/// ledger that has no record of the class's namespace at the time read refuses
/// the whole query (400): as a default graph or a named one, whether or not the
/// query reads it, whatever `default-allow` says, pinned or at head. A ledger
/// that knows the namespace but has no policy of the class refuses nothing, and
/// a per-source `policy` gives each ledger a selection of its own.
#[tokio::test]
async fn one_ledger_that_cannot_resolve_the_policy_class_refuses_the_whole_query() {
    const EX: &str = "http://example.org/ns/";
    const READER: &str = "http://example.com/authz/Reader";
    const GOVERNED: &str = "policy/two-ledgers-governed:main";
    const UNAWARE: &str = "policy/two-ledgers-unaware:main";
    const AWARE: &str = "policy/two-ledgers-aware:main";

    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    for (id, graph) in [
        (
            GOVERNED,
            json!([
                {"@id": "ex:doc1", "@type": "ex:Doc"},
                {
                    "@id": "ex:docReader",
                    "@type": ["f:AccessPolicy", READER],
                    "f:onClass": {"@id": "ex:Doc"},
                    "f:action": {"@id": "f:view"},
                    "f:allow": true
                }
            ]),
        ),
        (UNAWARE, json!([{"@id": "ex:doc2", "@type": "ex:Doc"}])),
        (
            AWARE,
            json!([
                {"@id": "ex:doc3", "@type": "ex:Doc"},
                {"@id": "http://example.com/authz/note", "@type": "ex:Note"}
            ]),
        ),
    ] {
        let ledger = support::genesis_ledger(&fluree, id).await;
        let txn = json!({"@context": {"ex": EX, "f": "https://ns.flur.ee/db#"}, "@graph": graph});
        fluree.insert(ledger, &txn).await.expect("seed");
    }

    let doc = json!({"@id": "?d", "@type": "ex:Doc"});
    let mut mismatches = Vec::new();
    for pin in ["", "@t:1"] {
        let a = format!("{GOVERNED}{pin}");
        let refused = Some(400);
        // (other ledger, refusal, rows by default-allow when both are default graphs)
        for (other, refusal, both_rows) in [(UNAWARE, refused, [0, 0]), (AWARE, None, [1, 2])] {
            let b = format!("{other}{pin}");
            // (shape, SPARQL dataset and pattern, JSON-LD dataset and pattern,
            //  rows with default-allow false and true)
            let shapes = [
                (
                    "two default graphs",
                    format!("FROM <{a}> FROM <{b}> WHERE {{ ?d a ex:Doc }}"),
                    json!({"from": [a, b], "where": doc}),
                    both_rows,
                ),
                (
                    "named graph, read",
                    format!(
                        "FROM <{a}> FROM NAMED <{b}> WHERE {{ GRAPH <{b}> {{ ?d a ex:Doc }} }}"
                    ),
                    json!({"from": a, "fromNamed": [b], "where": [["graph", b, doc]]}),
                    [0, 1],
                ),
                (
                    "named graph, not read",
                    format!("FROM <{a}> FROM NAMED <{b}> WHERE {{ ?d a ex:Doc }}"),
                    json!({"from": a, "fromNamed": [b], "where": doc}),
                    [1, 1],
                ),
            ];
            for (shape, sparql, jsonld, rows) in shapes {
                for (default_allow, rows) in [false, true].into_iter().zip(rows) {
                    let sparql = format!(
                        "# PRAGMA policy-class: <{READER}>\n\
                         # PRAGMA default-allow: {default_allow}\n\
                         PREFIX ex: <{EX}>\n\
                         SELECT ?d {sparql}"
                    );
                    let mut query = jsonld.clone();
                    query["@context"] = json!({"ex": EX});
                    query["select"] = json!(["?d"]);
                    query["opts"] =
                        json!({"policy-class": [READER], "default-allow": default_allow});
                    let expected = refusal.map_or(Ok(rows), Err);
                    let sparql = fluree
                        .query_from()
                        .sparql(&sparql)
                        .execute_formatted()
                        .await;
                    let jsonld = fluree.query_from().jsonld(&query).execute_formatted().await;
                    for (surface, got) in [
                        (
                            "SPARQL",
                            sparql
                                .map(|v| v["results"]["bindings"].as_array().expect("rows").len()),
                        ),
                        ("JSON-LD", jsonld.map(|v| v.as_array().expect("rows").len())),
                    ] {
                        let got = got.map_err(|e| e.status_code());
                        if got != expected {
                            mismatches.push(format!(
                                "{surface}, {shape}, {other}{pin}, default-allow \
                                 {default_allow}: expected {expected:?}, got {got:?}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));

    // Each ledger under a selection of its own.
    for (unaware_policy, rows) in [
        (json!({"default-allow": true}), 2),
        (json!({"default-allow": false}), 1),
    ] {
        let query = json!({
            "@context": {"ex": EX},
            "from": [
                {"@id": GOVERNED, "policy": {"policy-class": [READER], "default-allow": false}},
                {"@id": UNAWARE, "policy": unaware_policy}
            ],
            "select": ["?d"],
            "where": doc
        });
        let out = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .expect("per-source policy");
        assert_eq!(out.as_array().expect("rows").len(), rows, "{out}");
    }
}

/// "Several ledgers" in `docs/security/policy-in-queries.md`, run as the page
/// gives it: each ledger is read under its own `policy`, so a ledger with no
/// record of the other's policy class refuses nothing. The same selections
/// apply to the two as named graphs. One selection for both in `opts` is
/// refused.
#[tokio::test]
async fn several_ledgers_doc_example() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    for (id, graph) in [
        (
            "hr:main",
            json!([
                {"@id": "ex:alice", "@type": "ex:Employee", "ex:name": "Alice"},
                {"@id": "ex:audit", "@type": "ex:Restricted", "ex:name": "Audit"},
                {
                    "@id": "ex:employeeReader",
                    "@type": ["f:AccessPolicy", "http://example.com/policies/CorpPolicy"],
                    "f:onClass": {"@id": "ex:Employee"},
                    "f:action": {"@id": "f:view"},
                    "f:allow": true
                }
            ]),
        ),
        (
            "directory:main",
            json!([{"@id": "ex:bob", "@type": "ex:Contact", "ex:name": "Bob"}]),
        ),
    ] {
        let ledger = support::genesis_ledger(&fluree, id).await;
        let txn = json!({
            "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"},
            "@graph": graph
        });
        fluree.insert(ledger, &txn).await.expect("seed");
    }

    let example = support::doc_json_after(
        include_str!("../../../docs/security/policy-in-queries.md"),
        "### Several ledgers",
    );
    let mut as_named = example.clone();
    let query = as_named.as_object_mut().expect("the example is an object");
    let sources = query.remove("from").expect("the example names its sources");
    let pattern = query["where"].take();
    query.insert("fromNamed".into(), sources);
    query.insert("where".into(), json!([["graph", "?g", pattern]]));
    for (shape, query) in [("as written", &example), ("as named graphs", &as_named)] {
        let out = fluree
            .query_from()
            .jsonld(query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert_eq!(
            support::normalize_rows(&out),
            support::normalize_rows(&json!([["Alice"], ["Bob"]])),
            "{shape}"
        );
    }

    let mut one_selection = example.clone();
    one_selection["opts"] = example["from"][0]["policy"].clone();
    one_selection["from"] = json!(["hr:main", "directory:main"]);
    let refused = fluree
        .query_from()
        .jsonld(&one_selection)
        .execute_formatted()
        .await
        .expect_err("directory:main cannot resolve the class");
    assert_eq!(refused.status_code(), 400, "{refused}");
}
