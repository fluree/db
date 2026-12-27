//! Negation query integration tests
//!
//! All inserts and queries are explicit with `@context`.

use crate::support;
use crate::support::{genesis_ledger, normalize_rows, MemoryFluree, MemoryLedger};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

async fn assert_minus_count(
    fluree: &fluree_db_api::Fluree,
    view: &fluree_db_api::GraphDb,
    body: &str,
    expected: usize,
) {
    use fluree_db_api::QueryInput;
    let count_query =
        format!("PREFIX ex: <http://example.com/> SELECT (COUNT(*) AS ?n) WHERE {{ {body} }}");
    let count = fluree
        .query(view, QueryInput::Sparql(&count_query))
        .await
        .unwrap();
    assert_eq!(
        count.to_jsonld(&view.snapshot).unwrap(),
        json!([[expected]]),
        "{count_query}"
    );
    let row_query = count_query.replacen("SELECT (COUNT(*) AS ?n)", "SELECT ?p", 1);
    let rows = fluree
        .query(view, QueryInput::Sparql(&row_query))
        .await
        .unwrap();
    assert_eq!(
        rows.batches
            .iter()
            .map(fluree_db_api::Batch::len)
            .sum::<usize>(),
        expected,
        "{row_query}"
    );
}

async fn seed_minus_regression_people(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let graph: Vec<_> = (0..12)
        .map(|i| {
            let mut person =
                json!({"@id": format!("ex:p{i}"), "@type": "ex:Person", "ex:tag": i % 4});
            if i % 3 == 0 {
                person["ex:worksFor"] = json!([{"@id":"ex:org1"}, {"@id":"ex:org2"}]);
            }
            person
        })
        .collect();
    fluree
        .insert(
            genesis_ledger(fluree, ledger_id).await,
            &json!({"@context": ctx_ex(), "@graph": graph}),
        )
        .await
        .unwrap()
        .ledger
}

async fn assert_negation_subjects(
    fluree: &MemoryFluree,
    view: &fluree_db_api::GraphDb,
    body: &str,
    expected: &[usize],
) {
    assert_minus_count(fluree, view, body, expected.len()).await;
    let query = format!("PREFIX ex: <http://example.com/> SELECT ?p WHERE {{ {body} }}");
    let result = fluree
        .query(view, fluree_db_api::QueryInput::Sparql(&query))
        .await
        .unwrap();
    let expected: Vec<_> = expected
        .iter()
        .map(|i| json!([format!("ex:p{i}")]))
        .collect();
    assert_eq!(
        normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
        normalize_rows(&json!(expected)),
        "{query}"
    );
}

#[tokio::test]
async fn minus_after_values_undef_binds_shared_variable() {
    use fluree_db_api::ReindexOptions;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "minus-values-undef:main";
    seed_minus_regression_people(&fluree, ledger_id).await;
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        // The UNDEF row is filled in by the triple before negation. The two
        // explicit p1 rows also survive, preserving three copies of p1.
        for negation in [
            "MINUS { ?p ex:worksFor ?org }",
            "FILTER NOT EXISTS { ?p ex:worksFor ?org }",
        ] {
            let body = format!("VALUES ?p {{ ex:p0 ex:p1 ex:p1 UNDEF }} ?p a ex:Person {negation}");
            assert_negation_subjects(&fluree, &view, &body, &[1, 1, 1, 2, 4, 5, 7, 8, 10, 11])
                .await;
        }
        assert_negation_subjects(
            &fluree,
            &view,
            "VALUES ?p { ex:p0 ex:p1 ex:p1 UNDEF } ?p a ex:Person FILTER EXISTS { ?p ex:worksFor ?org }",
            &[0, 0, 3, 6, 9],
        ).await;
    }
}

#[tokio::test]
async fn jsonld_minus_after_values_undef_binds_shared_variable() {
    use fluree_db_api::{QueryInput, ReindexOptions};
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "minus-values-undef-jsonld:main";
    seed_minus_regression_people(&fluree, ledger_id).await;
    let p = |i: usize| json!({"@type": "@id", "@value": format!("ex:p{i}")});
    let values = json!(["values", ["?p", [p(0), p(1), p(1), null]]]);
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        for (negation, expected) in [
            ("minus", &[1, 1, 1, 2, 4, 5, 7, 8, 10, 11][..]),
            ("not-exists", &[1, 1, 1, 2, 4, 5, 7, 8, 10, 11]),
            ("exists", &[0, 0, 3, 6, 9]),
        ] {
            let q = json!({
                "@context": ctx_ex(),
                "select": "?p",
                "where": [
                    values,
                    {"@id": "?p", "@type": "ex:Person"},
                    [negation, {"@id": "?p", "ex:worksFor": "?org"}]
                ]
            });
            let rows = fluree
                .query(&view, QueryInput::JsonLd(&q))
                .await
                .unwrap()
                .to_jsonld(&view.snapshot)
                .unwrap();
            let expected: Vec<_> = expected.iter().map(|i| format!("ex:p{i}")).collect();
            assert_eq!(
                normalize_rows(&rows),
                normalize_rows(&json!(expected)),
                "{negation}, indexed: {indexed}"
            );
        }
    }
}

/// EXISTS and NOT EXISTS are FILTERs, so they apply to the whole group wherever
/// they are written: here they must see the UNDEF row after the triple written
/// after them fills it in.
#[tokio::test]
async fn negation_written_before_its_binder_sees_the_whole_group() {
    use fluree_db_api::{QueryInput, ReindexOptions};
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation-before-binder:main";
    seed_minus_regression_people(&fluree, ledger_id).await;
    let p = |i: usize| json!({"@type": "@id", "@value": format!("ex:p{i}")});
    let values = json!(["values", ["?p", [p(0), p(1), p(1), null]]]);
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        for (sparql, jsonld, expected) in [
            (
                "FILTER NOT EXISTS",
                "not-exists",
                &[1, 1, 1, 2, 4, 5, 7, 8, 10, 11][..],
            ),
            ("FILTER EXISTS", "exists", &[0, 0, 3, 6, 9]),
        ] {
            let body = format!(
                "VALUES ?p {{ ex:p0 ex:p1 ex:p1 UNDEF }} {sparql} {{ ?p ex:worksFor ?org }} ?p a ex:Person"
            );
            assert_negation_subjects(&fluree, &view, &body, expected).await;

            let q = json!({
                "@context": ctx_ex(),
                "select": "?p",
                "where": [
                    values.clone(),
                    [jsonld, {"@id": "?p", "ex:worksFor": "?org"}],
                    {"@id": "?p", "@type": "ex:Person"}
                ]
            });
            let rows = fluree
                .query(&view, QueryInput::JsonLd(&q))
                .await
                .unwrap()
                .to_jsonld(&view.snapshot)
                .unwrap();
            let expected: Vec<_> = expected.iter().map(|i| format!("ex:p{i}")).collect();
            assert_eq!(
                normalize_rows(&rows),
                normalize_rows(&json!(expected)),
                "{jsonld}, indexed: {indexed}"
            );
        }
    }
}

/// A MINUS takes away from what is written before it. A pattern written after it can
/// bind one of its variables, and must not do so first, however cheap it is to start
/// with: `?org` would then keep a row that is taken away, or `?z` take away a row that
/// is kept.
#[tokio::test]
async fn minus_is_not_applied_after_a_later_binder_of_its_variables() {
    use fluree_db_api::{QueryInput, ReindexOptions};
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "minus-before-binder:main";
    seed_minus_regression_people(&fluree, ledger_id).await;
    let unemployed = [1, 2, 4, 5, 7, 8, 10, 11];
    let times = |n: usize| -> Vec<usize> { [&unemployed[..]].repeat(n).concat() };
    let everyone: Vec<usize> = (0..12).flat_map(|i| [i; 3]).collect();
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        for before in [
            "?p a ex:Person",
            "?p a ex:Person OPTIONAL { ?p ex:tag ?t }",
            "?p a ex:Person OPTIONAL { ?p ex:nothing ?org }",
        ] {
            let minus = format!("{before} MINUS {{ ?p ex:worksFor ?org }}");
            for (later, each) in [
                ("ex:p0 ex:worksFor ?org", 2),
                ("?q ex:tag 0 ; ex:worksFor ?org", 2),
                ("?q ex:worksFor ?org", 8),
                ("VALUES ?org { ex:org1 ex:org3 ex:org4 }", 3),
                ("BIND(ex:org3 AS ?org)", 1),
                ("OPTIONAL { ex:p0 ex:worksFor ?org }", 2),
                ("{ ex:p0 ex:worksFor ?org } UNION { ex:p3 ex:tag ?org }", 3),
                ("{ SELECT ?org WHERE { ex:p0 ex:worksFor ?org } }", 2),
                ("OPTIONAL { ex:p0 ex:none ?x } ex:p0 ex:worksFor ?org", 2),
            ] {
                let body = format!("{minus} {later}");
                // What SPARQL 1.1 has no BIND for: a target that is in scope.
                if later.starts_with("BIND") && before.contains("?org") {
                    continue;
                }
                assert_negation_subjects(&fluree, &view, &body, &times(each)).await;
            }
            // Nothing is shared with a row that `?z` is not in yet.
            let body = format!("{before} MINUS {{ ?z ex:worksFor ex:org1 }} ?z ex:tag 3");
            assert_negation_subjects(&fluree, &view, &body, &everyone).await;
        }

        let q = json!({
            "@context": ctx_ex(),
            "select": "?p",
            "where": [
                {"@id": "?p", "@type": "ex:Person"},
                ["minus", {"@id": "?p", "ex:worksFor": "?org"}],
                {"@id": "ex:p0", "ex:worksFor": "?org"}
            ]
        });
        let rows = fluree.query(&view, QueryInput::JsonLd(&q)).await.unwrap();
        let expected: Vec<_> = times(2).iter().map(|i| format!("ex:p{i}")).collect();
        assert_eq!(
            normalize_rows(&rows.to_jsonld(&view.snapshot).unwrap()),
            normalize_rows(&json!(expected)),
            "indexed: {indexed}"
        );
    }
}

#[tokio::test]
async fn minus_at_historical_time_after_reindex() {
    use fluree_db_api::ReindexOptions;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "minus-historical:main";
    let ledger = seed_minus_regression_people(&fluree, ledger_id).await;
    let before_update = ledger.t();
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .unwrap();
    fluree
        .update(
            ledger,
            &json!({
                "@context": ctx_ex(),
                "delete": {"@id":"ex:p0", "ex:worksFor":[{"@id":"ex:org1"}, {"@id":"ex:org2"}]},
                "insert": [
                    {"@id":"ex:p1", "ex:worksFor":{"@id":"ex:org1"}},
                    {"@id":"ex:new", "@type":"ex:Person", "ex:tag":0}
                ]
            }),
        )
        .await
        .unwrap();
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let current = fluree.db(ledger_id).await.unwrap();
        let historical = fluree.db_at_t(ledger_id, before_update).await.unwrap();
        assert_eq!(historical.t, before_update);
        // These predicates have no retractions. Their encoded history
        // segments can be empty, but replay must still remove the new person.
        for body in ["?p a ex:Person", "?p ex:tag ?tag"] {
            assert_minus_count(&fluree, &current, body, 13).await;
            assert_negation_subjects(&fluree, &historical, body, &(0..12).collect::<Vec<_>>())
                .await;
        }
        for body in [
            "?p a ex:Person MINUS { ?p ex:worksFor ?org }",
            "?p ex:tag ?tag MINUS { ?p ex:worksFor ?org }",
        ] {
            assert_minus_count(&fluree, &current, body, 9).await;
            assert_negation_subjects(&fluree, &historical, body, &[1, 2, 4, 5, 7, 8, 10, 11]).await;
        }
    }
}

#[tokio::test]
async fn minus_single_key_preserves_mixed_bindings_and_visible_facts() {
    use fluree_db_api::{QueryInput, ReindexOptions};
    const PEOPLE: usize = 1200;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "minus-single-key:main";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let graph: Vec<_> = (0..PEOPLE)
        .map(|i| {
            let mut person =
                json!({"@id": format!("ex:p{i}"), "@type": "ex:Person", "ex:tag": i % 4});
            if i % 3 == 0 {
                person["ex:worksFor"] = json!([{"@id":"ex:org1"}, {"@id":"ex:org2"}]);
            }
            person
        })
        .collect();
    let ledger = fluree
        .insert(ledger, &json!({"@context": ctx_ex(), "@graph": graph}))
        .await
        .unwrap()
        .ledger;
    let body = "?p a ex:Person MINUS { ?p ex:worksFor ?org }";
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        let (spans, guard) = support::span_capture::init_test_tracing();
        let query =
            format!("PREFIX ex: <http://example.com/> SELECT (COUNT(*) AS ?n) WHERE {{ {body} }}");
        let result = fluree
            .query(&view, QueryInput::Sparql(&query))
            .await
            .unwrap();
        drop(guard);
        assert_eq!(result.to_jsonld(&view.snapshot).unwrap(), json!([[800]]));
        if indexed {
            let events = spans.find_events("minus index built");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].fields["subject_keys"], "400");
            assert_eq!(events[0].fields["tuple_keys"], "0");
        }
        for (body, expected) in [
            (body, 800),
            ("VALUES ?p { ex:p0 ex:p1 ex:p1 UNDEF } MINUS { ?p ex:worksFor ?org }", 3),
            ("?p a ex:Person MINUS { VALUES ?p { ex:p0 UNDEF } }", PEOPLE - 1),
            ("?p a ex:Person MINUS { VALUES ?p { UNDEF } }", PEOPLE),
            ("?p a ex:Person MINUS { ?other ex:worksFor ?org }", PEOPLE),
            ("?p a ex:Person MINUS { ?p ex:missing ?value }", PEOPLE),
            ("?p a ex:Person ; ex:tag ?tag MINUS { ?p ex:worksFor ?org ; ex:tag ?tag }", 800),
            ("?p a ex:Person ; ex:tag ?tag MINUS { ?p ex:worksFor ?org OPTIONAL { ?p ex:missing ?tag } }", 800),
        ] {
            assert_minus_count(&fluree, &view, body, expected).await;
        }
    }
    fluree
        .update(
            ledger,
            &json!({
                "@context": ctx_ex(),
                "delete": {"@id":"ex:p0", "ex:worksFor":[{"@id":"ex:org1"}, {"@id":"ex:org2"}]},
                "insert": [
                    {"@id":"ex:p1", "ex:worksFor":{"@id":"ex:org1"}},
            {"@id":"ex:new", "@type":"ex:Person", "ex:tag":0}
                ]
            }),
        )
        .await
        .unwrap();
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .unwrap();
        }
        let view = fluree.db(ledger_id).await.unwrap();
        assert_minus_count(&fluree, &view, body, 801).await;
    }
}

fn ctx_ex() -> serde_json::Value {
    // Match the minimal {"ex" "http://example.com/"} context and include xsd/schema for safety.
    json!({
        "ex": "http://example.com/",
        "schema": "http://schema.org/",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    })
}

/// Filter query results to only rows whose subject starts with "ex:".
///
/// Commit/db metadata flakes introduce additional subjects like `fluree:commit:...`
/// and commit metadata subjects which are orthogonal to these negation semantics tests.
fn filter_rows_subject_ex(v: &serde_json::Value) -> serde_json::Value {
    let Some(arr) = v.as_array() else {
        return v.clone();
    };

    let mut out = Vec::with_capacity(arr.len());
    for row in arr {
        match row {
            // Scalar row: subject string directly
            serde_json::Value::String(s) => {
                if s.starts_with("ex:") {
                    out.push(row.clone());
                }
            }
            // Tuple row: first element is subject
            serde_json::Value::Array(cols) => {
                let subj = cols.first().and_then(|x| x.as_str());
                if subj.is_some_and(|s| s.starts_with("ex:")) {
                    out.push(row.clone());
                }
            }
            _ => {
                // Unexpected shape; keep it so failures are visible.
                out.push(row.clone());
            }
        }
    }
    serde_json::Value::Array(out)
}

async fn seed_people(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let ctx = ctx_ex();

    let insert = json!({
        "@context": ctx,
        "@graph": [
            {
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:nickname": "Ali",
                "ex:givenName": "Alice",
                "ex:familyName": "Smith"
            },
            {
                "@id": "ex:bob",
                "ex:givenName": "Bob",
                "ex:familyName": "Jones"
            },
            {
                "@id": "ex:carol",
                "ex:givenName": "Carol",
                "ex:familyName": "Smith"
            }
        ]
    });

    fluree.insert(ledger0, &insert).await.unwrap().ledger
}

#[tokio::test]
async fn exists_when_pattern_present_returns_subjects() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": "?person",
        "where": [
            {"@id":"?person","@type":"ex:Person"},
            ["exists", {"@id":"?person","ex:givenName":"?name"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!(["ex:alice"]));
}

#[tokio::test]
async fn exists_when_pattern_absent_returns_no_subjects() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?person"],
        "where": [
            {"@id":"?person","@type":"ex:Person"},
            ["exists", {"@id":"?person","ex:name":"?name"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([]));
}

#[tokio::test]
async fn not_exists_filters_subjects_without_nickname() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": "?person",
        "where": [
            {"@id":"?person","ex:givenName":"?gname"},
            ["not-exists", {"@id":"?person","ex:nickname":"?name"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!(["ex:bob", "ex:carol"]))
    );
}

/// `OPTIONAL { ?s p ?v } FILTER(NOT BOUND(?v))` is the SPARQL-muscle-memory
/// idiom for "subjects without a value for predicate p". It is recognized at
/// `where_plan.rs:1595-1623` and dispatched through the shared EXISTS strategy
/// helper, so this query should return the same rows as the pattern-level
/// `["not-exists", ...]` form above. Inner shares ?person with the outer
/// triple, so the helper picks `SemijoinOperator` (build-once + hash probe).
#[tokio::test]
async fn optional_not_bound_filters_same_as_not_exists() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": "?person",
        "where": [
            {"@id":"?person","ex:givenName":"?gname"},
            ["optional", {"@id":"?person","ex:nickname":"?name"}],
            ["filter", "(not (bound ?name))"]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!(["ex:bob", "ex:carol"]))
    );
}

/// Same idiom expressed in the data filter form `["not", ["bound", "?v"]]`
/// rather than the s-expression form `"(not (bound ?v))"`. Both should parse
/// to the same `Expression::Not(Expression::Call(Function::Bound, ...))` and
/// hit the same OPTIONAL+not-bound rewrite.
#[tokio::test]
async fn optional_not_bound_data_form_filters_same_as_not_exists() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": "?person",
        "where": [
            {"@id":"?person","ex:givenName":"?gname"},
            ["optional", {"@id":"?person","ex:nickname":"?name"}],
            ["filter", ["not", ["bound", "?name"]]]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!(["ex:bob", "ex:carol"]))
    );
}

#[tokio::test]
async fn not_exists_when_everyone_has_family_name_returns_none() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?person"],
        "where": [
            {"@id":"?person","ex:givenName":"?gname"},
            ["not-exists", {"@id":"?person","ex:familyName":"?fname"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([]));
}

#[tokio::test]
async fn not_exists_all_variables_filters_everything() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?s","?p","?o"],
        "where": [
            {"@id":"?s","?p":"?o"},
            ["not-exists", {"@id":"?x","?y":"?z"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([]));
}

#[tokio::test]
async fn not_exists_all_literals_filters_everything_when_match_exists() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?s","?p","?o"],
        "where": [
            {"@id":"?s","?p":"?o"},
            // NOTE: Some clients use {"@id":"ex:alice","type","ex:Person"} but in JSON-LD WHERE
            // our parser expects @type for rdf:type matching.
            ["not-exists", {"@id":"ex:alice","@type":"ex:Person"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(rows, json!([]));
}

#[tokio::test]
async fn minus_removes_bound_solutions() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": "?s",
        "distinct": true,
        "where": [
            {"@id":"?s","?p":"?o"},
            ["minus", {"@id":"?s","ex:givenName":"Bob"}]
        ]
    });

    let result = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();

    // Rust selectDistinct returns an array of scalar rows (one column).
    assert_eq!(
        normalize_rows(&filter_rows_subject_ex(&result)),
        normalize_rows(&json!(["ex:alice", "ex:carol"]))
    );
}

#[tokio::test]
async fn minus_all_variables_has_no_common_bindings_removes_nothing() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?s","?p","?o"],
        "where": [
            {"@id":"?s","?p":"?o"},
            ["minus", {"@id":"?x","?y":"?z"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // Compare as sets: order isn't stable.
    assert_eq!(
        normalize_rows(&filter_rows_subject_ex(&rows)),
        normalize_rows(&json!([
            [
                "ex:alice",
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
                "ex:Person"
            ],
            ["ex:alice", "ex:familyName", "Smith"],
            ["ex:alice", "ex:givenName", "Alice"],
            ["ex:alice", "ex:nickname", "Ali"],
            ["ex:bob", "ex:familyName", "Jones"],
            ["ex:bob", "ex:givenName", "Bob"],
            ["ex:carol", "ex:familyName", "Smith"],
            ["ex:carol", "ex:givenName", "Carol"]
        ]))
    );
}

#[tokio::test]
async fn minus_all_literals_no_common_bindings_removes_nothing() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:people").await;
    let ctx = ctx_ex();

    let q = json!({
        "@context": ctx,
        "select": ["?s","?p","?o"],
        "where": [
            {"@id":"?s","?p":"?o"},
            ["minus", {"@id":"ex:alice","ex:familyName":"Smith"}]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&filter_rows_subject_ex(&rows)),
        normalize_rows(&json!([
            [
                "ex:alice",
                "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
                "ex:Person"
            ],
            ["ex:alice", "ex:familyName", "Smith"],
            ["ex:alice", "ex:givenName", "Alice"],
            ["ex:alice", "ex:nickname", "Ali"],
            ["ex:bob", "ex:familyName", "Jones"],
            ["ex:bob", "ex:givenName", "Bob"],
            ["ex:carol", "ex:familyName", "Smith"],
            ["ex:carol", "ex:givenName", "Carol"]
        ]))
    );
}

#[tokio::test]
async fn inner_filter_not_exists_vs_minus_behavior() {
    // Scenario: demonstrates that NOT-EXISTS sees existing bindings for filter,
    // while MINUS does not (i.e. filter inside MINUS can't reference outer vars).
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "negation:inner-filters").await;
    let ctx = ctx_ex();

    let insert = json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:a","ex:p":1,"ex:q":[1,2]},
            {"@id":"ex:b","ex:p":3.0,"ex:q":[4.0,5.0]}
        ]
    });
    let ledger = fluree.insert(ledger0, &insert).await.unwrap().ledger;

    let q_not_exists = json!({
        "@context": ctx,
        "select": ["?x","?p"],
        "where": [
            {"@id":"?x","ex:p":"?p"},
            ["not-exists",
                {"@id":"?x","ex:q":"?q"},
                ["filter","(= ?p ?q)"]
            ]
        ]
    });
    let r1 = support::query_jsonld(&fluree, &ledger, &q_not_exists)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(r1, json!([["ex:b", 3]]));

    let q_minus = json!({
        "@context": ctx,
        "select": ["?x","?p"],
        "where": [
            {"@id":"?x","ex:p":"?p"},
            ["minus",
                {"@id":"?x","ex:q":"?q"},
                ["filter","(= ?p ?q)"]
            ]
        ]
    });
    let r2 = support::query_jsonld(&fluree, &ledger, &q_minus)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&r2),
        normalize_rows(&json!([["ex:a", 1], ["ex:b", 3]]))
    );
}

/// Compound filter expression with NOT EXISTS inside an OR.
///
/// Tests the new Expression::Exists path for JSON-LD queries.
/// Equivalent to SPARQL: `FILTER(?name = "Alice" || NOT EXISTS { ?person ex:nickname ?nick })`
#[tokio::test]
async fn compound_filter_not_exists_in_or() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:compound-filter").await;
    let ctx = ctx_ex();

    // Keep people whose name is "Alice" OR who don't have a nickname.
    // Data: alice has nickname "Ali" + name "Alice"; bob and carol don't have nicknames.
    // alice passes the =Alice check; bob and carol pass NOT EXISTS.
    let q = json!({
        "@context": ctx,
        "select": ["?person"],
        "where": [
            {"@id": "?person", "ex:givenName": "?name"},
            ["filter", ["or",
                ["=", "?name", "Alice"],
                ["not-exists", {"@id": "?person", "ex:nickname": "?nick"}]
            ]]
        ]
    });

    let result = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .expect("compound filter NOT EXISTS should succeed");
    let jsonld = result.to_jsonld(&ledger.snapshot).unwrap();
    let rows = normalize_rows(&jsonld);

    // All 3 should pass: alice via name="Alice", bob and carol via NOT EXISTS
    assert_eq!(
        rows.len(),
        3,
        "Expected 3 results (alice via name check, bob+carol via NOT EXISTS), got: {rows:?}"
    );
}

/// Standalone NOT EXISTS in filter expression (non-compound).
///
/// Tests that `["filter", ["or", false, ["not-exists", {...}]]]` produces
/// the same result as pattern-level `["not-exists", {...}]`.
#[tokio::test]
async fn filter_not_exists_expression_equals_pattern_level() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "negation:expr-vs-pattern").await;
    let ctx = ctx_ex();

    // Pattern-level NOT EXISTS
    let q_pattern = json!({
        "@context": ctx,
        "select": ["?person"],
        "where": [
            {"@id": "?person", "ex:givenName": "?name"},
            ["not-exists", {"@id": "?person", "ex:nickname": "?nick"}]
        ]
    });

    let r_pattern = support::query_jsonld(&fluree, &ledger, &q_pattern)
        .await
        .expect("pattern-level NOT EXISTS");
    let pattern_rows = normalize_rows(&r_pattern.to_jsonld(&ledger.snapshot).unwrap());

    // Expression-level: FILTER(false || NOT EXISTS { ... }) should equal pattern-level
    let q_expr = json!({
        "@context": ctx,
        "select": ["?person"],
        "where": [
            {"@id": "?person", "ex:givenName": "?name"},
            ["filter", ["or", false, ["not-exists", {"@id": "?person", "ex:nickname": "?nick"}]]]
        ]
    });

    let r_expr = support::query_jsonld(&fluree, &ledger, &q_expr)
        .await
        .expect("expression-level NOT EXISTS");
    let expr_rows = normalize_rows(&r_expr.to_jsonld(&ledger.snapshot).unwrap());

    assert_eq!(
        pattern_rows, expr_rows,
        "expression-level NOT EXISTS should equal pattern-level NOT EXISTS"
    );
}

/// alice's only acquaintance works somewhere but alice doesn't; carol works at
/// a different org than her acquaintance; dave's acquaintance has no employer.
async fn seed_knows_works_for(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let ttl = r"@prefix ex: <http://example.com/> .
ex:alice ex:knows ex:bob .
ex:bob ex:worksFor ex:acme .
ex:carol ex:knows ex:bob ;
    ex:worksFor ex:globex .
ex:dave ex:knows ex:erin .
";
    fluree
        .insert_turtle(ledger0, ttl)
        .await
        .expect("insert turtle")
        .ledger
}

async fn sparql_rows(
    fluree: &MemoryFluree,
    ledger: &MemoryLedger,
    q: &str,
) -> Vec<serde_json::Value> {
    let r = support::query_sparql(fluree, ledger, q)
        .await
        .unwrap_or_else(|e| panic!("sparql query failed: {e}\n{q}"));
    normalize_rows(&r.to_jsonld(&ledger.snapshot).unwrap())
}

/// A variable left unbound by an unmatched OPTIONAL is free inside a later
/// NOT EXISTS: substitution (SPARQL 1.1 §18.6) replaces only bound variables.
/// For alice (`?org` unbound) the body becomes
/// `ex:alice ex:knows ?x . ?x ex:worksFor ?org`, which matches via bob/acme,
/// so the row is removed. Each query routes the NOT EXISTS through a
/// different evaluator; all must agree.
#[tokio::test]
async fn sparql_not_exists_treats_optional_unbound_var_as_free() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:optional-unbound").await;
    let expected = normalize_rows(&json!([["ex:carol", "ex:globex"], ["ex:dave", null]]));

    let cases = [
        // Pattern-level; correlated only via inner-produced vars (?p, ?org) →
        // semijoin, whose unbound-key rows probe a projected key set.
        (
            "semijoin",
            r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f .
  OPTIONAL { ?p ex:worksFor ?org }
  FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org }
}",
        ),
        // Inner consumes outer-only ?f → per-row ExistsOperator.
        (
            "per-row",
            r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f .
  OPTIONAL { ?p ex:worksFor ?org }
  FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org FILTER(?x = ?f) }
}",
        ),
        // NOT EXISTS inside a compound expression → FilterOperator.
        (
            "expression",
            r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f .
  OPTIONAL { ?p ex:worksFor ?org }
  FILTER (?p = ex:nobody || NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org })
}",
        ),
    ];
    let mut wrong = Vec::new();
    for (lane, q) in cases {
        let rows = sparql_rows(&fluree, &ledger, q).await;
        if rows != expected {
            wrong.push(format!("{lane}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "expected {expected:?}; got {wrong:#?}");

    let q_exists = r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f .
  OPTIONAL { ?p ex:worksFor ?org }
  FILTER EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org }
}";
    assert_eq!(
        sparql_rows(&fluree, &ledger, q_exists).await,
        normalize_rows(&json!([["ex:alice", null]]))
    );
}

/// An EXISTS tests its body with the values of the row in place. The body is run once
/// for all rows where that gives the same, which an OPTIONAL, a UNION branch or a VALUES
/// that leaves one of the row's variables unbound used to break: it was taken as a value
/// that no row has. Each body is asked of every row in each way there is to evaluate it.
#[tokio::test]
async fn exists_has_the_values_of_the_row_wherever_its_body_reads_them() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:exists-row-values";
    let mut ledger = seed_knows_works_for(&fluree, ledger_id).await;
    let all = ["ex:alice", "ex:carol", "ex:dave"];
    let cases: [(&str, &[&str]); 8] = [
        // An OPTIONAL takes no row away, ...
        ("OPTIONAL { ?f ex:worksFor ?o }", &all),
        ("?p ex:knows ?x OPTIONAL { ?f ex:worksFor ex:acme }", &all),
        ("OPTIONAL { ?f ex:worksFor ?o } ?p ex:knows ?f", &all),
        // ... and what reads its variables does.
        (
            "?p ex:knows ?x OPTIONAL { ?f ex:worksFor ?o } FILTER(!BOUND(?o))",
            &["ex:dave"],
        ),
        // Each branch says something of another variable of the row, or of none.
        (
            "{ ?p ex:worksFor ?o } UNION { ?f ex:worksFor ex:acme }",
            &["ex:alice", "ex:carol"],
        ),
        (
            "{ ?p ex:worksFor ?o } UNION { ?x ex:worksFor ex:globex }",
            &all,
        ),
        ("?p ex:knows ?x VALUES ?f { UNDEF ex:nobody }", &all),
        // The filter reads a variable that the first branch does not bind.
        (
            "{ ?x ex:worksFor ex:acme } UNION { ex:dave ex:knows ?f } FILTER(?f != ex:erin)",
            &["ex:alice", "ex:carol"],
        ),
    ];
    for state in ["novelty", "indexed"] {
        if state == "indexed" {
            let options = fluree_db_api::ReindexOptions::default();
            fluree.reindex(ledger_id, options).await.expect("reindex");
            ledger = fluree.ledger(ledger_id).await.expect("load ledger");
        }
        for (body, found) in cases {
            let rows = |subjects: Vec<&str>| {
                let rows = subjects.into_iter().map(|p| json!([p])).collect();
                normalize_rows(&serde_json::Value::Array(rows))
            };
            let others = all.into_iter().filter(|p| !found.contains(p)).collect();
            for (filter, expected) in [
                (format!("FILTER EXISTS {{ {body} }}"), rows(found.to_vec())),
                (format!("FILTER NOT EXISTS {{ {body} }}"), rows(others)),
                (
                    format!("FILTER(EXISTS {{ {body} }} || ?p = ex:nobody)"),
                    rows(found.to_vec()),
                ),
            ] {
                let query = |select: &str| {
                    format!(
                        "PREFIX ex: <http://example.com/>\n\
                         SELECT {select} WHERE {{ ?p ex:knows ?f {filter} }}"
                    )
                };
                let q = query("?p");
                let rows = sparql_rows(&fluree, &ledger, &q).await;
                assert_eq!(rows, expected, "{state}: {q}");
                let q = query("(COUNT(*) AS ?n)");
                let count = sparql_rows(&fluree, &ledger, &q).await;
                let expected = normalize_rows(&json!([[expected.len()]]));
                assert_eq!(count, expected, "{state}: {q}");
            }
        }
    }
}

/// Of those bodies, only one that needs a value of the row runs once for every row.
#[tokio::test]
async fn an_exists_body_is_run_once_where_that_answers_for_every_row() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:exists-run-once";
    seed_knows_works_for(&fluree, ledger_id).await;
    let db = fluree.db(ledger_id).await.expect("view");
    for (body, operator) in [
        (
            "?p ex:knows ?x OPTIONAL { ?f ex:worksFor ex:acme }",
            "SemijoinOperator",
        ),
        (
            "{ ?p ex:worksFor ?o } UNION { ?f ex:worksFor ex:acme }",
            "SemijoinOperator",
        ),
        (
            "?p ex:knows ?x OPTIONAL { ?x ex:worksFor ?o } FILTER(BOUND(?o))",
            "SemijoinOperator",
        ),
        (
            "?p ex:knows ?x OPTIONAL { ?f ex:worksFor ?o } FILTER(BOUND(?o))",
            "ExistsOperator",
        ),
    ] {
        let query = format!(
            "PREFIX ex: <http://example.com/> \
             SELECT ?p WHERE {{ ?p ex:knows ?f FILTER EXISTS {{ {body} }} }}"
        );
        let plan = fluree.explain_analyze(&db, query.as_str(), Default::default());
        let plan = plan
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"))
            .to_string();
        for other in ["SemijoinOperator", "ExistsOperator"] {
            assert_eq!(plan.contains(other), other == operator, "{query}: {plan}");
        }
    }
}

#[tokio::test]
async fn jsonld_exists_has_the_values_of_the_row_wherever_its_body_reads_them() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:exists-row-values-jsonld").await;
    let knows = json!({"@id": "?p", "ex:knows": "?x"});
    let works = json!({"@id": "?f", "ex:worksFor": "?o"});
    let at_acme = json!({"@id": "?f", "ex:worksFor": {"@id": "ex:acme"}});
    let employed = json!({"@id": "?p", "ex:worksFor": "?o"});
    for (body, found) in [
        (
            json!([knows, ["optional", at_acme]]),
            json!([["ex:alice"], ["ex:carol"], ["ex:dave"]]),
        ),
        (
            json!([knows, ["optional", works], ["filter", "(not (bound ?o))"]]),
            json!([["ex:dave"]]),
        ),
        (
            json!([["union", employed, at_acme]]),
            json!([["ex:alice"], ["ex:carol"]]),
        ),
    ] {
        let mut exists = vec![json!("exists")];
        exists.extend(body.as_array().unwrap().iter().cloned());
        let q = json!({
            "@context": ctx_ex(),
            "select": ["?p"],
            "where": [{"@id": "?p", "ex:knows": "?f"}, exists]
        });
        let rows = support::query_jsonld(&fluree, &ledger, &q).await;
        let rows = rows.unwrap_or_else(|e| panic!("{q}: {e}"));
        let rows = rows.to_jsonld(&ledger.snapshot).unwrap();
        assert_eq!(normalize_rows(&rows), normalize_rows(&found), "{q}");
    }
}

#[tokio::test]
async fn jsonld_not_exists_treats_optional_unbound_var_as_free() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:optional-unbound-jsonld").await;

    let q = json!({
        "@context": ctx_ex(),
        "select": ["?p", "?org"],
        "where": [
            {"@id": "?p", "ex:knows": "?f"},
            ["optional", {"@id": "?p", "ex:worksFor": "?org"}],
            ["not-exists",
                {"@id": "?p", "ex:knows": "?x"},
                {"@id": "?x", "ex:worksFor": "?org"}]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([["ex:carol", "ex:globex"], ["ex:dave", null]]))
    );
}

/// Written before the OPTIONAL, the NOT EXISTS still applies to the group and
/// sees `?org` wherever the OPTIONAL bound it: the same rows as written after.
#[tokio::test]
async fn not_exists_written_before_an_optional_sees_its_binding() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:before-optional").await;
    let expected = normalize_rows(&json!([["ex:carol", "ex:globex"], ["ex:dave", null]]));

    let q = r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f
  FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org }
  OPTIONAL { ?p ex:worksFor ?org }
}";
    assert_eq!(sparql_rows(&fluree, &ledger, q).await, expected);

    let q = json!({
        "@context": ctx_ex(),
        "select": ["?p", "?org"],
        "where": [
            {"@id": "?p", "ex:knows": "?f"},
            ["not-exists",
                {"@id": "?p", "ex:knows": "?x"},
                {"@id": "?x", "ex:worksFor": "?org"}],
            ["optional", {"@id": "?p", "ex:worksFor": "?org"}]
        ]
    });
    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(normalize_rows(&rows), expected);
}

/// A small outer side seeds the semijoin's build with its own keys. An
/// unbound OPTIONAL key seeds as a free variable, so its projected lookup
/// still sees every match.
#[tokio::test]
async fn semijoin_seeds_its_build_from_a_small_outer_side() {
    use fluree_db_api::{QueryInput, ReindexOptions};

    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:seeded-semijoin";
    seed_knows_works_for(&fluree, ledger_id).await;
    let not_exists = r"PREFIX ex: <http://example.com/>
SELECT ?p ?org WHERE {
  ?p ex:knows ?f .
  OPTIONAL { ?p ex:worksFor ?org }
  FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org }
}";
    let cases = [
        (
            not_exists.to_string(),
            json!([["ex:carol", "ex:globex"], ["ex:dave", null]]),
        ),
        (
            not_exists.replace("NOT EXISTS", "EXISTS"),
            json!([["ex:alice", null]]),
        ),
    ];
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .expect("reindex");
        }
        let view = fluree.db(ledger_id).await.expect("view");
        for (query, expected) in &cases {
            let result = fluree
                .query(&view, QueryInput::Sparql(query))
                .await
                .expect("query");
            assert_eq!(
                normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
                normalize_rows(expected),
                "indexed={indexed}: {query}"
            );
        }
    }
}

/// An outer side past one seeded build's keys is seeded a chunk at a time,
/// so annotated edges on a much larger predicate are checked against their
/// base triples without building the whole predicate, and every chunk is
/// probed against its own keys.
#[tokio::test]
async fn semijoin_seeds_a_large_outer_side_chunk_by_chunk() {
    use fluree_db_api::{QueryInput, ReindexOptions};

    const HUB_LIKES: usize = 2_500;
    const OTHER_LIKES: usize = 60_000;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:chunked-semijoin";
    let mut ttl = String::from("VERSION \"1.2\"\n@prefix ex: <http://example.com/> .\n");
    for i in 0..HUB_LIKES {
        ttl.push_str(&format!("ex:post{i} ex:author ex:hub .\n"));
        // Every tenth edge is reified without being asserted.
        if i % 10 == 0 {
            ttl.push_str(&format!(
                "<< ex:liker{i} ex:likes ex:post{i} >> ex:at {i} .\n"
            ));
        } else {
            ttl.push_str(&format!(
                "ex:liker{i} ex:likes ex:post{i} {{| ex:at {i} |}} .\n"
            ));
        }
    }
    for i in 0..OTHER_LIKES {
        ttl.push_str(&format!("ex:fan{i} ex:likes ex:other{} .\n", i % 97));
    }
    fluree
        .upsert_turtle(genesis_ledger(&fluree, ledger_id).await, &ttl)
        .await
        .expect("seed");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex");

    let asserted = HUB_LIKES - HUB_LIKES / 10;
    let count = |body: &str| {
        format!(
            "PREFIX ex: <http://example.com/>\n\
             SELECT (COUNT(*) AS ?n) WHERE {{ ?post ex:author ex:hub . {body} }}"
        )
    };
    let view = fluree.db(ledger_id).await.expect("view");
    for (query, expected) in [
        (count("?liker ex:likes ?post {| ex:at ?at |}"), asserted),
        (
            count(
                "<< ?liker ex:likes ?post >> ex:at ?at \
                 FILTER NOT EXISTS { ?liker ex:likes ?post }",
            ),
            HUB_LIKES / 10,
        ),
    ] {
        let result = fluree
            .query(&view, QueryInput::Sparql(&query))
            .await
            .expect("query");
        assert_eq!(
            result.to_jsonld(&view.snapshot).unwrap(),
            json!([[expected]]),
            "{query}"
        );
    }
}

/// A missing OPTIONAL binding must use a reusable existence lookup, while
/// bound values still constrain the inner match and outer duplicates survive.
#[tokio::test]
async fn optional_exists_reuses_partial_keys_across_batches() {
    use fluree_db_api::{QueryInput, ReindexOptions};
    use support::span_capture;

    const PEOPLE: usize = 1200;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:optional-partial-keys";
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let mut graph = vec![
        json!({"@id": "ex:worker1", "ex:worksFor": {"@id": "ex:orgA"}}),
        json!({"@id": "ex:worker2", "ex:worksFor": {"@id": "ex:orgA"}}),
    ];
    for i in 0..PEOPLE {
        let mut node = json!({
            "@id": format!("ex:p{i}"), "@type": "ex:Person",
            "ex:knows": if i % 4 == 3 {
                json!({"@id": "ex:worker3"})
            } else {
                json!([{"@id": "ex:worker1"}, {"@id": "ex:worker2"}])
            }
        });
        if i % 4 == 1 {
            node["ex:worksFor"] = json!({"@id": "ex:orgA"});
        } else if i % 4 == 2 {
            node["ex:worksFor"] = json!([{"@id": "ex:orgB"}, {"@id": "ex:orgC"}]);
        }
        graph.push(node);
    }
    let ledger = fluree
        .insert(ledger, &json!({"@context": ctx_ex(), "@graph": graph}))
        .await
        .expect("seed")
        .ledger;
    let before_update = ledger.t();
    let mut expected = Vec::new();
    for i in 0..PEOPLE {
        match i % 4 {
            2 => {
                for org in ["ex:orgB", "ex:orgC"] {
                    expected.push(json!([format!("ex:p{i}"), org]));
                }
            }
            3 => expected.push(json!([format!("ex:p{i}"), null])),
            _ => {}
        }
    }
    expected.sort_by_key(ToString::to_string);
    let query = "PREFIX ex: <http://example.com/> SELECT ?p ?org WHERE { \
        ?p a ex:Person OPTIONAL { ?p ex:worksFor ?org } \
        FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org } }";

    // Live novelty, then the indexed view. Count uses the same lookup as rows.
    for indexed in [false, true] {
        if indexed {
            fluree
                .reindex(ledger_id, ReindexOptions::default())
                .await
                .expect("reindex");
        }
        let view = fluree.db(ledger_id).await.expect("view");
        let (spans, guard) = span_capture::init_test_tracing();
        let result = fluree
            .query(&view, QueryInput::Sparql(query))
            .await
            .expect("query");
        drop(guard);
        assert_eq!(
            normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
            expected
        );
        // One lookup per seeded chunk of the 1,500 outer keys, or one for an
        // unseeded build: reused across rows either way.
        let builds = spans.find_events("semijoin partial-key lookup built");
        assert!(
            (1..=2).contains(&builds.len()),
            "indexed={indexed}: expected a reused lookup, got {}",
            builds.len()
        );
        let probes = spans.find_events("semijoin partial-key probes");
        let projected: usize = probes
            .iter()
            .map(|e| e.fields["projected_rows"].parse::<usize>().unwrap())
            .sum();
        let correlated: usize = probes
            .iter()
            .map(|e| e.fields["correlated_rows"].parse::<usize>().unwrap())
            .sum();
        assert_eq!(projected, PEOPLE / 2);
        assert_eq!(correlated, 0);

        let count_query = query.replace("SELECT ?p ?org", "SELECT (COUNT(*) AS ?n)");
        let count = fluree
            .query(&view, QueryInput::Sparql(&count_query))
            .await
            .expect("count");
        assert_eq!(
            count.to_jsonld(&view.snapshot).unwrap(),
            json!([[expected.len()]])
        );

        // Compound expression forces seeded evaluation as an independent oracle.
        assert_eq!(query.matches("FILTER NOT EXISTS").count(), 1);
        assert_eq!(query.matches("?x ex:worksFor ?org } }").count(), 1);
        let control = query
            .replacen("FILTER NOT EXISTS", "FILTER (false || NOT EXISTS", 1)
            .replacen("?x ex:worksFor ?org } }", "?x ex:worksFor ?org }) }", 1);
        let control = fluree
            .query(&view, QueryInput::Sparql(&control))
            .await
            .expect("control");
        assert_eq!(
            normalize_rows(&control.to_jsonld(&view.snapshot).unwrap()),
            expected
        );

        let exists = query.replace("NOT EXISTS", "EXISTS");
        let result = fluree
            .query(&view, QueryInput::Sparql(&exists))
            .await
            .expect("EXISTS");
        let mut matches = Vec::new();
        for i in 0..PEOPLE {
            match i % 4 {
                0 => matches.push(json!([format!("ex:p{i}"), null])),
                1 => matches.push(json!([format!("ex:p{i}"), "ex:orgA"])),
                _ => {}
            }
        }
        matches.sort_by_key(ToString::to_string);
        assert_eq!(
            normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
            matches
        );

        if indexed {
            // Expressions in the inner body deliberately keep the seeded
            // fallback. This FILTER preserves this fixture's expected answer.
            let filtered = query.replace(
                "?x ex:worksFor ?org }",
                "?x ex:worksFor ?org FILTER(?x != ex:nobody) }",
            );
            let (spans, guard) = span_capture::init_test_tracing();
            let result = fluree
                .query(&view, QueryInput::Sparql(&filtered))
                .await
                .expect("filtered body");
            drop(guard);
            assert_eq!(
                normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
                expected
            );
            assert!(spans
                .find_events("semijoin partial-key lookup built")
                .is_empty());
            let probes = spans.find_events("semijoin partial-key probes");
            assert_eq!(
                probes
                    .iter()
                    .map(|e| e.fields["correlated_rows"].parse::<usize>().unwrap())
                    .sum::<usize>(),
                PEOPLE / 2
            );
        }
    }

    // The lookup belongs to one execution: both an overlay and a historical
    // view must build from their own visible facts.
    fluree
        .update(
            ledger,
            &json!({
                "@context": ctx_ex(),
                "delete": [
                    {"@id": "ex:worker1", "ex:worksFor": {"@id": "ex:orgA"}},
                    {"@id": "ex:worker2", "ex:worksFor": {"@id": "ex:orgA"}}
                ],
                "insert": {"@id": "ex:worker3", "ex:worksFor": {"@id": "ex:orgC"}}
            }),
        )
        .await
        .expect("change employers");
    let view = fluree.db(ledger_id).await.expect("overlay view");
    let result = fluree
        .query(&view, QueryInput::Sparql(query))
        .await
        .expect("overlay query");
    let mut updated = Vec::new();
    for i in 0..PEOPLE {
        match i % 4 {
            0 => updated.push(json!([format!("ex:p{i}"), null])),
            1 => updated.push(json!([format!("ex:p{i}"), "ex:orgA"])),
            2 => {
                for org in ["ex:orgB", "ex:orgC"] {
                    updated.push(json!([format!("ex:p{i}"), org]));
                }
            }
            _ => {}
        }
    }
    updated.sort_by_key(ToString::to_string);
    assert_eq!(
        normalize_rows(&result.to_jsonld(&view.snapshot).unwrap()),
        updated
    );
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex updated");
    let historical = fluree
        .db_at_t(ledger_id, before_update)
        .await
        .expect("historical view");
    let result = fluree
        .query(&historical, QueryInput::Sparql(query))
        .await
        .expect("historical OPTIONAL");
    assert_eq!(
        normalize_rows(&result.to_jsonld(&historical.snapshot).unwrap()),
        expected
    );
    let historical_query = "PREFIX ex: <http://example.com/> SELECT ?p ?org WHERE { \
        VALUES (?p ?org) { (ex:p0 UNDEF) (ex:p1 ex:orgA) (ex:p2 ex:orgB) (ex:p3 UNDEF) } \
        FILTER NOT EXISTS { ?p ex:knows ?x . ?x ex:worksFor ?org } }";
    let result = fluree
        .query(&historical, QueryInput::Sparql(historical_query))
        .await
        .expect("historical query");
    assert_eq!(
        normalize_rows(&result.to_jsonld(&historical.snapshot).unwrap()),
        normalize_rows(&json!([["ex:p2", "ex:orgB"], ["ex:p3", null]]))
    );
}

/// A group's NOT EXISTS reads the group's graph wherever a `GRAPH` block sits
/// in it.
#[tokio::test]
async fn not_exists_reads_the_default_graph_after_a_graph_block() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .stage_owned(genesis_ledger(&fluree, "negation/after-graph:main").await)
        .upsert_turtle(
            r#"@prefix ex: <http://example.com/> .
               ex:alice a ex:Person ; ex:knows ex:bob .
               ex:bob a ex:Person .
               ex:carol a ex:Person .
               GRAPH ex:g { ex:note ex:label "anything" . }"#,
        )
        .execute()
        .await
        .expect("seed")
        .ledger;
    let graph = "GRAPH ex:g { ?n ex:label ?l }";
    let people = "?p a ex:Person . FILTER(?p != ex:alice)";
    let negation = "FILTER NOT EXISTS { ex:alice ex:knows ?p }";
    let in_an_expression = "FILTER(?p = ex:nobody || NOT EXISTS { ex:alice ex:knows ?p })";
    let minus = "MINUS { ex:alice ex:knows ?p }";
    for body in [
        format!("{people} {negation} {graph}"),
        format!("{graph} {people} {negation}"),
        format!("{people} {graph} {negation}"),
        format!("{graph} {people} {in_an_expression}"),
        format!("{graph} {people} {minus}"),
    ] {
        let query = format!("PREFIX ex: <http://example.com/> SELECT ?p WHERE {{ {body} }}");
        let rows = support::query_sparql_formatted(&fluree, &ledger, &query)
            .await
            .expect("query");
        assert_eq!(rows, json!([["ex:carol"]]), "{query}");
    }
    let jsonld = json!({
        "@context": ctx_ex(),
        "select": ["?p"],
        "where": [
            ["graph", "ex:g", {"@id": "?n", "ex:label": "?l"}],
            {"@id": "?p", "@type": "ex:Person"},
            ["filter", "(!= ?p ex:alice)"],
            ["not-exists", {"@id": "ex:alice", "ex:knows": {"@id": "?p"}}]
        ]
    });
    let rows = support::query_jsonld_formatted(&fluree, &ledger, &jsonld)
        .await
        .expect("query");
    assert_eq!(rows, json!([["ex:carol"]]), "{jsonld}");
}

/// `?g` is bound outside `GRAPH ?g { … }`, never inside it, so a pattern that
/// reads it stays outside the block wherever it is written.
#[tokio::test]
async fn a_pattern_that_reads_the_graph_variable_stays_outside_its_block() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .stage_owned(genesis_ledger(&fluree, "negation/graph-var:main").await)
        .upsert_turtle(
            r#"@prefix ex: <http://example.com/> .
               ex:alice ex:knows ex:note .
               GRAPH ex:g { ex:note ex:label "in-g" . }
               GRAPH ex:h { ex:memo ex:label "in-h" . }"#,
        )
        .execute()
        .await
        .expect("seed")
        .ledger;
    let graph = "GRAPH ?g { ?n ex:label ?l }";
    let both = json!([["ex:memo"], ["ex:note"]]);
    let note = json!([["ex:note"]]);
    for (body, expected) in [
        (format!("{graph} FILTER(?g = ex:g)"), &note),
        (format!("FILTER(?g = ex:g) {graph}"), &note),
        (format!("{graph} FILTER(BOUND(?g))"), &both),
        (
            format!("{graph} FILTER NOT EXISTS {{ ex:alice ex:knows ?n }}"),
            &json!([["ex:memo"]]),
        ),
    ] {
        let query =
            format!("PREFIX ex: <http://example.com/> SELECT ?n WHERE {{ {body} }} ORDER BY ?n");
        let rows = support::query_sparql_formatted(&fluree, &ledger, &query)
            .await
            .expect("query");
        assert_eq!(&rows, expected, "{query}");
    }
    let bound_graphs = json!([
        ["ex:memo", "http://example.com/h"],
        ["ex:note", "http://example.com/g"]
    ]);
    let query = format!(
        "PREFIX ex: <http://example.com/> SELECT ?n ?gs WHERE {{ {graph} BIND(STR(?g) AS ?gs) }} \
         ORDER BY ?n"
    );
    let rows = support::query_sparql_formatted(&fluree, &ledger, &query)
        .await
        .expect("query");
    assert_eq!(rows, bound_graphs, "{query}");
    let jsonld = json!({
        "@context": ctx_ex(),
        "select": ["?n", "?gs"],
        "where": [
            ["graph", "?g", {"@id": "?n", "ex:label": "?l"}],
            ["bind", "?gs", "(str ?g)"]
        ],
        "orderBy": "?n"
    });
    let rows = support::query_jsonld_formatted(&fluree, &ledger, &jsonld)
        .await
        .expect("query");
    assert_eq!(rows, bound_graphs, "{jsonld}");
}

/// An EXISTS embedded in an expression that reads a variable the `GRAPH`
/// block binds is placed right after the block, and still reads the group's
/// graph.
#[tokio::test]
async fn an_embedded_exists_over_a_graph_bound_variable_reads_the_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = fluree
        .stage_owned(genesis_ledger(&fluree, "negation/embedded-after-graph:main").await)
        .upsert_turtle(
            r#"@prefix ex: <http://example.com/> .
               ex:alice ex:knows ex:note .
               GRAPH ex:g { ex:note ex:label "n" . ex:memo ex:label "m" . }"#,
        )
        .execute()
        .await
        .expect("seed")
        .ledger;
    let graph = "GRAPH ex:g { ?n ex:label ?l }";
    let query = format!(
        "PREFIX ex: <http://example.com/> SELECT ?n WHERE {{ {graph} \
         FILTER(?l = \"none\" || NOT EXISTS {{ ex:alice ex:knows ?n }}) }}"
    );
    let rows = support::query_sparql_formatted(&fluree, &ledger, &query)
        .await
        .expect("query");
    assert_eq!(rows, json!([["ex:memo"]]), "{query}");
    let query = format!(
        "PREFIX ex: <http://example.com/> SELECT ?n ?k WHERE {{ {graph} \
         BIND(EXISTS {{ ex:alice ex:knows ?n }} AS ?k) }} ORDER BY ?n"
    );
    let rows = support::query_sparql_formatted(&fluree, &ledger, &query)
        .await
        .expect("query");
    assert_eq!(
        rows,
        json!([["ex:memo", false], ["ex:note", true]]),
        "{query}"
    );
}

/// A negation after a `SERVICE` block reads the group's own ledger, not the
/// service's.
#[tokio::test]
async fn not_exists_after_a_service_block_reads_the_default_graph() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (ledger, ranks) in [
        (
            "negation-alpha:main",
            json!([{"@id": "ex:a", "ex:rank": 2}]),
        ),
        (
            "negation-beta:main",
            json!([{"@id": "ex:a", "ex:rank": 1}, {"@id": "ex:b", "ex:rank": 2}]),
        ),
    ] {
        fluree
            .insert(
                genesis_ledger(&fluree, ledger).await,
                &json!({"@context": ctx_ex(), "@graph": ranks}),
            )
            .await
            .expect("seed");
    }
    let service = "SERVICE <fluree:ledger:negation-beta:main> { ?s ex:rank ?r }";
    for negation in [
        "FILTER NOT EXISTS { ?s ex:rank 2 }",
        "MINUS { ?s ex:rank 2 }",
    ] {
        let query = format!(
            "PREFIX ex: <http://example.com/> SELECT ?s FROM <negation-alpha:main> \
             FROM NAMED <negation-beta:main> WHERE {{ {service} {negation} }}"
        );
        let rows = fluree
            .query_from()
            .sparql(&query)
            .format(fluree_db_api::FormatterConfig::jsonld())
            .execute_formatted()
            .await
            .expect("query");
        assert_eq!(rows, json!([["ex:b"]]), "{query}");
    }
}

/// A `[]` or `[ … ]` inside an EXISTS is a node of its own, not the one
/// written outside it (#2496): carol knows someone and works somewhere, so
/// only alice and dave know someone and work nowhere.
#[tokio::test]
async fn unlabeled_blank_nodes_inside_exists_are_their_own() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:exists-anon-bnodes").await;
    let prefix = "PREFIX ex: <http://example.com/>\n";
    for (body, expected) in [
        (
            "?p ex:knows [] FILTER NOT EXISTS { ?p ex:worksFor [] }",
            json!([["ex:alice"], ["ex:dave"]]),
        ),
        (
            "FILTER NOT EXISTS { ?p ex:worksFor [] } ?p ex:knows []",
            json!([["ex:alice"], ["ex:dave"]]),
        ),
        (
            "?p ex:knows [] FILTER(NOT EXISTS { ?p ex:worksFor [] } \
             && EXISTS { ?p ex:knows [ ex:worksFor [] ] })",
            json!([["ex:alice"]]),
        ),
    ] {
        let q = format!("{prefix}SELECT DISTINCT ?p WHERE {{ {body} }}");
        assert_eq!(
            sparql_rows(&fluree, &ledger, &q).await,
            normalize_rows(&expected),
            "{q}"
        );
    }
}

/// A SELECT expression is outside the WHERE the blank-node scope check walks,
/// so a `[]` inside its EXISTS was lowered to the node of the first `[]` in the
/// WHERE, and asked whether carol works for bob. It is a node of its own:
/// carol works somewhere, alice and dave do not.
#[tokio::test]
async fn an_unlabeled_blank_node_in_a_select_expression_exists_is_its_own() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_knows_works_for(&fluree, "negation:exists-anon-select-expr").await;
    let q = "PREFIX ex: <http://example.com/>\n\
             SELECT ?p (EXISTS { ?p ex:worksFor [] } AS ?works) WHERE { ?p ex:knows [] }";
    assert_eq!(
        sparql_rows(&fluree, &ledger, q).await,
        normalize_rows(&json!([
            ["ex:alice", false],
            ["ex:carol", true],
            ["ex:dave", false]
        ])),
        "{q}"
    );
}

/// An update's WHERE is outside the query-only scope check too, so the inner
/// `[]` of its NOT EXISTS was the outer one's node and the update flagged
/// carol, who works somewhere. It flags only those who work nowhere.
#[tokio::test]
async fn an_update_reads_an_unlabeled_blank_node_inside_not_exists_as_its_own() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "negation:exists-anon-update";
    fluree
        .create_ledger(ledger_id)
        .await
        .expect("create ledger");
    for update in [
        "INSERT DATA { ex:alice ex:knows ex:bob . ex:bob ex:worksFor ex:acme . \
         ex:carol ex:knows ex:bob ; ex:worksFor ex:globex . ex:dave ex:knows ex:erin . }",
        "INSERT { ?p ex:flag \"works nowhere\" } \
         WHERE { ?p ex:knows [] FILTER NOT EXISTS { ?p ex:worksFor [] } }",
    ] {
        fluree
            .graph(ledger_id)
            .transact()
            .sparql_update(&format!("PREFIX ex: <http://example.com/>\n{update}"))
            .commit()
            .await
            .unwrap_or_else(|e| panic!("{update}: {e}"));
    }
    let ledger = fluree.ledger(ledger_id).await.expect("load ledger");
    let q = "PREFIX ex: <http://example.com/>\nSELECT ?p WHERE { ?p ex:flag ?flag }";
    assert_eq!(
        sparql_rows(&fluree, &ledger, q).await,
        normalize_rows(&json!([["ex:alice"], ["ex:dave"]])),
        "{q}"
    );
}
