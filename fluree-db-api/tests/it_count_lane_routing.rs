//! The single-triple COUNT lanes answer one triple whose positions are
//! distinct variables. A second triple is a join and a repeated variable is an
//! equality, so both must be counted row by row.
//!
//! Each shape runs as SPARQL and as JSON-LD, before and after the ledger is
//! indexed, against a hand-derived count. On the indexed ledger the lane's
//! `fast-path outcome` stamp is asserted too: the shape a lane answers must
//! proceed on it (which also shows the fixture reaches the lane), and the join
//! and the repeated variable must not.
//!
//! Own binary: it asserts the absence of a stamp through the thread-local span
//! capture.

mod support;

use crate::support::{genesis_ledger, span_capture};
use serde_json::{json, Value as JsonValue};

const ENCODED_FILTERS: &str = "COUNT rows encoded filters (parallel)";
const LITERAL_OBJECTS: &str = "literal COUNT";

struct Case {
    sparql_where: &'static str,
    jsonld_where: JsonValue,
    expected: i64,
    site: &'static str,
    must_fire: bool,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            sparql_where: "?s ex:friend ?o . FILTER(isBlank(?o))",
            jsonld_where: json!([{"@id": "?s", "ex:friend": "?o"}, ["filter", "(is-blank ?o)"]]),
            expected: 3,
            site: ENCODED_FILTERS,
            must_fire: true,
        },
        // Only ex:a has a name.
        Case {
            sparql_where: "?s ex:name ?n . ?s ex:friend ?o . FILTER(isBlank(?o))",
            jsonld_where: json!([
                {"@id": "?s", "ex:name": "?n"},
                {"@id": "?s", "ex:friend": "?o"},
                ["filter", "(is-blank ?o)"]
            ]),
            expected: 1,
            site: ENCODED_FILTERS,
            must_fire: false,
        },
        Case {
            sparql_where: "?s ?p ?o FILTER(isLiteral(?o))",
            jsonld_where: json!([{"@id": "?s", "?p": "?o"}, ["filter", "(is-literal ?o)"]]),
            expected: 4,
            site: LITERAL_OBJECTS,
            must_fire: true,
        },
        // No subject is its own object, and none is a literal.
        Case {
            sparql_where: "?s ?p ?s FILTER(isLiteral(?s))",
            jsonld_where: json!([{"@id": "?s", "?p": "?s"}, ["filter", "(is-literal ?s)"]]),
            expected: 0,
            site: LITERAL_OBJECTS,
            must_fire: false,
        },
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn count_lanes_decline_a_join_and_a_repeated_variable() {
    let fluree = fluree_db_api::FlureeBuilder::memory().build_memory();
    let ledger_id = "it/count-lane-routing:main";
    let novelty = fluree
        .stage_owned(genesis_ledger(&fluree, ledger_id).await)
        .upsert_turtle(
            r#"
            @prefix ex: <http://example.org/> .
            ex:a ex:name "A" ; ex:friend [ ex:x 1 ] .
            ex:b ex:friend [ ex:x 2 ] .
            ex:c ex:friend [ ex:x 3 ] .
            "#,
        )
        .execute()
        .await
        .expect("seed")
        .ledger;
    support::rebuild_and_publish_index(&fluree, ledger_id).await;
    let indexed = fluree.ledger(ledger_id).await.expect("reload");

    let (store, _guard) = span_capture::init_test_tracing();
    let mut wrong = Vec::new();
    for case in cases() {
        let sparql = format!(
            "PREFIX ex: <http://example.org/> SELECT (COUNT(*) AS ?c) WHERE {{ {} }}",
            case.sparql_where
        );
        let jsonld = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["(as (count *) ?c)"],
            "where": case.jsonld_where
        });
        for (state, ledger) in [("novelty", &novelty), ("indexed", &indexed)] {
            for surface in ["sparql", "json-ld"] {
                let label = format!("{state} {surface}: {}", case.sparql_where);
                let before = store.find_events("fast-path outcome").len();
                let rows = match surface {
                    "sparql" => support::query_sparql_formatted(&fluree, ledger, &sparql).await,
                    _ => support::query_jsonld_formatted(&fluree, ledger, &jsonld).await,
                }
                .unwrap_or_else(|e| panic!("{label}: {e}"));
                if rows != json!([[case.expected]]) {
                    wrong.push(format!("{label}: {rows}, expected {}", case.expected));
                }
                if state != "indexed" {
                    continue;
                }
                let proceeded = store.find_events("fast-path outcome")[before..]
                    .iter()
                    .filter(|e| e.fields.get("outcome").map(String::as_str) == Some("proceed"))
                    .any(|e| e.fields.get("site").map(String::as_str) == Some(case.site));
                if proceeded != case.must_fire {
                    wrong.push(format!(
                        "{label}: `{}` must {}proceed",
                        case.site,
                        if case.must_fire { "" } else { "not " }
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
