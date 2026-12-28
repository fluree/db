//! A scan narrowed by a value bound emits the rows inside the bound and no
//! others.
//!
//! The bound becomes the seek range of a POST scan, which picks the leaflets
//! read; the rows of the leaflets at either end are then checked against the
//! same range before any is decoded. Each case reads integers and dates
//! spread over many small leaflets, by equality and by range, over SPARQL and
//! JSON-LD, with the value projected, then again with novelty on the
//! predicate and after a reindex.

#![cfg(feature = "native")]

use crate::support::{genesis_ledger_for_fluree, normalize_rows};
use fluree_db_api::{FlureeBuilder, QueryInput, ReindexOptions};
use fluree_db_indexer::IndexerConfig;
use serde_json::{json, Value};

const PREFIXES: &str = "PREFIX ex: <http://example.org/ns/>
    PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>";

fn ctx() -> Value {
    json!({"ex": "http://example.org/ns/", "xsd": "http://www.w3.org/2001/XMLSchema#"})
}

fn day(i: u32) -> String {
    format!("2020-{:02}-{:02}", 1 + i / 28, 1 + i % 28)
}

struct Case {
    name: &'static str,
    predicate: &'static str,
    sparql_filter: String,
    /// `None` where JSON-LD filters have no typed-literal form to write.
    jsonld_filter: Option<String>,
}

fn cases() -> Vec<Case> {
    let int = |name, sparql: &str, jsonld: &str| Case {
        name,
        predicate: "ex:v",
        sparql_filter: sparql.to_string(),
        jsonld_filter: Some(jsonld.to_string()),
    };
    let (from, to) = (day(40), day(43));
    vec![
        int("equal", "?o = 37", "(= ?o 37)"),
        int("equal, moved value", "?o = 1000", "(= ?o 1000)"),
        int(
            "half-open range",
            "?o >= 30 && ?o < 35",
            "(and (>= ?o 30) (< ?o 35))",
        ),
        int("above", "?o > 190", "(> ?o 190)"),
        int("at most", "?o <= 3", "(<= ?o 3)"),
        Case {
            name: "date range",
            predicate: "ex:d",
            sparql_filter: format!("?o >= \"{from}\"^^xsd:date && ?o <= \"{to}\"^^xsd:date"),
            jsonld_filter: None,
        },
    ]
}

async fn rows(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    case: &Case,
    sparql: bool,
) -> Vec<Value> {
    let view = fluree.db(ledger_id).await.expect("view");
    let text = format!(
        "{PREFIXES} SELECT ?s ?o WHERE {{ ?s {} ?o FILTER({}) }}",
        case.predicate, case.sparql_filter
    );
    let jsonld = json!({
        "@context": ctx(),
        "select": ["?s", "?o"],
        "where": [{"@id": "?s", case.predicate: "?o"}, ["filter", case.jsonld_filter]]
    });
    let input = if sparql {
        QueryInput::Sparql(&text)
    } else {
        QueryInput::JsonLd(&jsonld)
    };
    let result = fluree
        .query(&view, input)
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", case.name));
    normalize_rows(&result.to_jsonld(&view.snapshot).expect("to_jsonld"))
}

/// The rows `(subject, value)` a case must return, from the values each
/// subject holds.
fn expected(case: &Case, ints: &[(String, i64)], dates: &[(String, String)]) -> Vec<Value> {
    let int = |keep: &dyn Fn(i64) -> bool| -> Vec<Value> {
        normalize_rows(&json!(ints
            .iter()
            .filter(|(_, v)| keep(*v))
            .map(|(s, v)| json!([s, v]))
            .collect::<Vec<_>>()))
    };
    match case.name {
        "equal" => int(&|v| v == 37),
        "equal, moved value" => int(&|v| v == 1000),
        "half-open range" => int(&|v| (30..35).contains(&v)),
        "above" => int(&|v| v > 190),
        "at most" => int(&|v| v <= 3),
        "date range" => {
            let (from, to) = (day(40), day(43));
            normalize_rows(&json!(dates
                .iter()
                .filter(|(_, d)| *d >= from && *d <= to)
                .map(|(s, d)| json!([s, {"@value": d, "@type": "xsd:date"}]))
                .collect::<Vec<_>>()))
        }
        other => panic!("no expectation for {other}"),
    }
}

#[tokio::test]
async fn bounded_scans_emit_exactly_the_rows_in_range() {
    const SUBJECTS: u32 = 200;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/scan-value-range:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let small_leaflets = || {
        ReindexOptions::default().with_indexer_config(IndexerConfig::default().with_leaflet_rows(8))
    };

    let mut ints: Vec<(String, i64)> = (0..SUBJECTS)
        .map(|i| (format!("ex:s{i:03}"), i64::from(i)))
        .collect();
    let mut dates: Vec<(String, String)> = (0..SUBJECTS)
        .map(|i| (format!("ex:s{i:03}"), day(i)))
        .collect();
    let graph: Vec<Value> = ints
        .iter()
        .zip(&dates)
        .map(|((s, v), (_, d))| json!({"@id": s, "ex:v": v, "ex:d": {"@value": d, "@type": "xsd:date"}}))
        .collect();
    let receipt = fluree
        .insert(ledger, &json!({"@context": ctx(), "@graph": graph}))
        .await
        .expect("insert");
    fluree
        .reindex(ledger_id, small_leaflets())
        .await
        .expect("reindex");

    let check =
        |condition: &'static str, ints: Vec<(String, i64)>, dates: Vec<(String, String)>| {
            let fluree = &fluree;
            async move {
                for case in cases() {
                    let want = expected(&case, &ints, &dates);
                    for sparql in [true, false] {
                        if !sparql && case.jsonld_filter.is_none() {
                            continue;
                        }
                        let surface = if sparql { "sparql" } else { "jsonld" };
                        assert_eq!(
                            rows(fluree, ledger_id, &case, sparql).await,
                            want,
                            "[{condition}/{surface}] {}",
                            case.name
                        );
                    }
                }
            }
        };
    check("indexed", ints.clone(), dates.clone()).await;

    // s037 moves out of every range, a new subject lands inside one, and a
    // date moves into the date range.
    fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "delete": [
                    {"@id": "ex:s037", "ex:v": 37},
                    {"@id": "ex:s199", "ex:d": {"@value": day(199), "@type": "xsd:date"}}
                ],
                "insert": [
                    {"@id": "ex:s037", "ex:v": 1000},
                    {"@id": "ex:s500", "ex:v": 33},
                    {"@id": "ex:s199", "ex:d": {"@value": day(41), "@type": "xsd:date"}}
                ]
            }),
        )
        .await
        .expect("update");
    ints[37].1 = 1000;
    ints.push(("ex:s500".to_string(), 33));
    dates[199].1 = day(41);
    check("novelty", ints.clone(), dates.clone()).await;

    fluree
        .reindex(ledger_id, small_leaflets())
        .await
        .expect("reindex ground truth");
    check("reindexed", ints, dates).await;
}
