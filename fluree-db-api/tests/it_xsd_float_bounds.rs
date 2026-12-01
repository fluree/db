//! A stored `xsd:float` compares as FILTER compares it on every path: rounded
//! to single precision, then compared with the bound at full precision. A
//! float is stored as the double nearest its shortest decimal form, so
//! `"0.3"^^xsd:float` keys at 0.3 while FILTER compares 0.300000011920…, which
//! is above `0.3`. Each comparison is checked against its generic form,
//! `IF(true, comparison, false)`, which no fast path or pushdown reads, on
//! novelty and on the index.

#![cfg(feature = "native")]

use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions};
use serde_json::{json, Value};

const LEDGER: &str = "float-bounds:main";
const PREFIXES: &str = "PREFIX ex: <http://example.org/>\n";

/// All `xsd:float`. `ex:a` holds 16777216 and `ex:b` 16777217, equal at
/// single precision. `ex:c` holds 0.3 and `ex:d` 0.1, each a little above
/// that decimal at single precision.
const DATA: &str = "@prefix ex: <http://example.org/> .\n\
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\
    ex:a ex:x \"16777216\"^^xsd:float .\n\
    ex:b ex:x \"16777217\"^^xsd:float .\n\
    ex:c ex:x \"0.3\"^^xsd:float .\n\
    ex:d ex:x \"0.1\"^^xsd:float .\n";

/// `(comparison, expected subjects)`.
const CASES: &[(&str, &[&str])] = &[
    ("< 16777217", &["a", "b", "c", "d"]),
    ("<= 16777216", &["a", "b", "c", "d"]),
    ("> 16777216", &[]),
    (">= 16777217", &[]),
    ("= 16777216", &["a", "b"]),
    ("= 16777217", &[]),
    ("!= 16777216", &["c", "d"]),
    ("!= 16777217", &["a", "b", "c", "d"]),
    ("> 0.3", &["a", "b", "c"]),
    ("< 0.3", &["d"]),
    ("= 0.3e0", &[]),
    ("> 0.1e0", &["a", "b", "c", "d"]),
    ("= 0.1e0", &[]),
    ("<= 0.1e0", &[]),
];

fn sparql_select(filter: &str) -> String {
    format!("{PREFIXES}SELECT ?s WHERE {{ ?s ex:x ?x FILTER({filter}) }} ORDER BY ?s")
}

fn sparql_count(filter: &str) -> String {
    format!("{PREFIXES}SELECT (COUNT(?s) AS ?n) WHERE {{ ?s ex:x ?x FILTER({filter}) }}")
}

/// `?x <op> n` as a JSON-LD filter expression.
fn jsonld_filter(comparison: &str) -> String {
    let (op, n) = comparison.split_once(' ').expect("op and number");
    format!("({op} ?x {n})")
}

async fn sparql_column(fluree: &Fluree, sparql: &str) -> Vec<String> {
    let db = fluree.db(LEDGER).await.expect("view");
    let out = fluree
        .query(&db, sparql)
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"))
        .to_sparql_json(&db.snapshot)
        .expect("SPARQL JSON");
    out["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|row| {
            let value = row.as_object().and_then(|r| r.values().next());
            let text = value.and_then(|v| v["value"].as_str()).unwrap_or("unbound");
            text.rsplit('/').next().unwrap_or(text).to_string()
        })
        .collect()
}

async fn jsonld_rows(fluree: &Fluree, query: &Value) -> Value {
    let db = fluree.db(LEDGER).await.expect("view");
    fluree
        .query(&db, query)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .to_jsonld(&db.snapshot)
        .expect("JSON-LD")
}

/// Every case on the ledger as it stands, as `(label, answer)` failures.
async fn check(fluree: &Fluree, state: &str) -> Vec<String> {
    let mut failures = Vec::new();
    for (comparison, expected) in CASES {
        let filter = format!("?x {comparison}");
        let generic = format!("IF(true, {filter}, false)");
        let expected: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
        let count = vec![expected.len().to_string()];
        for (what, sparql, want) in [
            ("SELECT", sparql_select(&filter), &expected),
            ("generic SELECT", sparql_select(&generic), &expected),
            ("COUNT", sparql_count(&filter), &count),
            ("generic COUNT", sparql_count(&generic), &count),
        ] {
            let got = sparql_column(fluree, &sparql).await;
            if &got != want {
                failures.push(format!(
                    "{state}, SPARQL {what} ?x {comparison}: {got:?}, expected {want:?}"
                ));
            }
        }

        let context = json!({"ex": "http://example.org/"});
        let expr = jsonld_filter(comparison);
        let generic_expr = format!("(if true {expr} false)");
        for (what, e) in [("filter", &expr), ("generic filter", &generic_expr)] {
            let select = json!({
                "@context": context, "select": "?s", "orderBy": "?s",
                "where": [{"@id": "?s", "ex:x": "?x"}, ["filter", e]]
            });
            let rows = jsonld_rows(fluree, &select).await;
            let got: Vec<String> = rows
                .as_array()
                .expect("rows")
                .iter()
                .filter_map(|r| r.as_str().map(|s| s.trim_start_matches("ex:").to_string()))
                .collect();
            if got != expected {
                failures.push(format!(
                    "{state}, JSON-LD {what} ?x {comparison}: {got:?}, expected {expected:?}"
                ));
            }
            let count_query = json!({
                "@context": context, "select": ["(count ?s)"],
                "where": [{"@id": "?s", "ex:x": "?x"}, ["filter", e]]
            });
            let rows = jsonld_rows(fluree, &count_query).await;
            let got = rows.as_array().and_then(|r| r.first()).map(|r| match r {
                Value::Array(cells) => cells.first().cloned().unwrap_or(Value::Null),
                other => other.clone(),
            });
            if got != Some(json!(expected.len())) {
                failures.push(format!(
                    "{state}, JSON-LD {what} COUNT ?x {comparison}: {got:?}, expected {}",
                    expected.len()
                ));
            }
        }
    }
    failures
}

#[tokio::test]
async fn a_stored_float_compares_at_single_precision_on_every_path() {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(DATA)
        .commit()
        .await
        .expect("insert");
    let mut failures = check(&fluree, "novelty").await;

    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    let ledger = fluree.ledger(LEDGER).await.expect("load");
    assert_eq!(ledger.snapshot.t, ledger.t(), "every value is indexed");
    failures.extend(check(&fluree, "indexed").await);

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
