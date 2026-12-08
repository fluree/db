//! A numeric range bound pushed into a scan seeks its key window with commits
//! pending, as long as the predicate's novelty holds only the type its index
//! holds. Novelty of another numeric type leaves the scan to read every value
//! of the predicate, since a value of that type sorts outside the window.
//!
//! Expected rows are written out by hand, over the index plus novelty and
//! again fully indexed, on both surfaces.
//!
//! Own test binary: asserts routing through span capture.

#![cfg(feature = "native")]

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{Fluree, FlureeBuilder, GraphDb, QueryInput, ReindexOptions};
use serde_json::{json, Value};

const LEDGER: &str = "numeric-range-seek-novelty:main";
const SEEK: &str = "numeric_range_seek";

/// Indexed: `ex:s0`..`ex:s39`, each with `ex:v` and `ex:w` equal to its
/// number, and `ex:d` that number and a half, a decimal.
fn base() -> String {
    let mut turtle = String::from("@prefix ex: <http://example.org/> .\n");
    for i in 0..40 {
        turtle.push_str(&format!("ex:s{i} ex:v {i} ; ex:w {i} ; ex:d {i}.5 .\n"));
    }
    turtle
}

/// Written after the index. `ex:v` gets integers only: one value moves out of
/// the window, one subject gains a second value inside it, one outside it,
/// and a new subject lands inside. `ex:w` gets a decimal inside the window
/// and `ex:d` an integer, each beside a value of the predicate's indexed type:
/// a decimal sorts after every integer.
const TAIL: &str = r"PREFIX ex: <http://example.org/>
    DELETE { ex:s35 ex:v 35 }
    INSERT {
      ex:s35 ex:v 5 . ex:s2 ex:v 36 . ex:s3 ex:v 1 . ex:new ex:v 38 .
      ex:new ex:w 37.5 . ex:s3 ex:w 2 .
      ex:new ex:d 38 . ex:s3 ex:d 2.5 .
    }
    WHERE {}";

struct Case {
    name: &'static str,
    predicate: &'static str,
    sparql: &'static str,
    jsonld: &'static str,
    /// `subject=value`, sorted.
    expected: &'static [&'static str],
    /// Whether the scan seeks the window with the tail in novelty, and once
    /// the tail is indexed.
    seeks: [bool; 2],
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "above, integer novelty",
            predicate: "ex:v",
            sparql: "?o > 30",
            jsonld: "(> ?o 30)",
            expected: &[
                "new=38", "s2=36", "s31=31", "s32=32", "s33=33", "s34=34", "s36=36", "s37=37",
                "s38=38", "s39=39",
            ],
            seeks: [true, true],
        },
        Case {
            name: "half-open range, integer novelty",
            predicate: "ex:v",
            sparql: "?o >= 33 && ?o < 37",
            jsonld: "(and (>= ?o 33) (< ?o 37))",
            expected: &["s2=36", "s33=33", "s34=34", "s36=36"],
            seeks: [true, true],
        },
        Case {
            name: "at most, integer novelty",
            predicate: "ex:v",
            sparql: "?o <= 1",
            jsonld: "(<= ?o 1)",
            expected: &["s0=0", "s1=1", "s3=1"],
            seeks: [true, true],
        },
        // The decimal is a second type on the predicate, in novelty and then
        // in the index.
        Case {
            name: "above, decimal novelty",
            predicate: "ex:w",
            sparql: "?o > 30",
            jsonld: "(> ?o 30)",
            expected: &[
                "new=37.5", "s31=31", "s32=32", "s33=33", "s34=34", "s35=35", "s36=36", "s37=37",
                "s38=38", "s39=39",
            ],
            seeks: [false, false],
        },
        Case {
            name: "above, integer novelty over decimals",
            predicate: "ex:d",
            sparql: "?o > 30",
            jsonld: "(> ?o 30)",
            expected: &[
                "new=38", "s30=30.5", "s31=31.5", "s32=32.5", "s33=33.5", "s34=34.5", "s35=35.5",
                "s36=36.5", "s37=37.5", "s38=38.5", "s39=39.5",
            ],
            seeks: [false, false],
        },
    ]
}

fn pairs(rows: &Value) -> Vec<String> {
    let text = |v: &Value| match v {
        Value::String(s) => s.clone(),
        Value::Object(o) => match &o["@value"] {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        },
        other => other.to_string(),
    };
    let mut out: Vec<String> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let subject = text(&row[0]);
            let local = subject.rsplit(['/', ':']).next().expect("local name");
            format!("{local}={}", text(&row[1]))
        })
        .collect();
    out.sort();
    out
}

async fn answer(fluree: &Fluree, db: &GraphDb, case: &Case, sparql: bool) -> Vec<String> {
    let text = format!(
        "PREFIX ex: <http://example.org/> SELECT ?s ?o WHERE {{ ?s {} ?o FILTER({}) }}",
        case.predicate, case.sparql
    );
    let jsonld = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s", "?o"],
        "where": [{"@id": "?s", case.predicate: "?o"}, ["filter", case.jsonld]]
    });
    let input = if sparql {
        QueryInput::Sparql(&text)
    } else {
        QueryInput::JsonLd(&jsonld)
    };
    let rows = fluree
        .query(db, input)
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", case.name))
        .to_jsonld(&db.snapshot)
        .expect("rows");
    pairs(&rows)
}

#[tokio::test(flavor = "current_thread")]
async fn a_numeric_range_scan_seeks_its_window_under_same_type_novelty() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("file-backed Fluree");
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(&base())
        .commit()
        .await
        .expect("insert");
    let reindex = || async {
        fluree
            .reindex(LEDGER, ReindexOptions::default())
            .await
            .expect("full rebuild");
        fluree.disconnect_ledger(LEDGER).await;
    };
    reindex().await;
    fluree
        .graph(LEDGER)
        .transact()
        .sparql_update(TAIL)
        .commit()
        .await
        .expect("update");

    let mut failures: Vec<String> = Vec::new();
    for (state, name) in ["novelty over an index", "indexed"].into_iter().enumerate() {
        if name == "indexed" {
            reindex().await;
        }
        let ledger = fluree.ledger(LEDGER).await.expect("load");
        assert!(ledger.snapshot.range_provider.is_some());
        assert_eq!(
            ledger.snapshot.t < ledger.t(),
            name != "indexed",
            "{name}: novelty pending"
        );
        let db = GraphDb::from_ledger_state(&ledger);
        for case in cases() {
            for sparql in [true, false] {
                let surface = if sparql { "SPARQL" } else { "JSON-LD" };
                let (store, tracing_guard) = span_capture::init_test_tracing();
                let got = answer(&fluree, &db, &case, sparql).await;
                let seeks = store
                    .find_events("fast-path outcome")
                    .iter()
                    .filter(|e| e.fields.get("site").map(String::as_str) == Some(SEEK))
                    .count();
                drop(tracing_guard);
                if got != case.expected {
                    failures.push(format!(
                        "{name}, {surface}: {}: expected {:?}, got {got:?}",
                        case.name, case.expected
                    ));
                }
                if (seeks > 0) != case.seeks[state] {
                    failures.push(format!(
                        "{name}, {surface}: {}: {seeks} window seek(s), expected {}",
                        case.name,
                        if case.seeks[state] { "one" } else { "none" }
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
