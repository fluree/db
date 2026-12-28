//! The star top-k fast path (`fast_star_const_order_topk`: constant-object
//! constraints, a numeric lower bound, ORDER BY label, LIMIT) holds with
//! commits pending over the index: each of its reads merges the predicate's
//! novelty.
//!
//! Expected rows are written out by hand. Each query runs on the fast path
//! and on the general pipeline, over the index plus novelty and again fully
//! indexed, on both surfaces.
//!
//! Own test binary: toggles the process-global fast-path kill switch and
//! asserts routing through span capture.

#![cfg(feature = "native")]

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{set_fast_paths_disabled, Fluree, FlureeBuilder, GraphDb, ReindexOptions};
use serde_json::{json, Value};

const LEDGER: &str = "star-topk-novelty:main";
const TOP_K: &str = "star-const-order-topk";
const PREFIX: &str = "PREFIX ex: <http://example.org/>\n";

/// Indexed. `m` has no feature, `n` a value under the bound, `q` another kind.
const BASE: &str = r#"
@prefix ex: <http://example.org/> .
ex:a ex:kind ex:K ; ex:feature ex:f1 ; ex:n 20 ; ex:label "a" .
ex:b ex:kind ex:K ; ex:feature ex:f1 ; ex:n 30 ; ex:label "b" .
ex:c ex:kind ex:K ; ex:feature ex:f1 ; ex:n 40 ; ex:label "c" .
ex:d ex:kind ex:K ; ex:feature ex:f1 ; ex:n 50 ; ex:label "d" .
ex:e ex:kind ex:K ; ex:feature ex:f1 , ex:f2 ; ex:n 60 ; ex:label "e"@en .
ex:m ex:kind ex:K ; ex:n 70 ; ex:label "m" .
ex:n ex:kind ex:K ; ex:feature ex:f1 ; ex:n 5 ; ex:label "n" .
ex:q ex:kind ex:Q ; ex:feature ex:f1 ; ex:n 80 ; ex:label "q" .
"#;

/// Written after the index, in two commits. The second's `ex:feature` rows
/// sort differently by subject and by object (`a` before `new`, `f1` before
/// `f2`). `seven`'s label is a number, which the fast path leaves to the
/// general pipeline.
const TAIL: [&str; 2] = [
    r#"PREFIX ex: <http://example.org/>
       DELETE { ex:a ex:feature ex:f1 . ex:b ex:n 30 . ex:c ex:label "c" . ex:d ex:kind ex:K }
       INSERT { ex:b ex:n 3 . ex:c ex:label "zc" . ex:m ex:feature ex:f1 . ex:n ex:n 15 }
       WHERE {}"#,
    r#"PREFIX ex: <http://example.org/>
       INSERT DATA {
         ex:new ex:kind ex:K ; ex:feature ex:f1 , ex:f9 ; ex:n 90 ; ex:label "0 new" .
         ex:e ex:label "e2"@en .
         ex:a ex:feature ex:f2 .
         ex:seven ex:kind ex:K ; ex:feature ex:f3 ; ex:n 25 ; ex:label 7 .
         ex:c ex:feature ex:f3 .
       }"#,
];

struct Case {
    name: &'static str,
    /// The WHERE body after `?s ex:kind ex:K .`, for SPARQL.
    constraints: &'static str,
    /// The same constraints as JSON-LD node patterns.
    jsonld: Value,
    bound: i64,
    limit: usize,
    expected: &'static [&'static str],
    /// Whether the star top-k path answers, rather than declining to the
    /// general pipeline.
    fast_path: bool,
}

fn cases() -> Vec<Case> {
    vec![
        // a lost its feature, b's value fell under the bound, d left the
        // kind; m gained the feature, n's second value clears the bound, c
        // is renamed, and `new` exists only in novelty.
        Case {
            name: "retracts, replacements and a novelty-only subject",
            constraints: "?s ex:feature ex:f1 .",
            jsonld: json!([{"@id": "?s", "ex:feature": {"@id": "ex:f1"}}]),
            bound: 10,
            limit: 10,
            expected: &["0 new", "e", "e2", "m", "n", "zc"],
            fast_path: true,
        },
        Case {
            name: "the limit cuts the merged order",
            constraints: "?s ex:feature ex:f1 .",
            jsonld: json!([{"@id": "?s", "ex:feature": {"@id": "ex:f1"}}]),
            bound: 10,
            limit: 2,
            expected: &["0 new", "e"],
            fast_path: true,
        },
        Case {
            name: "a bound between an indexed value and its novelty replacement",
            constraints: "?s ex:feature ex:f1 .",
            jsonld: json!([{"@id": "?s", "ex:feature": {"@id": "ex:f1"}}]),
            bound: 65,
            limit: 10,
            expected: &["0 new", "m"],
            fast_path: true,
        },
        Case {
            name: "an object IRI only novelty holds",
            constraints: "?s ex:feature ex:f9 .",
            jsonld: json!([{"@id": "?s", "ex:feature": {"@id": "ex:f9"}}]),
            bound: 10,
            limit: 10,
            expected: &["0 new"],
            fast_path: true,
        },
        Case {
            name: "two constraints, one untouched by novelty",
            constraints: "?s ex:feature ex:f1 . ?s ex:feature ex:f2 .",
            jsonld: json!([
                {"@id": "?s", "ex:feature": {"@id": "ex:f1"}},
                {"@id": "?s", "ex:feature": {"@id": "ex:f2"}}
            ]),
            bound: 10,
            limit: 10,
            expected: &["e", "e2"],
            fast_path: true,
        },
        Case {
            name: "a label that isn't a string",
            constraints: "?s ex:feature ex:f3 .",
            jsonld: json!([{"@id": "?s", "ex:feature": {"@id": "ex:f3"}}]),
            bound: 10,
            limit: 10,
            expected: &["7", "zc"],
            fast_path: false,
        },
    ]
}

fn labels(rows: &Value) -> Vec<String> {
    rows.as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let label = row.as_array().expect("row").last().expect("label");
            match label {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                other => other["@value"].as_str().expect("label text").to_string(),
            }
        })
        .collect()
}

async fn sparql_labels(fluree: &Fluree, db: &GraphDb, case: &Case) -> Vec<String> {
    let query = format!(
        "{PREFIX}SELECT DISTINCT ?s ?label WHERE {{ ?s ex:kind ex:K . {} ?s ex:n ?v \
         FILTER(?v > {}) ?s ex:label ?label }} ORDER BY ?label LIMIT {}",
        case.constraints, case.bound, case.limit
    );
    let rows = fluree
        .query(db, fluree_db_api::QueryInput::Sparql(&query))
        .await
        .unwrap_or_else(|e| panic!("{}: SPARQL: {e}", case.name))
        .to_jsonld(&db.snapshot)
        .expect("rows");
    labels(&rows)
}

async fn jsonld_labels(fluree: &Fluree, db: &GraphDb, case: &Case) -> Vec<String> {
    let mut patterns = vec![json!({"@id": "?s", "ex:kind": {"@id": "ex:K"}})];
    patterns.extend(case.jsonld.as_array().expect("patterns").iter().cloned());
    patterns.push(json!({"@id": "?s", "ex:n": "?v"}));
    patterns.push(json!(["filter", format!("(> ?v {})", case.bound)]));
    patterns.push(json!({"@id": "?s", "ex:label": "?label"}));
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "selectDistinct": ["?s", "?label"],
        "where": patterns,
        "orderBy": ["?label"],
        "limit": case.limit
    });
    let rows = fluree
        .query(db, &query)
        .await
        .unwrap_or_else(|e| panic!("{}: JSON-LD: {e}", case.name))
        .to_jsonld(&db.snapshot)
        .expect("rows");
    labels(&rows)
}

/// RAII restore of the process-global kill switch, including on panic.
struct FastPathGuard;
impl Drop for FastPathGuard {
    fn drop(&mut self) {
        set_fast_paths_disabled(false);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn star_top_k_merges_novelty_and_matches_the_general_pipeline() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "FLUREE_DISABLE_QUERY_FAST_PATHS is set, so the fast-path phase would run \
         generically and pin nothing. Unset it."
    );
    let _guard = FastPathGuard;
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("file-backed Fluree");
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(BASE)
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
    for update in TAIL {
        fluree
            .graph(LEDGER)
            .transact()
            .sparql_update(update)
            .commit()
            .await
            .expect("update");
    }

    let cases = cases();
    let mut failures: Vec<String> = Vec::new();
    // Segment translations the other index order had already made.
    let mut reordered = 0usize;
    for state in ["novelty over an index", "indexed"] {
        if state == "indexed" {
            reindex().await;
        }
        let ledger = fluree.ledger(LEDGER).await.expect("load");
        assert!(ledger.snapshot.range_provider.is_some());
        assert_eq!(
            ledger.snapshot.t < ledger.t(),
            state != "indexed",
            "{state}: novelty pending"
        );
        let db = GraphDb::from_ledger_state(&ledger);
        for disabled in [false, true] {
            set_fast_paths_disabled(disabled);
            for case in &cases {
                let (store, tracing_guard) = span_capture::init_test_tracing();
                let sparql = sparql_labels(&fluree, &db, case).await;
                let jsonld = jsonld_labels(&fluree, &db, case).await;
                let fired = store
                    .find_events("fast-path outcome")
                    .iter()
                    .filter(|e| e.fields.get("site").map(String::as_str) == Some(TOP_K))
                    .filter(|e| e.fields.get("outcome").map(String::as_str) == Some("proceed"))
                    .count();
                reordered += store
                    .find_events("overlay ops: assembled from segments")
                    .iter()
                    .filter_map(|e| e.fields.get("reordered")?.parse::<usize>().ok())
                    .sum::<usize>();
                drop(tracing_guard);
                for (surface, answer) in [("SPARQL", &sparql), ("JSON-LD", &jsonld)] {
                    if answer.as_slice() != case.expected {
                        failures.push(format!(
                            "{state}, fast paths off = {disabled}, {surface}: {}: expected {:?}, \
                             got {answer:?}",
                            case.name, case.expected
                        ));
                    }
                }
                let expected_fired = if disabled || !case.fast_path { 0 } else { 2 };
                if fired != expected_fired {
                    failures.push(format!(
                        "{state}, fast paths off = {disabled}: {}: `{TOP_K}` served {fired} \
                         surface(s), expected {expected_fired}",
                        case.name
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(
        reordered > 0,
        "a predicate read in both orders translates each segment once"
    );
}
