//! Integer arithmetic past i64 stays exact, on every lane.
//!
//! `xsd:integer` is unbounded, and the engine already carries a BigInt for a
//! stored value that does not fit i64. Values that do fit could still overflow
//! when combined, and three lanes each handled that differently:
//!
//! - the fused `SUM(?o)` scan saturated at `i64::MAX`, so a sum past it read as
//!   `9223372036854775807`;
//! - the per-row evaluator's `?o + ?o` returned an overflow error, which
//!   unbinds the row, so `SUM(?o + ?o)` silently left those rows out;
//! - `-?o` and `ABS(?o)` of `i64::MIN` panicked in debug builds and wrapped to
//!   `i64::MIN` in release ones.
//!
//! Each now gives the mathematical answer: a Long when it fits and a BigInt
//! otherwise, which is what the generic SUM's exact accumulator already did for
//! stored BigInts.
//!
//! Every case runs fast and generic, over SPARQL and JSON-LD, in two
//! conditions: everything indexed (the fused leaflet-metadata lane) and an
//! index with novelty on the same predicates (the fused overlay-cursor lane).
//!
//! Own test binary: toggles the process-global fast-path kill switch.

#![cfg(feature = "native")]

use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::{
    set_fast_paths_disabled, CommitOpts, Fluree, FlureeBuilder, FormatterConfig, IndexConfig,
    TxnOpts,
};
use serde_json::{json, Value};

mod support;

const PREFIX: &str = "PREFIX ex: <http://example.org/ns/>\n";

const MAX: &str = "9223372036854775807";
const MIN: &str = "-9223372036854775808";

fn base_data() -> String {
    format!(
        "@prefix ex: <http://example.org/ns/> .\n\
         ex:a ex:big {MAX} .\n\
         ex:b ex:big 9223372036854775806 .\n\
         ex:c ex:neg {MIN} .\n\
         ex:d ex:avg {MAX} .\n\
         ex:e ex:avg 9223372036854775806 .\n"
    )
}

/// Novelty on the summed predicates that leaves each answer unchanged, so the
/// overlay condition shares the indexed condition's expectations.
const NOVELTY: &str = "@prefix ex: <http://example.org/ns/> .\n\
                       ex:z ex:big 0 .\n\
                       ex:z ex:neg 0 .\n";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Routing {
    Any,
    /// The fused lane must answer: its fallback now computes the same value, so
    /// a silent decline is invisible to the value assertions.
    MustFire(&'static str),
}

struct Case {
    name: &'static str,
    sparql: String,
    jsonld: Value,
    /// Rows as `normalize` renders them. JSON-LD carries an integer past i64
    /// as a string, so no reader parses it into a lossy double.
    expected: &'static str,
    routing: Routing,
}

/// `(func ?o)`, or `(func ?x)` over `bind ?x expr` when given an expression:
/// JSON-LD aggregates take a variable, the shape SPARQL lowers `SUM(expr)` to.
fn aggregate(func: &str, predicate: &str, expr: Option<&str>) -> Value {
    let mut where_ = vec![json!({"@id": "?s", predicate: "?o"})];
    let input = match expr {
        Some(expr) => {
            where_.push(json!(["bind", "?x", expr]));
            "?x"
        }
        None => "?o",
    };
    json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": [format!("(as ({func} {input}) ?v)")],
        "where": where_
    })
}

fn expression(expr: &str, subject: &str, predicate: &str) -> Value {
    json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": ["?v"],
        "where": [
            {"@id": subject, predicate: "?o"},
            ["bind", "?v", expr]
        ]
    })
}

fn cases() -> Vec<Case> {
    use Routing::{Any, MustFire};
    vec![
        // MAX + (MAX - 1)
        Case {
            name: "SUM(?o) past i64::MAX",
            sparql: "SELECT (SUM(?o) AS ?v) WHERE { ?s ex:big ?o }".into(),
            jsonld: aggregate("sum", "ex:big", None),
            expected: "[[\"18446744073709551613\"]]",
            routing: MustFire("SUM(?o)"),
        },
        // 2 * (MAX + (MAX - 1)). Generic used to drop both rows and answer 0.
        Case {
            name: "SUM(?o + ?o) past i64::MAX keeps every row",
            sparql: "SELECT (SUM(?o + ?o) AS ?v) WHERE { ?s ex:big ?o }".into(),
            jsonld: aggregate("sum", "ex:big", Some("(+ ?o ?o)")),
            expected: "[[\"36893488147419103226\"]]",
            routing: MustFire("SUM(?o+?o)"),
        },
        // The fused lane used to decline here (checked_abs) and generic panicked.
        Case {
            name: "SUM(ABS(?o)) of i64::MIN",
            sparql: "SELECT (SUM(ABS(?o)) AS ?v) WHERE { ?s ex:neg ?o }".into(),
            jsonld: aggregate("sum", "ex:neg", Some("(abs ?o)")),
            expected: "[[\"9223372036854775808\"]]",
            routing: MustFire("SUM(ABS)"),
        },
        Case {
            name: "AVG(?o) whose sum passes i64::MAX",
            sparql: "SELECT (AVG(?o) AS ?v) WHERE { ?s ex:avg ?o }".into(),
            jsonld: aggregate("avg", "ex:avg", None),
            expected: "[[\"9223372036854775806.5\"]]",
            routing: MustFire("AVG numeric"),
        },
        // ---- per-row arithmetic --------------------------------------------
        Case {
            name: "?o + ?o of i64::MAX",
            sparql: "SELECT ?v WHERE { ex:a ex:big ?o BIND(?o + ?o AS ?v) }".into(),
            jsonld: expression("(+ ?o ?o)", "ex:a", "ex:big"),
            expected: "[[\"18446744073709551614\"]]",
            routing: Any,
        },
        Case {
            name: "?o * ?o of i64::MAX",
            sparql: "SELECT ?v WHERE { ex:a ex:big ?o BIND(?o * ?o AS ?v) }".into(),
            jsonld: expression("(* ?o ?o)", "ex:a", "ex:big"),
            expected: "[[\"85070591730234615847396907784232501249\"]]",
            routing: Any,
        },
        Case {
            name: "?o - 1 of i64::MIN",
            sparql: "SELECT ?v WHERE { ex:c ex:neg ?o BIND(?o - 1 AS ?v) }".into(),
            jsonld: expression("(- ?o 1)", "ex:c", "ex:neg"),
            expected: "[[\"-9223372036854775809\"]]",
            routing: Any,
        },
        Case {
            name: "-?o of i64::MIN",
            sparql: "SELECT ?v WHERE { ex:c ex:neg ?o BIND(-?o AS ?v) }".into(),
            jsonld: expression("(- ?o)", "ex:c", "ex:neg"),
            expected: "[[\"9223372036854775808\"]]",
            routing: Any,
        },
        Case {
            name: "ABS(?o) of i64::MIN",
            sparql: "SELECT ?v WHERE { ex:c ex:neg ?o BIND(ABS(?o) AS ?v) }".into(),
            jsonld: expression("(abs ?o)", "ex:c", "ex:neg"),
            expected: "[[\"9223372036854775808\"]]",
            routing: Any,
        },
    ]
}

async fn insert(fluree: &Fluree, alias: &str, turtle: &str) {
    let ledger = fluree.ledger(alias).await.expect("load ledger");
    let index_config = IndexConfig {
        reindex_min_bytes: 5_000_000_000,
        reindex_max_bytes: 5_000_000_000,
    };
    fluree
        .insert_turtle_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
            None,
        )
        .await
        .expect("insert");
}

async fn setup(with_novelty: bool) -> (tempfile::TempDir, Fluree, String) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let alias = "intoverflow:main".to_string();
    fluree.create_ledger(&alias).await.expect("create_ledger");
    insert(&fluree, &alias, &base_data()).await;
    // The fused lanes only run against a persisted binary index.
    fluree
        .reindex(&alias, ReindexOptions::default())
        .await
        .expect("reindex");
    if with_novelty {
        insert(&fluree, &alias, NOVELTY).await;
    }
    (dir, fluree, alias)
}

async fn run_sparql(fluree: &Fluree, alias: &str, sparql: &str) -> String {
    let full = format!("{PREFIX}{sparql}");
    let snapshot = fluree.graph(alias).load().await.expect("load");
    let out = snapshot
        .query()
        .sparql(&full)
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query {sparql}: {e}"));
    normalize(&out)
}

async fn run_jsonld(fluree: &Fluree, alias: &str, query: &Value) -> String {
    let snapshot = fluree.graph(alias).load().await.expect("load");
    let out = snapshot
        .query()
        .jsonld(query)
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query {query}: {e}"));
    normalize(&out)
}

/// One-column results render as bare values in JSON-LD; wrap them so both
/// surfaces read as rows of cells.
fn normalize(rows: &Value) -> String {
    let rows: Vec<Value> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| match row {
            Value::Array(_) => row.clone(),
            cell => Value::Array(vec![cell.clone()]),
        })
        .collect();
    serde_json::to_string(&rows).expect("serialize rows")
}

/// RAII restore of the process-global kill switch, including on panic.
struct FastPathGuard;
impl Drop for FastPathGuard {
    fn drop(&mut self) {
        set_fast_paths_disabled(false);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn integer_results_past_i64_are_exact_on_every_lane() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "FLUREE_DISABLE_QUERY_FAST_PATHS is set — the fast-path phase of this \
         test would run generically and pin nothing. Unset it."
    );
    let _guard = FastPathGuard;
    let (store, tracing_guard) = support::span_capture::init_test_tracing();

    let mut failures: Vec<String> = Vec::new();
    for (condition, with_novelty) in [("indexed", false), ("overlay", true)] {
        let (_dir, fluree, alias) = setup(with_novelty).await;
        for case in cases() {
            for surface in ["sparql", "jsonld"] {
                let run = || async {
                    match surface {
                        "sparql" => run_sparql(&fluree, &alias, &case.sparql).await,
                        _ => run_jsonld(&fluree, &alias, &case.jsonld).await,
                    }
                };
                set_fast_paths_disabled(false);
                let before = store.find_events("fast-path outcome").len();
                let fast = run().await;
                let proceeded: Vec<String> = store.find_events("fast-path outcome")[before..]
                    .iter()
                    .filter(|e| e.fields.get("outcome").map(String::as_str) == Some("proceed"))
                    .filter_map(|e| e.fields.get("site").cloned())
                    .collect();
                set_fast_paths_disabled(true);
                let generic = run().await;
                set_fast_paths_disabled(false);

                let label = format!("[{condition}/{surface}] {}", case.name);
                if fast != case.expected {
                    failures.push(format!(
                        "{label}: fast lane returned {fast}, expected {}",
                        case.expected
                    ));
                }
                if generic != case.expected {
                    failures.push(format!(
                        "{label}: generic pipeline returned {generic}, expected {}",
                        case.expected
                    ));
                }
                if let Routing::MustFire(site) = case.routing {
                    if !proceeded.iter().any(|s| s == site) {
                        failures.push(format!(
                            "{label}: site `{site}` did not proceed — the fused lane \
                             stopped serving this shape [proceeded: {proceeded:?}]"
                        ));
                    }
                }
            }
        }
    }
    drop(tracing_guard);

    assert!(
        failures.is_empty(),
        "integer overflow found {} failure(s):\n\n{}",
        failures.len(),
        failures.join("\n")
    );
}
