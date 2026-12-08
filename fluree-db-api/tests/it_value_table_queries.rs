//! Counts and magnitude sums over one predicate answer from the index's exact value table, and
//! only where the index alone answers for the query.
//!
//! `GROUP BY ?o` with `COUNT` and a top-k, `COUNT` of a constant object,
//! `COUNT(DISTINCT ?o)` and `SUM(ABS(?o))` each run fast and generic (the kill switch), over
//! SPARQL and JSON-LD, and state whether the table must answer. Where it must
//! not (novelty, time travel), another lane must give the same result.
//!
//! Own test binary: it keeps a table for every entry (the threshold is set
//! once per process with `override_thresholds`) and toggles the
//! process-global kill switch.

#![cfg(feature = "native")]

use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::{
    set_fast_paths_disabled, CommitOpts, Fluree, FlureeBuilder, FormatterConfig, IndexConfig,
    TxnOpts,
};
use fluree_db_core::TimeSpec;
use serde_json::{json, Value};

mod support;

const EX: &str = "http://example.org/ns/";

const DATA: &str = "@prefix ex: <http://example.org/ns/> .
ex:a ex:country ex:US ; ex:size 3 . ex:b ex:country ex:US ; ex:size 3 .
ex:c ex:country ex:US ; ex:size 1 . ex:d ex:country ex:DE ; ex:size 2 .
ex:e ex:country ex:FR ; ex:size 2 . ex:f ex:country ex:DE ; ex:size 2 .
ex:a ex:delta -3 . ex:b ex:delta 5 . ex:c ex:delta -3 .
";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Lane {
    /// The table must answer.
    Table,
    /// The table must not answer; another lane gives the same result.
    NotTable,
}

struct Case {
    name: &'static str,
    site: &'static str,
    sparql: String,
    jsonld: Value,
    expected: &'static str,
}

fn cases() -> Vec<Case> {
    let ctx = json!({"ex": EX});
    vec![
        Case {
            name: "group count top-2",
            site: "group_by_object_count_table",
            sparql: format!(
                "PREFIX ex: <{EX}> SELECT ?o (COUNT(?s) AS ?n) WHERE {{ ?s ex:country ?o }} \
                 GROUP BY ?o ORDER BY DESC(?n) LIMIT 2"
            ),
            jsonld: json!({
                "@context": ctx, "select": ["?o", "(as (count ?s) ?n)"],
                "where": {"@id": "?s", "ex:country": "?o"},
                "groupBy": "?o", "orderBy": "(desc ?n)", "limit": 2
            }),
            expected: r#"[["ex:US",3],["ex:DE",2]]"#,
        },
        Case {
            name: "count of a constant IRI",
            site: "predicate_object_count_table",
            sparql: format!(
                "PREFIX ex: <{EX}> SELECT (COUNT(?s) AS ?n) WHERE {{ ?s ex:country ex:DE }}"
            ),
            jsonld: json!({
                "@context": ctx, "select": ["(as (count ?s) ?n)"],
                "where": {"@id": "?s", "ex:country": {"@id": "ex:DE"}}
            }),
            expected: "[[2]]",
        },
        Case {
            name: "count of a constant number",
            site: "predicate_object_count_table",
            sparql: format!("PREFIX ex: <{EX}> SELECT (COUNT(?s) AS ?n) WHERE {{ ?s ex:size 2 }}"),
            jsonld: json!({
                "@context": ctx, "select": ["(as (count ?s) ?n)"],
                "where": {"@id": "?s", "ex:size": 2}
            }),
            expected: "[[3]]",
        },
        Case {
            name: "count of a constant the table lacks",
            site: "predicate_object_count_table",
            sparql: format!(
                "PREFIX ex: <{EX}> SELECT (COUNT(?s) AS ?n) WHERE {{ ?s ex:country ex:JP }}"
            ),
            jsonld: json!({
                "@context": ctx, "select": ["(as (count ?s) ?n)"],
                "where": {"@id": "?s", "ex:country": {"@id": "ex:JP"}}
            }),
            expected: "[[0]]",
        },
        Case {
            name: "distinct count",
            site: "value table distinct",
            sparql: format!(
                "PREFIX ex: <{EX}> SELECT (COUNT(DISTINCT ?o) AS ?n) WHERE {{ ?s ex:country ?o }}"
            ),
            jsonld: json!({
                "@context": ctx, "select": ["(as (count-distinct ?o) ?n)"],
                "where": {"@id": "?s", "ex:country": "?o"}
            }),
            expected: "[[3]]",
        },
        Case {
            name: "sum of magnitudes",
            site: "value table abs sum",
            sparql: format!(
                "PREFIX ex: <{EX}> SELECT (SUM(ABS(?o)) AS ?n) WHERE {{ ?s ex:delta ?o }}"
            ),
            jsonld: json!({
                "@context": ctx, "select": ["(as (sum ?x) ?n)"],
                "where": [{"@id": "?s", "ex:delta": "?o"}, ["bind", "?x", "(abs ?o)"]]
            }),
            expected: "[[11]]",
        },
    ]
}

fn no_auto_index() -> IndexConfig {
    IndexConfig {
        reindex_min_bytes: usize::MAX,
        reindex_max_bytes: usize::MAX,
    }
}

async fn insert(fluree: &Fluree, id: &str, turtle: &str) {
    let ledger = fluree.ledger(id).await.expect("ledger");
    fluree
        .insert_turtle_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &no_auto_index(),
            None,
        )
        .await
        .expect("insert");
}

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
    serde_json::to_string(&rows).expect("rows")
}

async fn run(fluree: &Fluree, id: &str, at: Option<i64>, case: &Case, sparql: bool) -> String {
    let graph = match at {
        Some(t) => fluree.graph_at(id, TimeSpec::AtT(t)),
        None => fluree.graph(id),
    };
    let snapshot = graph.load().await.expect("load");
    let query = snapshot.query();
    let query = if sparql {
        query.sparql(&case.sparql)
    } else {
        query.jsonld(&case.jsonld)
    };
    let out = query
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", case.name));
    normalize(&out)
}

/// Run every case with the expected answer `expected` (the case's own when
/// `None`), appending failures.
#[allow(clippy::too_many_arguments)]
async fn check(
    fluree: &Fluree,
    id: &str,
    at: Option<i64>,
    condition: &str,
    lane: Lane,
    expected: &dyn Fn(&Case) -> String,
    store: &support::span_capture::SpanStore,
    failures: &mut Vec<String>,
) {
    for case in cases() {
        for sparql in [true, false] {
            let label = format!(
                "[{condition}/{}] {}",
                if sparql { "sparql" } else { "jsonld" },
                case.name
            );
            set_fast_paths_disabled(false);
            let before = store.find_events("fast-path outcome").len();
            let fast = run(fluree, id, at, &case, sparql).await;
            let answered = store.find_events("fast-path outcome")[before..]
                .iter()
                .any(|e| {
                    e.fields.get("site").map(String::as_str) == Some(case.site)
                        && e.fields.get("outcome").map(String::as_str) == Some("proceed")
                });
            set_fast_paths_disabled(true);
            let generic = run(fluree, id, at, &case, sparql).await;
            set_fast_paths_disabled(false);
            let want = expected(&case);
            if fast != want {
                failures.push(format!("{label}: fast {fast}, expected {want}"));
            }
            if generic != want {
                failures.push(format!("{label}: generic {generic}, expected {want}"));
            }
            if answered != (lane == Lane::Table) {
                failures.push(format!("{label}: lane {lane:?}, table answered {answered}"));
            }
        }
    }
}

/// Holds the process-global kill switch for one test: the tests here run on
/// their own threads, and one's generic phase would otherwise disable the
/// other's fast phase. Restores the switch, including on panic.
struct FastPathGuard(#[allow(dead_code)] std::sync::MutexGuard<'static, ()>);

impl FastPathGuard {
    fn acquire() -> Self {
        static SWITCH: std::sync::Mutex<()> = std::sync::Mutex::new(());
        Self(
            SWITCH
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

impl Drop for FastPathGuard {
    fn drop(&mut self) {
        set_fast_paths_disabled(false);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn counts_answer_from_the_value_table_only_when_the_index_alone_answers() {
    let _guard = FastPathGuard::acquire();
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });
    let (store, _tracing) = support::span_capture::init_test_tracing();
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "values-q:main";
    fluree.create_ledger(id).await.expect("create");
    insert(&fluree, id, DATA).await;
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");
    let mut failures = Vec::new();
    let own = |c: &Case| c.expected.to_string();
    check(
        &fluree,
        id,
        None,
        "indexed",
        Lane::Table,
        &own,
        &store,
        &mut failures,
    )
    .await;

    // Novelty on the predicates: the tables are the index's alone.
    insert(
        &fluree,
        id,
        "@prefix ex: <http://example.org/ns/> .\n\
         ex:g ex:country ex:DE ; ex:size 2 ; ex:delta -4 . ex:h ex:country ex:DE ; ex:size 2 .",
    )
    .await;
    let with_g = |c: &Case| {
        match c.name {
            "group count top-2" => r#"[["ex:DE",4],["ex:US",3]]"#,
            "count of a constant IRI" => "[[4]]",
            "count of a constant number" => "[[5]]",
            "sum of magnitudes" => "[[15]]",
            other => {
                cases()
                    .into_iter()
                    .find(|k| k.name == other)
                    .unwrap()
                    .expected
            }
        }
        .to_string()
    };
    check(
        &fluree,
        id,
        None,
        "novelty",
        Lane::NotTable,
        &with_g,
        &store,
        &mut failures,
    )
    .await;

    // Indexed again: the tables answer the new state, and a read as of the
    // first commit is time travel, which they cannot answer.
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");
    check(
        &fluree,
        id,
        None,
        "reindexed",
        Lane::Table,
        &with_g,
        &store,
        &mut failures,
    )
    .await;
    check(
        &fluree,
        id,
        Some(1),
        "as of t=1",
        Lane::NotTable,
        &own,
        &store,
        &mut failures,
    )
    .await;

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Cypher's histogram of a property over a label, with and without a filter
/// on the value, reads the property's exact value table where the index alone
/// answers. A node with two values, a node with none, novelty and the generic
/// pipeline all give the same groups.
#[tokio::test(flavor = "current_thread")]
async fn cypher_histogram_answers_from_the_value_table() {
    const SITE: &str = "group_by_object_count_table";
    let _guard = FastPathGuard::acquire();
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });
    let (store, _tracing) = support::span_capture::init_test_tracing();
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "values-cypher:main";
    fluree.create_ledger(id).await.expect("create");
    let insert_nodes = |nodes: Value| {
        let fluree = &fluree;
        async move {
            let ledger = fluree.ledger(id).await.expect("ledger");
            fluree
                .insert_with_opts(
                    ledger,
                    &json!({"@graph": nodes}),
                    TxnOpts::default(),
                    CommitOpts::default(),
                    &no_auto_index(),
                )
                .await
                .expect("insert");
        }
    };
    insert_nodes(json!([
        {"@id": "a", "@type": "Person", "age": [25, 30]},
        {"@id": "b", "@type": "Person"},
        {"@id": "c", "@type": "Person", "age": 30},
        {"@id": "d", "@type": "Person", "age": 40}
    ]))
    .await;
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");

    // The histogram's groups, sorted, and whether the table answered.
    let histogram = |text: &'static str| {
        let (fluree, store) = (&fluree, &store);
        async move {
            let before = store.find_events("fast-path outcome").len();
            let db = fluree.db(id).await.expect("view");
            let cj = fluree
                .query_cypher(&db, text)
                .await
                .unwrap_or_else(|e| panic!("{text}: {e}"))
                .to_cypher_json_async(db.as_graph_db_ref())
                .await
                .unwrap_or_else(|e| panic!("{text}: {e}"));
            let mut groups: Vec<Value> = cj["results"][0]["data"]
                .as_array()
                .expect("rows")
                .iter()
                .map(|r| r["row"].clone())
                .collect();
            groups.sort_by_key(std::string::ToString::to_string);
            let from_table = store.find_events("fast-path outcome")[before..]
                .iter()
                .any(|e| {
                    e.fields.get("site").map(String::as_str) == Some(SITE)
                        && e.fields.get("outcome").map(String::as_str) == Some("proceed")
                });
            (json!(groups), from_table)
        }
    };
    let all = "MATCH (n:Person) RETURN n.age, COUNT(*)";
    let adults = "MATCH (n:Person) WHERE n.age >= 30 RETURN n.age, COUNT(*)";
    let check = |condition: &'static str, text: &'static str, expected: Value, table: bool| {
        let histogram = &histogram;
        async move {
            let (groups, from_table) = histogram(text).await;
            assert_eq!(groups, expected, "[{condition}] {text}");
            assert_eq!(from_table, table, "[{condition}] {text}: table lane");
            set_fast_paths_disabled(true);
            let (generic, _) = histogram(text).await;
            set_fast_paths_disabled(false);
            assert_eq!(generic, expected, "[{condition}] {text}: generic");
        }
    };
    check(
        "indexed",
        all,
        json!([[25, 1], [30, 2], [40, 1], [null, 1]]),
        true,
    )
    .await;
    check("indexed", adults, json!([[30, 2], [40, 1]]), true).await;

    // Novelty on the property: the table is the index's alone.
    insert_nodes(json!([{"@id": "e", "@type": "Person", "age": 25}])).await;
    check(
        "novelty",
        all,
        json!([[25, 2], [30, 2], [40, 1], [null, 1]]),
        false,
    )
    .await;
}
