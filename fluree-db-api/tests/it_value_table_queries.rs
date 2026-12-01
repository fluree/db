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

#[tokio::test(flavor = "current_thread")]
async fn counts_answer_from_the_value_table_only_when_the_index_alone_answers() {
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
