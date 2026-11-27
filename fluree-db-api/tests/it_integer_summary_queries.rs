//! `SUM(?o)` and `AVG(?o)` over one predicate answer from the index's exact
//! integer summary, and only where the index alone answers for the query.
//!
//! Every case runs fast and generic (the kill switch), over SPARQL and
//! JSON-LD, and states whether the summary lane must answer. Where it must
//! not, the scan or the generic pipeline must still give the right answer:
//! a property with a value outside the integer family, novelty, time travel,
//! and an index that kept no ID statistics at all.
//!
//! Own test binary: it keeps a summary for every entry (the threshold is read
//! once per process from `FLUREE_STATS_INTEGER_MIN_VALUES`) and toggles the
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

const SITE: &str = "integer summary";
const NOVELTY_SITE: &str = "integer summary + novelty";
const PREFIX: &str = "PREFIX ex: <http://example.org/ns/>\n";

const DATA: &str = "@prefix ex: <http://example.org/ns/> .
ex:a ex:n 10 . ex:b ex:n 20 . ex:c ex:n 30 .
ex:a ex:big 9223372036854775807 . ex:b ex:big 9223372036854775807 .
ex:a ex:mix 1 . ex:b ex:mix \"one\" .
";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    /// The index's summary must answer.
    Summary,
    /// The summary corrected for novelty must answer.
    Corrected,
    /// No summary lane may answer; another lane gives the same result.
    NotSummary,
}

struct Case {
    name: &'static str,
    func: &'static str,
    predicate: &'static str,
    expected: &'static str,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "SUM",
            func: "SUM",
            predicate: "n",
            expected: "[[60]]",
        },
        Case {
            name: "AVG",
            func: "AVG",
            predicate: "n",
            expected: "[[\"20\"]]",
        },
        Case {
            name: "SUM past i64",
            func: "SUM",
            predicate: "big",
            expected: "[[\"18446744073709551614\"]]",
        },
        Case {
            name: "AVG past i64",
            func: "AVG",
            predicate: "big",
            expected: "[[\"9223372036854775807\"]]",
        },
    ]
}

/// SUM and AVG over `ex:mix`, which holds a string: a type error, so both
/// are unbound, and never from the summary.
fn mixed_cases() -> Vec<Case> {
    ["SUM", "AVG"]
        .into_iter()
        .map(|func| Case {
            name: "mixed",
            func,
            predicate: "mix",
            expected: "[[null]]",
        })
        .collect()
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

async fn indexed_ledger(dir: &std::path::Path) -> (Fluree, String) {
    std::env::set_var("FLUREE_STATS_INTEGER_MIN_VALUES", "0");
    let fluree = FlureeBuilder::file(dir.to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-q:main".to_string();
    fluree.create_ledger(&id).await.expect("create");
    insert(&fluree, &id, DATA).await;
    fluree
        .reindex(&id, ReindexOptions::default())
        .await
        .expect("reindex");
    (fluree, id)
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
    let jsonld = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": [format!("(as ({} ?o) ?v)", case.func.to_lowercase())],
        "where": {"@id": "?s", format!("ex:{}", case.predicate): "?o"}
    });
    let sparql_text = format!(
        "{PREFIX}SELECT ({}(?o) AS ?v) WHERE {{ ?s ex:{} ?o }}",
        case.func, case.predicate
    );
    let query = if sparql {
        query.sparql(&sparql_text)
    } else {
        query.jsonld(&jsonld)
    };
    let out = query
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", case.name));
    normalize(&out)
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

/// Run every case in `condition`, appending failures.
async fn check(
    fluree: &Fluree,
    id: &str,
    at: Option<i64>,
    condition: &str,
    cases: &[(Case, Lane)],
    store: &support::span_capture::SpanStore,
    failures: &mut Vec<String>,
) {
    for (case, lane) in cases {
        for sparql in [true, false] {
            let label = format!(
                "[{condition}/{}] {} {}(ex:{})",
                if sparql { "sparql" } else { "jsonld" },
                case.name,
                case.func,
                case.predicate
            );
            set_fast_paths_disabled(false);
            let before = store.find_events("fast-path outcome").len();
            let fast = run(fluree, id, at, case, sparql).await;
            let proceeded = |site: &str| {
                store.find_events("fast-path outcome")[before..]
                    .iter()
                    .any(|e| {
                        e.fields.get("site").map(String::as_str) == Some(site)
                            && e.fields.get("outcome").map(String::as_str) == Some("proceed")
                    })
            };
            let (indexed, corrected) = (proceeded(SITE), proceeded(NOVELTY_SITE));
            set_fast_paths_disabled(true);
            let generic = run(fluree, id, at, case, sparql).await;
            set_fast_paths_disabled(false);
            if fast != case.expected {
                failures.push(format!("{label}: fast {fast}, expected {}", case.expected));
            }
            if generic != case.expected {
                failures.push(format!(
                    "{label}: generic {generic}, expected {}",
                    case.expected
                ));
            }
            let wrong = match lane {
                Lane::Summary => !indexed || corrected,
                Lane::Corrected => indexed || !corrected,
                Lane::NotSummary => indexed || corrected,
            };
            if wrong {
                failures.push(format!(
                    "{label}: lane — indexed summary {indexed}, corrected {corrected}"
                ));
            }
        }
    }
}

fn with_lane(cases: Vec<Case>, lane: Lane) -> Vec<(Case, Lane)> {
    cases.into_iter().map(|c| (c, lane)).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn sum_and_avg_answer_from_the_summary_only_where_the_index_alone_answers() {
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "FLUREE_DISABLE_QUERY_FAST_PATHS is set: the fast phase would pin nothing"
    );
    let _guard = FastPathGuard::acquire();
    let (store, tracing_guard) = support::span_capture::init_test_tracing();
    let mut failures = Vec::new();

    let dir = tempfile::tempdir().expect("tmpdir");
    let (fluree, id) = indexed_ledger(dir.path()).await;
    let mut indexed = with_lane(cases(), Lane::Summary);
    indexed.extend(with_lane(mixed_cases(), Lane::NotSummary));
    check(
        &fluree,
        &id,
        None,
        "indexed",
        &indexed,
        &store,
        &mut failures,
    )
    .await;

    // Unindexed novelty on the predicate: the summary is the index's alone.
    insert(
        &fluree,
        &id,
        "@prefix ex: <http://example.org/ns/> .\nex:d ex:n 40 .",
    )
    .await;
    let novelty = vec![
        (
            Case {
                name: "with novelty",
                func: "SUM",
                predicate: "n",
                expected: "[[100]]",
            },
            Lane::NotSummary,
        ),
        (
            Case {
                name: "with novelty",
                func: "AVG",
                predicate: "n",
                expected: "[[\"25\"]]",
            },
            Lane::NotSummary,
        ),
    ];
    check(
        &fluree,
        &id,
        None,
        "novelty",
        &novelty,
        &store,
        &mut failures,
    )
    .await;

    // Indexed again, read as of the first commit: time travel.
    fluree
        .reindex(&id, ReindexOptions::default())
        .await
        .expect("reindex");
    check(
        &fluree,
        &id,
        None,
        "reindexed",
        &[(
            Case {
                name: "after the new value is indexed",
                func: "SUM",
                predicate: "n",
                expected: "[[100]]",
            },
            Lane::Summary,
        )],
        &store,
        &mut failures,
    )
    .await;
    check(
        &fluree,
        &id,
        Some(1),
        "time travel",
        &with_lane(cases().into_iter().take(2).collect(), Lane::NotSummary),
        &store,
        &mut failures,
    )
    .await;

    // An import that kept no ID statistics has no summaries to read.
    let no_stats_dir = tempfile::tempdir().expect("tmpdir");
    let ttl = no_stats_dir.path().join("data.ttl");
    std::fs::write(&ttl, DATA).expect("write data");
    let no_stats =
        FlureeBuilder::file(no_stats_dir.path().join("db").to_string_lossy().to_string())
            .build()
            .expect("build Fluree");
    no_stats
        .create("intsum-nostats:main")
        .import(&ttl)
        .collect_id_stats(false)
        .execute()
        .await
        .expect("import");
    check(
        &no_stats,
        "intsum-nostats:main",
        None,
        "no ID stats",
        &with_lane(cases(), Lane::NotSummary),
        &store,
        &mut failures,
    )
    .await;

    drop(tracing_guard);
    assert!(
        failures.is_empty(),
        "{} failure(s):\n\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn case(name: &'static str, func: &'static str, expected: &'static str) -> Case {
    Case {
        name,
        func,
        predicate: "p",
        expected,
    }
}

async fn update(fluree: &Fluree, id: &str, sparql: &str) {
    fluree
        .graph(id)
        .transact()
        .sparql_update(&format!("{PREFIX}{sparql}"))
        .index_config(no_auto_index())
        .commit()
        .await
        .unwrap_or_else(|e| panic!("update {sparql}: {e}"));
}

/// Novelty on a predicate spread over many leaves: the index's summary,
/// corrected over the subject ranges novelty touches, answers; unrelated
/// novelty leaves it as indexed; changes touching most leaves fall back.
#[tokio::test(flavor = "current_thread")]
async fn novelty_corrects_the_summary_over_the_ranges_it_touches() {
    let _guard = FastPathGuard::acquire();
    let (store, tracing_guard) = support::span_capture::init_test_tracing();
    let mut failures = Vec::new();
    std::env::set_var("FLUREE_STATS_INTEGER_MIN_VALUES", "0");

    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-spread:main";
    fluree.create_ledger(id).await.expect("create");
    let values: Vec<String> = (1..=40).map(|i| format!("ex:p{i} ex:p {i} .")).collect();
    insert(
        &fluree,
        id,
        &format!(
            "@prefix ex: <http://example.org/ns/> .\n{}",
            values.join("\n")
        ),
    )
    .await;
    let tiny_leaves = fluree_db_api::IndexerConfig::small()
        .with_leaflet_rows(2)
        .with_leaf_rows(4);
    let indexed = fluree
        .reindex(
            id,
            ReindexOptions::default().with_indexer_config(tiny_leaves),
        )
        .await
        .expect("reindex");
    let index_t = indexed.index_t;
    let sum_40 = "[[820]]";
    check(
        &fluree,
        id,
        None,
        "spread indexed",
        &[(case("indexed", "SUM", sum_40), Lane::Summary)],
        &store,
        &mut failures,
    )
    .await;

    insert(
        &fluree,
        id,
        "@prefix ex: <http://example.org/ns/> .\nex:other ex:q 1 .",
    )
    .await;
    check(
        &fluree,
        id,
        None,
        "unrelated novelty",
        &[(case("unrelated", "SUM", sum_40), Lane::Corrected)],
        &store,
        &mut failures,
    )
    .await;

    // A new value, a reassertion and an absent retraction: +41 only.
    update(
        &fluree,
        id,
        "INSERT DATA { ex:p41 ex:p 41 . ex:p5 ex:p 5 } ; DELETE DATA { ex:p6 ex:p 999 }",
    )
    .await;
    let changed = vec![
        (case("new value", "SUM", "[[861]]"), Lane::Corrected),
        (case("new value", "AVG", "[[\"21\"]]"), Lane::Corrected),
    ];
    check(
        &fluree,
        id,
        None,
        "novelty",
        &changed,
        &store,
        &mut failures,
    )
    .await;
    // Read at the index's `t`, the novelty above it is out of view, so the
    // index alone answers.
    check(
        &fluree,
        id,
        Some(index_t),
        "at the index t",
        &[(case("at index t", "SUM", sum_40), Lane::Summary)],
        &store,
        &mut failures,
    )
    .await;

    // A value becomes a string: no summary answer, and SUM is a type error.
    update(
        &fluree,
        id,
        "DELETE DATA { ex:p7 ex:p 7 } ; INSERT DATA { ex:p7 ex:p \"seven\" }",
    )
    .await;
    check(
        &fluree,
        id,
        None,
        "type change",
        &[(case("string value", "SUM", "[[null]]"), Lane::NotSummary)],
        &store,
        &mut failures,
    )
    .await;
    // Deleting it makes the population all integers again.
    update(&fluree, id, "DELETE DATA { ex:p7 ex:p \"seven\" }").await;
    let back = vec![
        (case("string deleted", "SUM", "[[854]]"), Lane::Corrected),
        (
            case("string deleted", "AVG", "[[\"21.35\"]]"),
            Lane::Corrected,
        ),
    ];
    check(
        &fluree,
        id,
        None,
        "string deleted",
        &back,
        &store,
        &mut failures,
    )
    .await;

    // Changes in most leaves: the scan is cheaper than reading each twice.
    let scattered: Vec<String> = (1..=40)
        .step_by(2)
        .filter(|i| *i != 7)
        .map(|i| format!("ex:p{i} ex:p {i} ."))
        .collect();
    update(
        &fluree,
        id,
        &format!("DELETE DATA {{ {} }}", scattered.join(" ")),
    )
    .await;
    let remaining: i64 = (1..=41).filter(|i| i % 2 == 0 || *i == 41).sum();
    let expected: &'static str = Box::leak(format!("[[{remaining}]]").into_boxed_str());
    check(
        &fluree,
        id,
        None,
        "scattered",
        &[(case("scattered", "SUM", expected), Lane::NotSummary)],
        &store,
        &mut failures,
    )
    .await;

    drop(tracing_guard);
    assert!(
        failures.is_empty(),
        "{} failure(s):\n\n{}",
        failures.len(),
        failures.join("\n")
    );
}
