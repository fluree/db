//! `SUM(?o)` and `AVG(?o)` over one predicate answer from the index's exact
//! integer summary, and only where the index alone answers for the query.
//!
//! Every case runs fast and generic (the kill switch), over SPARQL and
//! JSON-LD, and states whether the summary lane must answer. Where it must
//! not, the scan or the generic pipeline must still give the right answer:
//! a property with a value outside the integer family, novelty, time travel,
//! and an index that kept no ID statistics at all.
//!
//! Own test binary: it keeps a summary for every entry (the threshold is set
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
    /// The aggregate's argument when not `?o`: SPARQL, then JSON-LD.
    arg: Option<(&'static str, &'static str)>,
    predicate: &'static str,
    expected: &'static str,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "SUM",
            func: "SUM",
            arg: None,
            predicate: "n",
            expected: "[[60]]",
        },
        Case {
            name: "AVG",
            func: "AVG",
            arg: None,
            predicate: "n",
            expected: "[[\"20\"]]",
        },
        Case {
            name: "SUM past i64",
            func: "SUM",
            arg: None,
            predicate: "big",
            expected: "[[\"18446744073709551614\"]]",
        },
        Case {
            name: "AVG past i64",
            func: "AVG",
            arg: None,
            predicate: "big",
            expected: "[[\"9223372036854775807\"]]",
        },
        Case {
            name: "SUM of a rounding",
            func: "SUM",
            arg: Some(("ROUND(?o)", "(round ?o)")),
            predicate: "n",
            expected: "[[60]]",
        },
        Case {
            name: "SUM of a floor",
            func: "SUM",
            arg: Some(("FLOOR(?o)", "(floor ?o)")),
            predicate: "n",
            expected: "[[60]]",
        },
        Case {
            name: "SUM of a ceiling",
            func: "SUM",
            arg: Some(("CEIL(?o)", "(ceil ?o)")),
            predicate: "n",
            expected: "[[60]]",
        },
        Case {
            name: "SUM of a doubling",
            func: "SUM",
            arg: Some(("?o + ?o", "(+ ?o ?o)")),
            predicate: "n",
            expected: "[[120]]",
        },
        Case {
            name: "SUM of a doubling past i64",
            func: "SUM",
            arg: Some(("?o + ?o", "(+ ?o ?o)")),
            predicate: "big",
            expected: "[[\"36893488147419103228\"]]",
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
            arg: None,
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
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });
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

/// The graph a query reads.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Scope {
    /// The ledger's default graph.
    Default,
    /// `FROM <urn:g1>`; JSON-LD `from: "L#urn:g1"`.
    FromG1,
    /// `GRAPH <urn:g2> { … }`; JSON-LD `["graph", "urn:g2", …]`.
    GraphG2,
}

const G1: &str = "urn:g1";
const G2: &str = "urn:g2";

async fn run_in(
    fluree: &Fluree,
    id: &str,
    at: Option<i64>,
    scope: Scope,
    case: &Case,
    sparql: bool,
) -> String {
    let pattern = json!({"@id": "?s", format!("ex:{}", case.predicate): "?o"});
    let (arg, input, bind) = match case.arg {
        Some((sparql, jsonld)) => (sparql, "?x", Some(json!(["bind", "?x", jsonld]))),
        None => ("?o", "?o", None),
    };
    let select = json!([format!("(as ({} {input}) ?v)", case.func.to_lowercase())]);
    let with_bind = |mut where_: Vec<Value>| {
        where_.extend(bind.clone());
        json!(where_)
    };
    if scope != Scope::Default {
        assert!(at.is_none(), "named-graph scopes read the head");
        let out = if sparql {
            let body = format!("?s ex:{} ?o", case.predicate);
            let (from, body) = match scope {
                Scope::FromG1 => (format!("FROM <{G1}>"), body),
                _ => (String::new(), format!("GRAPH <{G2}> {{ {body} }}")),
            };
            let text = format!(
                "{PREFIX}SELECT ({}({arg}) AS ?v) {from} WHERE {{ {body} }}",
                case.func
            );
            fluree
                .graph(id)
                .load()
                .await
                .expect("load")
                .query()
                .sparql(&text)
                .format(FormatterConfig::jsonld())
                .execute_formatted()
                .await
                .map_err(|e| e.to_string())
        } else {
            let (from, where_) = match scope {
                Scope::FromG1 => (json!(format!("{id}#{G1}")), with_bind(vec![pattern])),
                _ => (json!(id), with_bind(vec![json!(["graph", G2, pattern])])),
            };
            let query = json!({
                "@context": {"ex": "http://example.org/ns/"},
                "from": from,
                "select": select,
                "where": where_,
            });
            let result = fluree
                .query_connection(&query)
                .await
                .unwrap_or_else(|e| panic!("{}: {e}", case.name));
            let ledger = fluree.ledger(id).await.expect("ledger");
            result
                .to_jsonld_async(ledger.as_graph_db_ref(0))
                .await
                .map_err(|e| e.to_string())
        }
        .unwrap_or_else(|e| panic!("{}: {e}", case.name));
        return normalize(&out);
    }
    let graph = match at {
        Some(t) => fluree.graph_at(id, TimeSpec::AtT(t)),
        None => fluree.graph(id),
    };
    let snapshot = graph.load().await.expect("load");
    let query = snapshot.query();
    let jsonld = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": select,
        "where": with_bind(vec![pattern])
    });
    let sparql_text = format!(
        "{PREFIX}SELECT ({}({arg}) AS ?v) WHERE {{ ?s ex:{} ?o }}",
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
    let cases: Vec<_> = cases.iter().map(|(c, l)| (Scope::Default, c, *l)).collect();
    check_in(fluree, id, at, condition, &cases, store, failures).await;
}

/// [`check`] with each case's graph scope.
async fn check_in(
    fluree: &Fluree,
    id: &str,
    at: Option<i64>,
    condition: &str,
    cases: &[(Scope, &Case, Lane)],
    store: &support::span_capture::SpanStore,
    failures: &mut Vec<String>,
) {
    for &(scope, case, lane) in cases {
        for sparql in [true, false] {
            let label = format!(
                "[{condition}/{}/{scope:?}] {} {}({}, ex:{})",
                if sparql { "sparql" } else { "jsonld" },
                case.name,
                case.func,
                case.arg.map_or("?o", |a| a.0),
                case.predicate
            );
            set_fast_paths_disabled(false);
            let before = store.find_events("fast-path outcome").len();
            let fast = run_in(fluree, id, at, scope, case, sparql).await;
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
            let generic = run_in(fluree, id, at, scope, case, sparql).await;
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
                arg: None,
                predicate: "n",
                expected: "[[100]]",
            },
            Lane::NotSummary,
        ),
        (
            Case {
                name: "with novelty",
                func: "AVG",
                arg: None,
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
                arg: None,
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
        arg: None,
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
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });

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

/// One subject whose values of the predicate span most of its leaves. A
/// correction covers every leaf the touched subjects' rows sit in, counted
/// once — for SUM and for the count lane that shares the partition — and a
/// change to the spanning subject, whose correction would read most leaves
/// twice, falls back to the scan. An ordinary multi-valued property, whose
/// subjects cross leaf boundaries, counts each inserted row once too.
#[tokio::test(flavor = "current_thread")]
async fn novelty_on_a_subject_spanning_leaves_is_corrected_once() {
    let _guard = FastPathGuard::acquire();
    let (store, tracing_guard) = support::span_capture::init_test_tracing();
    let mut failures = Vec::new();
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });

    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-span:main";
    fluree.create_ledger(id).await.expect("create");
    // Singles on either side of the hub, and the hub's 50 values.
    let mut triples: Vec<String> = (1..=20).map(|i| format!("ex:a{i} ex:p {i} .")).collect();
    triples.extend((101..=150).map(|v| format!("ex:hub ex:p {v} .")));
    triples.extend((21..=40).map(|i| format!("ex:z{i} ex:p {i} .")));
    insert(
        &fluree,
        id,
        &format!(
            "@prefix ex: <http://example.org/ns/> .\n{}",
            triples.join("\n")
        ),
    )
    .await;
    // Six-row leaves: 90 rows in 15 leaves, the hub's in about nine. (Some
    // layouts also lose a novelty row from the generic scan — an op sorting
    // between two leaves — which is the cursor's, not this lane's.)
    let tiny_leaves = fluree_db_api::IndexerConfig::small()
        .with_leaflet_rows(2)
        .with_leaf_rows(6);
    fluree
        .reindex(
            id,
            ReindexOptions::default().with_indexer_config(tiny_leaves),
        )
        .await
        .expect("reindex");

    // 820 + 6275, then + 500.
    update(&fluree, id, "INSERT DATA { ex:a5 ex:p 500 }").await;
    check(
        &fluree,
        id,
        None,
        "single changed",
        &[
            (case("single", "SUM", "[[7595]]"), Lane::Corrected),
            (case("single", "COUNT", "[[91]]"), Lane::NotSummary),
        ],
        &store,
        &mut failures,
    )
    .await;
    update(&fluree, id, "INSERT DATA { ex:hub ex:p 151 }").await;
    check(
        &fluree,
        id,
        None,
        "hub changed",
        &[
            (case("hub", "SUM", "[[7746]]"), Lane::NotSummary),
            (case("hub", "COUNT", "[[92]]"), Lane::NotSummary),
        ],
        &store,
        &mut failures,
    )
    .await;

    // An ordinary multi-valued property: 40 subjects with three values each
    // in eight-row leaves, so most subjects' rows cross a leaf boundary. One
    // insert per step; the count lane's correction must count each once.
    // (The subjects are ones whose new row does not sort between two leaves:
    // the generic cursor loses such a row, which is the cursor's, not this
    // lane's.)
    let id = "intsum-tags:main";
    fluree.create_ledger(id).await.expect("create");
    let tags: Vec<String> = (1..=40)
        .flat_map(|i| (0..3).map(move |k| format!("ex:s{i} ex:p {} .", i * 10 + k)))
        .collect();
    insert(
        &fluree,
        id,
        &format!(
            "@prefix ex: <http://example.org/ns/> .\n{}",
            tags.join("\n")
        ),
    )
    .await;
    let eight_row_leaves = fluree_db_api::IndexerConfig::small()
        .with_leaflet_rows(2)
        .with_leaf_rows(8);
    fluree
        .reindex(
            id,
            ReindexOptions::default().with_indexer_config(eight_row_leaves),
        )
        .await
        .expect("reindex");
    for (step, subject) in [3, 11, 17, 21, 33, 39].into_iter().enumerate() {
        update(
            &fluree,
            id,
            &format!("INSERT DATA {{ ex:s{subject} ex:p {} }}", 1000 + step),
        )
        .await;
        let expected: &'static str = Box::leak(format!("[[{}]]", 121 + step).into_boxed_str());
        check(
            &fluree,
            id,
            None,
            "multi-valued",
            &[(case("multi-valued", "COUNT", expected), Lane::NotSummary)],
            &store,
            &mut failures,
        )
        .await;
    }

    drop(tracing_guard);
    assert!(
        failures.is_empty(),
        "{} failure(s):\n\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The same predicate in the default graph and two dedicated named graphs,
/// each with its own total: a query scoped to one graph by `FROM` answers
/// from that graph's summary, and novelty in one graph corrects only its
/// answer. A `GRAPH` pattern does not reach the lane (the scalar-aggregate
/// fast path is not planned inside one); its answer must still be right.
#[tokio::test(flavor = "current_thread")]
async fn each_graph_answers_from_its_own_summary() {
    let _guard = FastPathGuard::acquire();
    let (store, tracing_guard) = support::span_capture::init_test_tracing();
    let mut failures = Vec::new();
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });

    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-graphs:main";
    fluree.create_ledger(id).await.expect("create");
    let handle = fluree.ledger_cached(id).await.expect("cache");
    let trig = format!(
        "@prefix ex: <http://example.org/ns/> .
ex:a ex:n 1 . ex:b ex:n 2 .
GRAPH <{G1}> {{ {} }}
GRAPH <{G2}> {{ ex:a ex:n 100 . ex:b ex:n 200 . }}
{}",
        (1..=20)
            .map(|i| format!("ex:s{i} ex:n {i} ."))
            .collect::<Vec<_>>()
            .join(" "),
        support::placement::dedicated_named_graphs_trig(id)
    );
    fluree
        .stage(&handle)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed");
    // Small leaves, so novelty in g1 touches a few of its leaves.
    let tiny_leaves = fluree_db_api::IndexerConfig::small()
        .with_leaflet_rows(2)
        .with_leaf_rows(4);
    fluree
        .reindex(
            id,
            ReindexOptions::default().with_indexer_config(tiny_leaves),
        )
        .await
        .expect("reindex");

    let n = |name, func, expected| Case {
        name,
        func,
        arg: None,
        predicate: "n",
        expected,
    };
    let (g0_sum, g1_sum, g1_avg, g2_sum) = (
        n("g0", "SUM", "[[3]]"),
        n("g1", "SUM", "[[210]]"),
        n("g1", "AVG", "[[\"10.5\"]]"),
        n("g2", "SUM", "[[300]]"),
    );
    check_in(
        &fluree,
        id,
        None,
        "indexed",
        &[
            (Scope::Default, &g0_sum, Lane::Summary),
            (Scope::FromG1, &g1_sum, Lane::Summary),
            (Scope::FromG1, &g1_avg, Lane::Summary),
            (Scope::GraphG2, &g2_sum, Lane::NotSummary),
        ],
        &store,
        &mut failures,
    )
    .await;

    update(
        &fluree,
        id,
        &format!("INSERT DATA {{ GRAPH <{G1}> {{ ex:s3 ex:n 1000 }} }}"),
    )
    .await;
    let g1_changed = n("g1 changed", "SUM", "[[1210]]");
    check_in(
        &fluree,
        id,
        None,
        "novelty in g1",
        &[
            (Scope::FromG1, &g1_changed, Lane::Corrected),
            (Scope::GraphG2, &g2_sum, Lane::NotSummary),
            (Scope::Default, &g0_sum, Lane::Corrected),
        ],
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

/// One Cypher query's rows, and how often each summary lane answered in it.
async fn cypher(
    fluree: &Fluree,
    id: &str,
    text: &str,
    store: &support::span_capture::SpanStore,
) -> (Value, usize, usize) {
    let before = store.find_events("fast-path outcome").len();
    let db = fluree.db(id).await.expect("view");
    let rows = fluree
        .query_cypher(&db, text)
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"))
        .to_cypher_json_async(db.as_graph_db_ref())
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"))["results"][0]["data"][0]["row"]
        .clone();
    let proceeded = |site: &str| {
        store.find_events("fast-path outcome")[before..]
            .iter()
            .filter(|e| {
                e.fields.get("site").map(String::as_str) == Some(site)
                    && e.fields.get("outcome").map(String::as_str) == Some("proceed")
            })
            .count()
    };
    (rows, proceeded(SITE), proceeded(NOVELTY_SITE))
}

/// Cypher's `avg` and `sum` of a property, over every node and over a label,
/// answer from the property's integer summary where the index alone answers.
/// `min` and `max` beside them keep their own reads, novelty still gives the
/// right rows, and the generic pipeline agrees throughout.
#[tokio::test(flavor = "current_thread")]
async fn cypher_avg_and_sum_answer_from_the_summary() {
    let _guard = FastPathGuard::acquire();
    // Read once per process; no other test here runs Cypher.
    std::env::set_var("FLUREE_CYPHER_ALLOW_FULL_SCAN", "1");
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });
    let (store, _tracing) = support::span_capture::init_test_tracing();
    let dir = tempfile::tempdir().expect("tmpdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-cypher:main";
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
        {"@id": "a", "@type": "Person", "age": 10},
        {"@id": "b", "@type": "Person", "age": 20},
        {"@id": "c", "@type": "Person", "age": 30},
        {"@id": "d", "@type": "Person"},
        {"@id": "e", "@type": "Robot", "serial": 7}
    ]))
    .await;
    fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");

    let all = "MATCH (n) RETURN min(n.age), max(n.age), avg(n.age), sum(n.age)";
    let labelled = "MATCH (n:Person) RETURN avg(n.age), sum(n.age)";
    for (condition, text, expected, lanes) in [
        ("indexed", all, json!([10, 30, "20", 60]), (2, 0)),
        ("indexed", labelled, json!(["20", 60]), (2, 0)),
    ] {
        let (rows, indexed, corrected) = cypher(&fluree, id, text, &store).await;
        assert_eq!(rows, expected, "[{condition}] {text}");
        assert_eq!((indexed, corrected), lanes, "[{condition}] {text}: lanes");
        set_fast_paths_disabled(true);
        let (generic, ..) = cypher(&fluree, id, text, &store).await;
        set_fast_paths_disabled(false);
        assert_eq!(generic, expected, "[{condition}] {text}: generic");
    }

    // One leaf holds the whole property, so the correction for novelty would
    // read all of it twice and leaves the answer to the scan.
    insert_nodes(json!([{"@id": "f", "@type": "Person", "age": 40}])).await;
    let (rows, ..) = cypher(&fluree, id, all, &store).await;
    assert_eq!(rows, json!([10, 40, "25", 100]), "[novelty] {all}");
    set_fast_paths_disabled(true);
    let (generic, ..) = cypher(&fluree, id, all, &store).await;
    set_fast_paths_disabled(false);
    assert_eq!(generic, json!([10, 40, "25", 100]), "[novelty] generic");
}
