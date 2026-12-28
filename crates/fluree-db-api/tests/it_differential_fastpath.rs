//! Differential fast-path correctness harness (audit roadmap Phase 0.7,
//! `docs/audit/2026-06-architecture-audit.md`).
//!
//! The planner has 30+ `detect_*` fast paths whose results must be
//! indistinguishable from the generic operator pipeline, and the engine has
//! three physical representations of the same logical data (binary index,
//! index + novelty overlay, pure novelty) whose query results must be
//! indistinguishable from each other. Both contracts are exactly where the
//! historical correctness bugs lived. This harness pins them:
//!
//! **Axis 1 — fast vs generic.** Every catalog query runs twice per
//! condition: once normally and once with the planner kill switch
//! (`fluree_db_api::set_fast_paths_disabled`) forcing the generic pipeline.
//! Results must match exactly (ordered queries) or as sets (unordered).
//!
//! **Axis 2 — representation equivalence.** The same logical dataset is
//! materialized three ways — `base` (everything reindexed; epoch 0),
//! `overlay` (base indexed, churn + new entities trailing in novelty),
//! `novelty` (never indexed) — and the *generic* results must agree across
//! all three conditions.
//!
//! The dataset deliberately includes overlay churn that exercises the
//! brittle lanes: upserts that retract-and-replace indexed values (price /
//! label changes whose new values dominate `ORDER BY DESC` top-k), plus
//! novelty-only subjects and strings (tail products + reviews).
//!
//! **A mismatch here is a finding, not a flaky test.** Investigate which
//! side is wrong against first principles before touching the harness —
//! the audit's bug-class history says the fast/overlay side is usually the
//! suspect, but the generic path is not presumed correct either.
//!
//! ## Known divergences (found by this harness's first run, 2026-06-11)
//!
//! Cases marked `known_divergence` REPORT their mismatch to stderr instead
//! of failing, so the harness stays green while pinning the contract for
//! everything else. Each entry is a real, reproducible fast-vs-generic
//! divergence awaiting a fix; when the fix lands, remove the marker so the
//! harness starts enforcing the case. The cross-condition axis is enforced
//! for ALL cases — generic results agreed across base/overlay/novelty on
//! every case at harness introduction.
//!
//! - **FD-1 `avg_numeric`** — FIXED (PR-1 L1), now enforced. The AVG fast
//!   path emitted an `xsd:double`-style JSON number (`7072.886363636364`)
//!   while the generic pipeline emits an arbitrary-precision `xsd:decimal`
//!   string. `fast_predicate_scalar_agg::AggState::Avg` now mirrors
//!   `aggregate::finalize_avg` per number kind (exact `xsd:decimal` for
//!   integers, plain `xsd:double` for doubles) so the two paths are
//!   byte-identical.
//! - **FD-2 `max_label` / `min_label`** — FIXED on main independently (not by
//!   this PR), now enforced. The MIN/MAX-string fast path had returned the
//!   last-inserted label (assuming string-ID order is lexicographic order, an
//!   invariant cleared by incremental writes); main's `fast_min_max_string`
//!   work added the lex-order gate before this harness landed. Removing the
//!   marker upgrades it from reported-only to enforced, guarding that fix.
//! - **FD-3 `group_by_predicate_count`** — FIXED (PR-1 L2), now enforced.
//!   The stats-answered path returned `StatsView` estimates as answers,
//!   which (a) counted duplicate re-asserts that set-semantics novelty
//!   apply dedups (base: `bsbm:name` 42 vs 22), (b) applied novelty deltas
//!   inconsistently per predicate (overlay: `rdf:type` stale at the
//!   index-time count), and (c) omitted the `rdf:type` row entirely in
//!   pure novelty. `stats_query::stats_count_by_predicate_operator` now
//!   counts exactly from POST leaf-directory metadata, gated by
//!   `fast_path_store` (exact at the persisted index/HEAD) with the generic
//!   pipeline as the fallback for overlay/novelty/time-travel/policy.

#![cfg(feature = "native")]

use fluree_bench_support::gen::bsbm::{bsbm_data_to_turtle, generate_dataset, BsbmData};
use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::{
    set_fast_paths_disabled, CommitOpts, Fluree, FlureeBuilder, FormatterConfig, IndexConfig,
    TxnOpts,
};
use serde_json::Value;

const N_PRODUCTS: usize = 200;
const N_TAIL: usize = 20;
const N_CHURNED: usize = 5;
/// Subjects carrying the tail-only predicates (see
/// [`tail_novel_predicate_turtle`]).
const N_TAIL_ONLY: usize = 16;
/// Number of `±1e16 / 1.0 / 3.5` groups in the xsd:double AVG dataset (4 rows
/// each). Chosen to stress f64 non-associativity across the two fold orders.
const N_DOUBLE_GROUPS: usize = 4;

// -----------------------------------------------------------------------------
// Dataset: base + churn (upsert retract/replace) + tail (novelty-only subjects)
// -----------------------------------------------------------------------------

fn base_turtle() -> String {
    bsbm_data_to_turtle(&generate_dataset(N_PRODUCTS))
}

/// Homogeneous `xsd:double` predicate (`ex:dscore`) whose values stress f64
/// non-associativity. The AVG fast path folds in POST (value-ascending) order;
/// the generic pipeline folds in its scan's order. Subject-insertion order puts
/// each `1e16 / -1e16` cancelling pair adjacent to the small `1.0 / 3.5` values,
/// so a scan-order fold keeps the smalls (≈4.5) while a value-order fold loses
/// them between the two extremes (≈0). If the two lanes fold in different
/// orders the AVG diverges — the case exists to pin whichever way it resolves.
fn double_agg_turtle() -> String {
    let mut buf = String::from(
        "@prefix ex: <http://example.org/ns/> .\n\
         @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\n",
    );
    let pattern = ["1.0e16", "-1.0e16", "1.0", "3.5"];
    let mut idx = 0usize;
    for _ in 0..N_DOUBLE_GROUPS {
        for v in pattern {
            buf.push_str(&format!(
                "ex:dnode-{idx:06} ex:dscore \"{v}\"^^xsd:double .\n"
            ));
            idx += 1;
        }
    }
    buf
}

/// Upsert that retracts and replaces price + label on the first
/// `N_CHURNED` products. New prices are unique and far above the
/// generator's 1000–50999 range, so `ORDER BY DESC(?price)` top-k MUST
/// surface these churned values — in the overlay condition that means the
/// winner rows come from novelty retract/assert pairs over indexed rows.
fn churn_turtle() -> String {
    let mut buf = String::from(
        "@prefix ex: <http://example.org/ns/> .\n\
         @prefix bsbm: <http://example.org/bsbm/> .\n\
         @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\n",
    );
    for i in 0..N_CHURNED {
        buf.push_str(&format!(
            "ex:product-{i:06} bsbm:price \"{}\"^^xsd:integer ;\n    bsbm:label \"Churned Product {i:06}\" .\n\n",
            90_001 + i * 7,
        ));
    }
    buf
}

/// New products `[N_PRODUCTS, N_PRODUCTS + N_TAIL)` with their reviews —
/// novelty-only subjects and strings in the overlay condition. Vendors and
/// persons from the larger generation are included wholesale; re-asserting
/// already-present facts is itself a realistic overlay shape (set-semantics
/// dedup) and keeps the slice robust to generator-internal count rules.
fn tail_entities_turtle() -> String {
    let full = generate_dataset(N_PRODUCTS + N_TAIL);
    bsbm_data_to_turtle(&BsbmData {
        vendors: full.vendors.clone(),
        persons: full.persons.clone(),
        products: full.products[N_PRODUCTS..].to_vec(),
        reviews: Vec::new(),
    })
}

fn tail_reviews_turtle() -> String {
    let full = generate_dataset(N_PRODUCTS + N_TAIL);
    bsbm_data_to_turtle(&BsbmData {
        vendors: Vec::new(),
        persons: Vec::new(),
        products: Vec::new(),
        reviews: full.reviews[N_PRODUCTS * 3..].to_vec(),
    })
}

/// Tail commit introducing predicates that appear in NO base commit.
///
/// Every other overlay shape here adds new subjects or churns values using
/// predicates the base index already knows. This one adds a predicate the
/// base index has never seen, so under `Overlay` it has no entry in the
/// persisted predicate dictionary at all.
///
/// That was the harness's blind spot and the hole fluree/db#1863 lived in: a
/// fast path that resolves a predicate against the base dictionary and reads
/// the miss as "no rows" returns a silent wrong answer that no other condition
/// exposes — under `Base` the predicate is indexed, and under `Novelty` there
/// is no base dictionary to miss in. It is also the common case in production,
/// since every newly-introduced property looks exactly like this until the
/// next index.
///
/// The subjects already exist in the base, so this is "add a property to
/// existing rows, then aggregate over it" — the user-facing shape of #1863.
fn tail_novel_predicate_turtle() -> String {
    let mut buf = String::from(
        "@prefix ex: <http://example.org/ns/> .\n\
         @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\n",
    );
    for i in 0..N_TAIL_ONLY {
        buf.push_str(&format!(
            "ex:product-{i:06} ex:tailScore \"{}\"^^xsd:integer ; ex:tailTag \"tag-{i:06}\" .\n",
            100 + i * 3,
        ));
    }
    buf
}

// -----------------------------------------------------------------------------
// Conditions
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Condition {
    /// All commits applied, then reindexed: everything behind the binary
    /// index at epoch 0 (including the churn's retraction history).
    Base,
    /// Base data reindexed; churn + tail commits trail in novelty.
    Overlay,
    /// Indexing disabled; the whole dataset lives in novelty.
    Novelty,
}

impl Condition {
    fn name(self) -> &'static str {
        match self {
            Condition::Base => "base",
            Condition::Overlay => "overlay",
            Condition::Novelty => "novelty",
        }
    }
}

/// Build a file-backed ledger in the given condition. All three conditions
/// hold the same logical data (base + churn + tail), differing only in how
/// much of it sits behind the binary index.
async fn setup(cond: Condition) -> (tempfile::TempDir, Fluree, String) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let path = dir.path().to_string_lossy().to_string();
    let mut builder = FlureeBuilder::file(path);
    if cond == Condition::Novelty {
        builder = builder.without_indexing();
    }
    let fluree = builder.build().expect("build Fluree");

    let alias = format!("diff:{}", cond.name());
    let mut ledger = fluree.create_ledger(&alias).await.expect("create_ledger");

    // Thresholds high enough that no commit triggers foreground/background
    // indexing on its own — the only index points are the explicit
    // `reindex` calls below, which is what defines each condition.
    let index_config = IndexConfig {
        reindex_min_bytes: 5_000_000_000,
        reindex_max_bytes: 5_000_000_000,
    };

    let r = fluree
        .insert_turtle_with_opts(
            ledger,
            &base_turtle(),
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
            None,
        )
        .await
        .expect("insert base");
    ledger = r.ledger;

    // xsd:double AVG dataset — part of the base so it is indexed (and thus
    // fast-path-eligible) in the Base condition, exercising the double lane.
    let r = fluree
        .insert_turtle_with_opts(
            ledger,
            &double_agg_turtle(),
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
            None,
        )
        .await
        .expect("insert double-agg");
    ledger = r.ledger;

    if cond == Condition::Overlay {
        // Index the base only; everything after this trails in novelty.
        fluree
            .reindex(&alias, ReindexOptions::default())
            .await
            .expect("reindex base");
    }

    let r = fluree
        .upsert_turtle_with_opts(
            ledger,
            &churn_turtle(),
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
        )
        .await
        .expect("upsert churn");
    ledger = r.ledger;
    for (label, turtle) in [
        ("insert tail entities", tail_entities_turtle()),
        ("insert tail reviews", tail_reviews_turtle()),
        ("insert tail-only predicates", tail_novel_predicate_turtle()),
    ] {
        let r = fluree
            .insert_turtle_with_opts(
                ledger,
                &turtle,
                TxnOpts::default(),
                CommitOpts::default(),
                &index_config,
                None,
            )
            .await
            .expect(label);
        ledger = r.ledger;
    }
    let _ = ledger;

    if cond == Condition::Base {
        // Index everything: epoch 0 with the churn in index history.
        fluree
            .reindex(&alias, ReindexOptions::default())
            .await
            .expect("reindex all");
    }

    (dir, fluree, alias)
}

// -----------------------------------------------------------------------------
// Query catalog
// -----------------------------------------------------------------------------

struct Case {
    name: &'static str,
    /// Compare rows exactly (ORDER BY with unique sort keys) vs as a
    /// sorted multiset.
    ordered: bool,
    /// `Some(finding_id)` — a documented, reproducible fast-vs-generic
    /// divergence (see module docs). Mismatches are reported to stderr
    /// instead of failing until the fix lands and the marker is removed.
    known_divergence: Option<&'static str>,
    sparql: &'static str,
}

const PREFIX: &str = "PREFIX bsbm: <http://example.org/bsbm/>\n";

/// Shapes chosen to trigger specific `detect_*` fast paths (see
/// `crates/fluree-db-query/src/execute/operator_tree.rs`); each comment names the
/// intended target. Detection is shape-based, so a case that stops matching
/// after planner changes silently degrades to generic-vs-generic — keep
/// shapes in sync with the detectors when they evolve.
fn catalog() -> Vec<Case> {
    vec![
        // detect_predicate_object_count (bound-object count via POST FIRSTs)
        Case {
            name: "count_class",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(?s) AS ?c) WHERE { ?s a bsbm:Product }",
        },
        // detect_predicate_count_rows
        Case {
            name: "count_predicate_rows",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(?s) AS ?c) WHERE { ?s bsbm:price ?o }",
        },
        // Same detectors, but over a predicate with NO base-index entry in the
        // `Overlay` condition (see `tail_novel_predicate_turtle`). Any fast
        // path that range-bounds a cursor on a base `p_id` must defer here
        // rather than answer from the base alone. `count_tail_only_rows`
        // returned 0 instead of 16 before fluree/db#1863 was fixed.
        Case {
            name: "count_tail_only_rows",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(?s) AS ?c) WHERE { ?s <http://example.org/ns/tailScore> ?o }",
        },
        Case {
            name: "count_all_tail_only_rows",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(*) AS ?c) WHERE { ?s <http://example.org/ns/tailScore> ?o }",
        },
        Case {
            name: "sum_tail_only",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (SUM(?o) AS ?t) WHERE { ?s <http://example.org/ns/tailScore> ?o }",
        },
        Case {
            name: "minmax_tail_only_string",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (MIN(?o) AS ?lo) (MAX(?o) AS ?hi) WHERE { ?s <http://example.org/ns/tailTag> ?o }",
        },
        Case {
            name: "group_by_tail_only",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT ?o (COUNT(?s) AS ?c) WHERE { ?s <http://example.org/ns/tailScore> ?o } GROUP BY ?o",
        },
        Case {
            name: "select_tail_only_rows",
            ordered: true,
            known_divergence: None,
            sparql: "SELECT ?s ?o WHERE { ?s <http://example.org/ns/tailScore> ?o } ORDER BY ?o",
        },
        // detect_count_triples
        Case {
            name: "count_all_triples",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }",
        },
        // detect_count_distinct_position
        Case {
            name: "count_distinct_subjects",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(DISTINCT ?s) AS ?c) WHERE { ?s ?p ?o }",
        },
        // detect_predicate_count_distinct_object
        Case {
            name: "count_distinct_objects",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(DISTINCT ?o) AS ?c) WHERE { ?s bsbm:productType ?o }",
        },
        // detect_predicate_count_rows_numeric_compare — the FILTER bound
        // (25000) sits inside the base price range and below the churned
        // 90k+ prices, so overlay retract/assert churn shifts the count.
        Case {
            name: "count_numeric_filter",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(?s) AS ?c) WHERE { ?s bsbm:price ?o . FILTER(?o > 25000) }",
        },
        // detect_fused_scan_sum / scalar agg — SUM shifts when churn
        // replaces five prices.
        Case {
            name: "sum_numeric",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (SUM(?o) AS ?total) WHERE { ?s bsbm:price ?o }",
        },
        // detect_predicate_avg_numeric — FD-1 fixed (PR-1 L1): the fast path
        // now finalizes integer inputs as exact xsd:decimal, matching the
        // generic pipeline. Enforced.
        Case {
            name: "avg_numeric",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (AVG(?o) AS ?avg) WHERE { ?s bsbm:price ?o }",
        },
        // detect_predicate_avg_numeric over xsd:double — pins the double lane's
        // fold-order behaviour (review item 2). ex:dscore holds mixed-magnitude
        // doubles engineered to diverge IF the fast (POST/value-order) and
        // generic (scan-order) folds differ; if they agree, this pins that too.
        Case {
            name: "avg_double",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (AVG(?o) AS ?avg) WHERE { ?s <http://example.org/ns/dscore> ?o }",
        },
        // detect_predicate_minmax_string — churned labels sort after
        // "Product ..." ("Churned ..." sorts before), and MAX over labels
        // includes tail products' novelty-only strings. FD-2 was fixed on main
        // independently (fast_min_max_string gained the lex-order gate); enforced.
        Case {
            name: "max_label",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (MAX(?o) AS ?m) WHERE { ?s bsbm:label ?o }",
        },
        Case {
            name: "min_label",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (MIN(?o) AS ?m) WHERE { ?s bsbm:label ?o }",
        },
        // detect_post_order_desc_limit — reverse-POST tail walk. The seven
        // winners include all five churned prices (90k+), which in the
        // overlay condition exist only as novelty retract/assert pairs over
        // indexed rows. Prices are unique by construction → fully ordered.
        Case {
            name: "order_desc_limit",
            ordered: true,
            known_divergence: None,
            sparql: "SELECT ?s ?o WHERE { ?s bsbm:price ?o } ORDER BY DESC(?o) LIMIT 7",
        },
        // detect_predicate_group_by_object_count_topk — LIMIT exceeds the
        // five product types so the full group set returns and ties in the
        // count order don't make the row *set* ambiguous (compared unordered).
        Case {
            name: "group_by_object_count",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT ?o (COUNT(?s) AS ?c) WHERE { ?s bsbm:productType ?o } GROUP BY ?o ORDER BY DESC(?c) LIMIT 10",
        },
        // detect_group_by_object_star_topk (GroupByObjectStarTopKOperator) —
        // GROUP BY ?o top-k with a same-subject filter star (#1652 case 1:
        // COUNT must carry the filter predicates' bag multiplicity, not just
        // subject existence). Churn renames five labels, so in the overlay
        // condition the subject->multiplicity map must be overlay-correct.
        // LIMIT exceeds the five product types; count ties make only the row
        // SET stable (compared unordered).
        Case {
            name: "group_by_object_star_topk",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT ?o (COUNT(?s) AS ?c) WHERE { ?s bsbm:productType ?o . ?s bsbm:label ?l } GROUP BY ?o ORDER BY DESC(?c) LIMIT 10",
        },
        // detect_stats_count_by_predicate — FD-3 fixed (PR-1 L2): now counted
        // exactly from POST leaf directories (base), or declined to the generic
        // pipeline (overlay/novelty), never from StatsView estimates. Enforced.
        Case {
            name: "group_by_predicate_count",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT ?p (COUNT(?s) AS ?c) WHERE { ?s ?p ?o } GROUP BY ?p",
        },
        // Property-join star fusion + ORDER BY (generic-path internal fast
        // lanes; also a Q5-shape sanity anchor). Unique prices → ordered.
        Case {
            name: "star_join_ordered",
            ordered: true,
            known_divergence: None,
            sparql: "SELECT ?product ?label ?vendorLabel ?price WHERE {\n\
                     ?product a bsbm:Product ; bsbm:label ?label ; bsbm:vendor ?vendor ; bsbm:price ?price .\n\
                     ?vendor bsbm:label ?vendorLabel .\n\
                     FILTER(?price >= 5000 && ?price <= 25000)\n\
                     } ORDER BY ?price LIMIT 10",
        },
        // detect_label_regex_type / string-prefix lanes. Churn renames
        // products 0–4 ("Churned ..."), so the overlay's retractions must
        // suppress their old "Product 0000xx" labels for the count to agree.
        Case {
            name: "strstarts_label",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT ?s WHERE { ?s a bsbm:Product ; bsbm:label ?l . FILTER(STRSTARTS(?l, \"Product 0000\")) }",
        },
        // detect_string_prefix_count_all
        Case {
            name: "count_strstarts",
            ordered: false,
            known_divergence: None,
            sparql: "SELECT (COUNT(?s) AS ?c) WHERE { ?s bsbm:label ?l . FILTER(STRSTARTS(?l, \"Churned\")) }",
        },
    ]
}

// -----------------------------------------------------------------------------
// Execution + comparison
// -----------------------------------------------------------------------------

fn normalize(rows: &Value, ordered: bool) -> Vec<String> {
    let arr = rows
        .as_array()
        .unwrap_or_else(|| panic!("expected JSON array of rows, got: {rows}"));
    let mut out: Vec<String> = arr
        .iter()
        .map(|r| serde_json::to_string(r).expect("serialize row"))
        .collect();
    if !ordered {
        out.sort();
    }
    out
}

async fn run_query(fluree: &Fluree, alias: &str, sparql: &str) -> Value {
    let full = format!("{PREFIX}{sparql}");
    let snapshot = fluree
        .graph(alias)
        .load()
        .await
        .unwrap_or_else(|e| panic!("load {alias}: {e}"));
    snapshot
        .query()
        .sparql(&full)
        .format(FormatterConfig::jsonld())
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query [{alias}] {sparql}: {e}"))
}

/// RAII guard: the kill switch is process-global; restore on every exit
/// path (including panics) so a failure here can't poison other tests.
///
/// Global-state hazard: under plain `cargo test` threads share the process
/// (unlike nextest's process-per-test), so any concurrent test in THIS binary
/// runs generically during the switched window. Results stay correct; a test
/// here that asserts fast-path *routing* holds the read side of
/// `support::FAST_PATH_SWITCH`, and the switched window holds the write side.
struct FastPathGuard;
impl Drop for FastPathGuard {
    fn drop(&mut self) {
        set_fast_paths_disabled(false);
    }
}

#[tokio::test]
async fn differential_fastpath_and_condition_matrix() {
    // The whole harness rests on toggling the process-global kill switch, but
    // `fast_paths_disabled()` OR's it with FLUREE_DISABLE_QUERY_FAST_PATHS (read
    // once per process). If that env var is set, the fast-paths-ON phase below
    // silently runs GENERICALLY, degrading every case to a vacuous
    // generic-vs-generic pass. Fail loudly rather than pass for nothing.
    assert!(
        std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_none(),
        "FLUREE_DISABLE_QUERY_FAST_PATHS is set — the differential harness cannot \
         enable fast paths and would pass vacuously (generic-vs-generic). Unset it."
    );
    let _guard = FastPathGuard;
    let conditions = [Condition::Base, Condition::Overlay, Condition::Novelty];
    let cases = catalog();
    let mut failures: Vec<String> = Vec::new();

    // generic results per (case, condition) for the cross-condition axis.
    let mut generic_results: Vec<Vec<Vec<String>>> = vec![Vec::new(); cases.len()];

    for cond in conditions {
        let (_dir, fluree, alias) = setup(cond).await;

        for (ci, case) in cases.iter().enumerate() {
            set_fast_paths_disabled(false);
            let fast = run_query(&fluree, &alias, case.sparql).await;
            let generic = {
                let _switch = crate::support::FAST_PATH_SWITCH.write().await;
                set_fast_paths_disabled(true);
                let generic = run_query(&fluree, &alias, case.sparql).await;
                set_fast_paths_disabled(false);
                generic
            };

            let fast_n = normalize(&fast, case.ordered);
            let generic_n = normalize(&generic, case.ordered);
            if fast_n != generic_n {
                let detail = format!(
                    "[fast≠generic] case={} condition={}\n  fast:    {:?}\n  generic: {:?}",
                    case.name,
                    cond.name(),
                    fast_n,
                    generic_n,
                );
                match case.known_divergence {
                    Some(finding) => {
                        eprintln!("KNOWN DIVERGENCE {finding} (not enforced): {detail}\n");
                    }
                    None => failures.push(detail),
                }
            }
            generic_results[ci].push(generic_n);
        }
    }

    // Axis 2: the generic pipeline must see identical logical data in all
    // three physical representations.
    for (ci, case) in cases.iter().enumerate() {
        let per_cond = &generic_results[ci];
        for (i, cond) in conditions.iter().enumerate().skip(1) {
            if per_cond[i] != per_cond[0] {
                failures.push(format!(
                    "[condition≠condition] case={} {}≠{}\n  {}: {:?}\n  {}: {:?}",
                    case.name,
                    cond.name(),
                    conditions[0].name(),
                    conditions[0].name(),
                    per_cond[0],
                    cond.name(),
                    per_cond[i],
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "differential harness found {} mismatch(es):\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}
