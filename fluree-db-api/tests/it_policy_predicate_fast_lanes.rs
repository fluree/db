//! Per-predicate policy gating of the raw-row lanes.
//!
//! The binary scan's cursor lane and the batched leaflet probe lanes emit
//! index rows without per-leaf policy filtering. Under a non-root policy they
//! used to decline unconditionally. Now a lane that reads exactly one
//! statically known predicate stays on when the view set provably cannot
//! touch that predicate (`covers_predicate` is false and the default allows),
//! short-circuits to empty when it cannot touch it and the default denies
//! (unless it is a schema predicate such as `rdf:type`, whose schema facts
//! stay visible), and falls back to the filtered path otherwise.
//!
//! Every case pins routing with the `fast-path outcome` stamps, not just the
//! answer: the filtered fallback computes the same rows, so a lane that
//! silently stopped firing is invisible to a value assertion.

#![cfg(feature = "native")]

use crate::support::genesis_ledger;
use crate::support::span_capture::{init_test_tracing, SpanStore};
use fluree_db_api::Fluree;
use fluree_db_api::{
    CommitOpts, FlureeBuilder, GovernanceOptions, GraphDb, IndexConfig, QueryInput, ReindexOptions,
    TxnOpts,
};
use serde_json::{json, Value as JsonValue};

const LEDGER: &str = "policy/predicate-lanes:main";
const EX: &str = "http://example.org/ns/";
const RDFS: &str = "http://www.w3.org/2000/01/rdf-schema#";
const SCAN_SITE: &str = "policy_predicate_scan";
const PROBE_SITE: &str = "policy_predicate_probe";

/// Three people over a persisted index: two plain users and one admin, and
/// one schema fact (`ex:User a rdfs:Class`).
async fn indexed_people() -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, LEDGER).await;
    // Hold off background indexing so the reindex below is the only build.
    let no_background = IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };
    fluree
        .insert_with_opts(
            ledger,
            &json!({
                "@context": {"ex": EX, "rdfs": RDFS},
                "@graph": [
                    {"@id": "ex:User", "@type": "rdfs:Class"},
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice", "ex:age": 30, "ex:ssn": "111"},
                    {"@id": "ex:bob", "@type": "ex:User", "ex:name": "Bob", "ex:age": 25, "ex:ssn": "222"},
                    {"@id": "ex:carol", "@type": "ex:Admin", "ex:name": "Carol", "ex:age": 41, "ex:ssn": "333"}
                ]
            }),
            TxnOpts::default(),
            CommitOpts::default(),
            &no_background,
        )
        .await
        .expect("insert people");
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// Alice (age 30, team t0) among `CROWD` people whose ages cycle through
/// 0..100 and teams through `TEAMS`, over a persisted index: enough driving
/// rows for the range semi-join fold, whose planner wants a few hundred.
const CROWD_LEDGER: &str = "policy/predicate-lanes-crowd:main";
const CROWD: usize = 1200;
const TEAMS: usize = 2;

async fn indexed_crowd() -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, CROWD_LEDGER).await;
    let no_background = IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let mut graph = vec![
        json!({"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice", "ex:age": 30, "ex:ssn": "111", "ex:team": "t0"}),
    ];
    graph.extend((0..CROWD).map(|i| {
        json!({
            "@id": format!("ex:p{i}"),
            "@type": "ex:User",
            "ex:name": format!("Person {i}"),
            "ex:age": i % 100,
            "ex:ssn": format!("{i}"),
            "ex:team": format!("t{}", i % TEAMS)
        })
    }));
    fluree
        .insert_with_opts(
            ledger,
            &json!({"@context": {"ex": EX}, "@graph": graph}),
            TxnOpts::default(),
            CommitOpts::default(),
            &no_background,
        )
        .await
        .expect("insert crowd");
    fluree
        .reindex(CROWD_LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

async fn policed_view(fluree: &Fluree, policy: JsonValue, default_allow: bool) -> GraphDb {
    policed_view_on(fluree, LEDGER, policy, default_allow).await
}

async fn policed_view_on(
    fluree: &Fluree,
    ledger: &str,
    policy: JsonValue,
    default_allow: bool,
) -> GraphDb {
    let view = fluree
        .db_with_policy(
            ledger,
            &GovernanceOptions {
                policy: Some(policy),
                default_allow: Some(default_allow),
                ..Default::default()
            },
        )
        .await
        .expect("db_with_policy");
    assert!(
        !view.is_root(),
        "inline rules must build an enforcing context"
    );
    assert!(
        view.snapshot.stats.is_some(),
        "indexed view carries statistics"
    );
    view
}

fn deny_ssn() -> JsonValue {
    json!([{
        "@id": format!("{EX}denySsn"),
        "f:action": "f:view",
        "f:required": true,
        "f:onProperty": [{"@id": format!("{EX}ssn")}],
        "f:allow": false
    }])
}

/// Routing outcomes stamped on `site` since `before`.
fn outcomes(store: &SpanStore, before: usize, site: &str) -> Vec<String> {
    store.find_events("fast-path outcome")[before..]
        .iter()
        .filter(|e| e.fields.get("site").map(String::as_str) == Some(site))
        .filter_map(|e| e.fields.get("outcome").cloned())
        .collect()
}

enum Lane {
    /// The lane must have proceeded at least once and never declined.
    MustFire,
    /// The lane must have declined at least once and never proceeded.
    MustNotFire,
}

async fn run(
    fluree: &Fluree,
    view: &GraphDb,
    store: &SpanStore,
    query: impl Into<QueryInput<'_>>,
    site: &str,
    lane: Lane,
    label: &str,
) -> JsonValue {
    let before = store.find_events("fast-path outcome").len();
    let result = fluree
        .query(view, query)
        .await
        .unwrap_or_else(|e| panic!("{label}: {e}"));
    let rows = result.to_jsonld(&view.snapshot).expect("jsonld");
    let seen = outcomes(store, before, site);
    let proceeded = seen.iter().any(|o| o == "proceed");
    let declined = seen.iter().any(|o| o == "fallback:gate_declined");
    match lane {
        Lane::MustFire => assert!(
            proceeded && !declined,
            "{label}: lane `{site}` must fire and never decline; stamps: {seen:?}"
        ),
        Lane::MustNotFire => assert!(
            declined && !proceeded,
            "{label}: lane `{site}` must decline and never fire; stamps: {seen:?}"
        ),
    }
    rows
}

fn row_count(rows: &JsonValue) -> usize {
    rows.as_array().map(Vec::len).unwrap_or(0)
}

/// `query` under `view`, asserting no policy lane declined and one proceeded,
/// on either site: for joins, whose type pattern may be scanned or probed.
async fn run_unfiltered(
    fluree: &Fluree,
    view: &GraphDb,
    store: &SpanStore,
    query: impl Into<QueryInput<'_>>,
    label: &str,
) -> JsonValue {
    let before = store.find_events("fast-path outcome").len();
    let result = fluree
        .query(view, query)
        .await
        .unwrap_or_else(|e| panic!("{label}: {e}"));
    let rows = result.to_jsonld(&view.snapshot).expect("jsonld");
    let seen: Vec<String> = [SCAN_SITE, PROBE_SITE]
        .iter()
        .flat_map(|site| outcomes(store, before, site))
        .collect();
    assert!(
        seen.iter().any(|o| o == "proceed") && !seen.iter().any(|o| o == "fallback:gate_declined"),
        "{label}: every policy lane must fire; stamps: {seen:?}"
    );
    rows
}

fn type_scan(class: &str) -> JsonValue {
    json!({"@context": {"ex": EX, "rdfs": RDFS}, "select": "?s", "where": {"@id": "?s", "@type": class}})
}

/// A property rule on `ex:ssn` under an allow default: scans and probes of
/// other predicates keep their raw-row lanes; `ex:ssn` and a wildcard
/// predicate fall back and are filtered.
#[tokio::test(flavor = "current_thread")]
async fn property_rule_keeps_lanes_for_untouched_predicates() {
    let fluree = indexed_people().await;
    let view = policed_view(&fluree, deny_ssn(), true).await;
    let (store, guard) = init_test_tracing();

    let names = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "select": "?n", "where": {"@id": "?s", "ex:name": "?n"}}),
        SCAN_SITE,
        Lane::MustFire,
        "scan ex:name",
    )
    .await;
    assert_eq!(row_count(&names), 3, "{names}");

    let ssn = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "select": "?v", "where": {"@id": "?s", "ex:ssn": "?v"}}),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan ex:ssn",
    )
    .await;
    assert_eq!(row_count(&ssn), 0, "{ssn}");

    let preds = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "selectDistinct": "?p", "where": {"@id": "?s", "?p": "?o"}}),
        SCAN_SITE,
        Lane::MustNotFire,
        "wildcard predicate scan",
    )
    .await;
    let preds = preds.to_string();
    assert!(
        preds.contains("ex:name") && !preds.contains("ex:ssn"),
        "wildcard scan must be filtered: {preds}"
    );

    let joined = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql(
            "SELECT ?n ?a WHERE { ?s <http://example.org/ns/name> ?n . ?s <http://example.org/ns/age> ?a }",
        ),
        PROBE_SITE,
        Lane::MustFire,
        "probe ex:age",
    )
    .await;
    assert_eq!(row_count(&joined), 3, "{joined}");

    let joined_ssn = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql(
            "SELECT ?n ?v WHERE { ?s <http://example.org/ns/name> ?n . ?s <http://example.org/ns/ssn> ?v }",
        ),
        PROBE_SITE,
        Lane::MustNotFire,
        "probe ex:ssn",
    )
    .await;
    assert_eq!(row_count(&joined_ssn), 0, "{joined_ssn}");

    drop(guard);
}

/// SPARQL twin of the scan cases: the gate sits in the operator, so the same
/// verdicts must come out of the other surface.
#[tokio::test(flavor = "current_thread")]
async fn property_rule_sparql_twin() {
    let fluree = indexed_people().await;
    let view = policed_view(&fluree, deny_ssn(), true).await;
    let (store, guard) = init_test_tracing();

    let names = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql("SELECT ?n WHERE { ?s <http://example.org/ns/name> ?n }"),
        SCAN_SITE,
        Lane::MustFire,
        "sparql scan ex:name",
    )
    .await;
    assert_eq!(row_count(&names), 3, "{names}");

    let ssn = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql("SELECT ?v WHERE { ?s <http://example.org/ns/ssn> ?v }"),
        SCAN_SITE,
        Lane::MustNotFire,
        "sparql scan ex:ssn",
    )
    .await;
    assert_eq!(row_count(&ssn), 0, "{ssn}");

    drop(guard);
}

/// `rdf:type` is a schema predicate, but under an allow default only a rule
/// reaching it covers it: a property rule elsewhere leaves type scans, and the
/// joins over them, on their lanes. Schema type facts are among the rows.
#[tokio::test(flavor = "current_thread")]
async fn property_rule_keeps_type_lanes() {
    let fluree = indexed_people().await;
    let view = policed_view(&fluree, deny_ssn(), true).await;
    let (store, guard) = init_test_tracing();

    let users = run(
        &fluree,
        &view,
        &store,
        &type_scan("ex:User"),
        SCAN_SITE,
        Lane::MustFire,
        "scan a ex:User",
    )
    .await;
    assert_eq!(row_count(&users), 2, "{users}");

    let users = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql("SELECT ?s WHERE { ?s a <http://example.org/ns/User> }"),
        SCAN_SITE,
        Lane::MustFire,
        "sparql scan a ex:User",
    )
    .await;
    assert_eq!(row_count(&users), 2, "{users}");

    let classes = run(
        &fluree,
        &view,
        &store,
        &type_scan("rdfs:Class"),
        SCAN_SITE,
        Lane::MustFire,
        "scan a rdfs:Class",
    )
    .await;
    assert_eq!(row_count(&classes), 1, "{classes}");

    let names = run_unfiltered(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql(
            "SELECT ?n WHERE { ?s a <http://example.org/ns/User> . ?s <http://example.org/ns/name> ?n }",
        ),
        "users' names",
    )
    .await;
    let names = names.to_string();
    assert!(
        names.contains("Alice") && names.contains("Bob") && !names.contains("Carol"),
        "{names}"
    );

    drop(guard);
}

/// A rule on `rdf:type` covers it: type scans take the filtered path, which
/// hides instance types and keeps the schema type fact.
#[tokio::test(flavor = "current_thread")]
async fn rule_on_rdf_type_keeps_type_scans_filtered() {
    let fluree = indexed_people().await;
    let policy = json!([{
        "@id": format!("{EX}denyTypes"),
        "f:action": "f:view",
        "f:required": true,
        "f:onProperty": [{"@id": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"}],
        "f:allow": false
    }]);
    let view = policed_view(&fluree, policy, true).await;
    let (store, guard) = init_test_tracing();

    let users = run(
        &fluree,
        &view,
        &store,
        &type_scan("ex:User"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a ex:User under a rule on rdf:type",
    )
    .await;
    assert_eq!(row_count(&users), 0, "{users}");

    let classes = run(
        &fluree,
        &view,
        &store,
        &type_scan("rdfs:Class"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a rdfs:Class under a rule on rdf:type",
    )
    .await;
    assert_eq!(row_count(&classes), 1, "{classes}");

    drop(guard);
}

/// OPTIONAL's batched probe asks the same per-predicate planner, so it is a
/// third surface the relaxation reaches. A covered optional predicate declines
/// to the filtered path and leaves the left-join slot unbound.
#[tokio::test(flavor = "current_thread")]
async fn property_rule_gates_optional_probe() {
    let fluree = indexed_people().await;
    let view = policed_view(&fluree, deny_ssn(), true).await;
    let (store, guard) = init_test_tracing();

    let ages = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql(
            "SELECT ?n ?a WHERE { ?s <http://example.org/ns/name> ?n . OPTIONAL { ?s <http://example.org/ns/age> ?a } }",
        ),
        PROBE_SITE,
        Lane::MustFire,
        "optional probe ex:age",
    )
    .await;
    assert_eq!(row_count(&ages), 3, "{ages}");
    let ages = ages.to_string();
    assert!(
        ages.contains("30") && ages.contains("25") && ages.contains("41"),
        "optional ages must bind: {ages}"
    );

    let ssn = run(
        &fluree,
        &view,
        &store,
        QueryInput::Sparql(
            "SELECT ?n ?v WHERE { ?s <http://example.org/ns/name> ?n . OPTIONAL { ?s <http://example.org/ns/ssn> ?v } }",
        ),
        PROBE_SITE,
        Lane::MustNotFire,
        "optional probe ex:ssn",
    )
    .await;
    assert_eq!(row_count(&ssn), 3, "{ssn}");
    let ssn = ssn.to_string();
    assert!(
        !ssn.contains("111") && !ssn.contains("222") && !ssn.contains("333"),
        "a denied optional predicate must stay unbound: {ssn}"
    );

    drop(guard);
}

/// The range semi-join's leaflet walk reads a predicate's POST leaflets raw,
/// so it asks the same per-predicate gate as the scan. Alice's teammates
/// within ten years of 30: the team join produces the subject ahead of the
/// age pattern, and `VALUES` binds the anchor before any triple is placed
/// (the reorderer would otherwise defer a disconnected anchor probe past the
/// fold). The walk answers when the policy cannot touch `ex:age`, and falls
/// back to the filtered probes (which hide every age) when it can.
#[tokio::test(flavor = "current_thread")]
async fn property_rule_gates_range_semijoin_walk() {
    const TEAMMATES_WITHIN_TEN: &str = "PREFIX ex: <http://example.org/ns/>\n\
        SELECT DISTINCT ?n WHERE {\n\
          VALUES ?o { 30 }\n\
          ex:alice ex:team ?t .\n\
          ?s ex:team ?t .\n\
          ?s ex:name ?n .\n\
          ?s ex:age ?a .\n\
          FILTER (?a < (?o + 10) && ?a > (?o - 10))\n\
        }";
    const SEMIJOIN_SITE: &str = "range-semijoin";
    // Alice plus every teammate whose age lands strictly inside 20..40.
    let expected = 1
        + (0..CROWD)
            .filter(|i| i % TEAMS == 0 && (21..40).contains(&(i % 100)))
            .count();

    let fluree = indexed_crowd().await;
    let untouched = policed_view_on(&fluree, CROWD_LEDGER, deny_ssn(), true).await;
    let (store, guard) = init_test_tracing();

    let rows = run(
        &fluree,
        &untouched,
        &store,
        QueryInput::Sparql(TEAMMATES_WITHIN_TEN),
        SEMIJOIN_SITE,
        Lane::MustFire,
        "range walk ex:age",
    )
    .await;
    assert_eq!(row_count(&rows), expected, "{rows}");

    let deny_age = json!([{
        "@id": format!("{EX}denyAge"),
        "f:action": "f:view",
        "f:required": true,
        "f:onProperty": [{"@id": format!("{EX}age")}],
        "f:allow": false
    }]);
    let covered = policed_view_on(&fluree, CROWD_LEDGER, deny_age, true).await;
    let rows = run(
        &fluree,
        &covered,
        &store,
        QueryInput::Sparql(TEAMMATES_WITHIN_TEN),
        SEMIJOIN_SITE,
        Lane::MustNotFire,
        "range walk ex:age under a rule on ex:age",
    )
    .await;
    assert_eq!(
        row_count(&rows),
        0,
        "a denied predicate must not pass anyone through the range: {rows}"
    );

    drop(guard);
}

/// A class rule restricts subjects, not predicates. The view set expands it
/// into every property the class carries, so a scan of `ex:name` is covered:
/// the lane must decline and the filtered path must hide the admin.
#[tokio::test(flavor = "current_thread")]
async fn class_rule_declines_covered_predicate() {
    let fluree = indexed_people().await;
    let policy = json!([{
        "@id": format!("{EX}denyAdmins"),
        "f:action": "f:view",
        "f:required": true,
        "f:onClass": [{"@id": format!("{EX}Admin")}],
        "f:allow": false
    }]);
    let view = policed_view(&fluree, policy, true).await;
    let (store, guard) = init_test_tracing();

    let names = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "select": "?n", "where": {"@id": "?s", "ex:name": "?n"}}),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan ex:name under class rule",
    )
    .await;
    let names = names.to_string();
    assert!(
        names.contains("Alice") && names.contains("Bob") && !names.contains("Carol"),
        "class rule must hide the admin: {names}"
    );

    // The rule also covers `rdf:type` (the class's own facts).
    let admins = run(
        &fluree,
        &view,
        &store,
        &type_scan("ex:Admin"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a ex:Admin under class rule",
    )
    .await;
    assert_eq!(row_count(&admins), 0, "{admins}");
    let users = run(
        &fluree,
        &view,
        &store,
        &type_scan("ex:User"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a ex:User under class rule",
    )
    .await;
    assert_eq!(row_count(&users), 2, "{users}");

    drop(guard);
}

/// A deny default with one allow rule: the allowed predicate is covered and
/// takes the filtered path; an untouched predicate is hidden outright, so
/// the scan short-circuits to empty without reading a leaf.
#[tokio::test(flavor = "current_thread")]
async fn deny_default_short_circuits_untouched_predicate() {
    let fluree = indexed_people().await;
    let policy = json!([{
        "@id": format!("{EX}allowName"),
        "f:action": "f:view",
        "f:onProperty": [{"@id": format!("{EX}name")}],
        "f:allow": true
    }]);
    let view = policed_view(&fluree, policy, false).await;
    let (store, guard) = init_test_tracing();

    let names = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "select": "?n", "where": {"@id": "?s", "ex:name": "?n"}}),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan ex:name under deny default",
    )
    .await;
    assert_eq!(row_count(&names), 3, "{names}");

    let ages = run(
        &fluree,
        &view,
        &store,
        &json!({"@context": {"ex": EX}, "select": "?a", "where": {"@id": "?s", "ex:age": "?a"}}),
        SCAN_SITE,
        Lane::MustFire,
        "scan ex:age under deny default",
    )
    .await;
    assert_eq!(row_count(&ages), 0, "{ages}");

    // `rdf:type` is untouched too, but its schema facts stay visible under a
    // deny default: filtered, not folded to empty.
    let classes = run(
        &fluree,
        &view,
        &store,
        &type_scan("rdfs:Class"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a rdfs:Class under deny default",
    )
    .await;
    assert_eq!(row_count(&classes), 1, "{classes}");
    let users = run(
        &fluree,
        &view,
        &store,
        &type_scan("ex:User"),
        SCAN_SITE,
        Lane::MustNotFire,
        "scan a ex:User under deny default",
    )
    .await;
    assert_eq!(row_count(&users), 0, "{users}");

    drop(guard);
}

/// A dataset member's own view policy decides the raw-row lanes inside its
/// graph scope. The dataset's one named graph is the ledger under the
/// property rule on `ex:ssn`; a join inside `GRAPH` over that member reads
/// under the member's rule, so no `ex:ssn` value comes back and the probe
/// lane, which emits raw rows, declines for `ex:ssn`. That holds whatever
/// policy the default graph carries: none, or the same rule (the control).
#[tokio::test(flavor = "current_thread")]
async fn a_member_policy_decides_probe_lanes_in_its_graph_scope() {
    let fluree = indexed_people().await;
    let (store, guard) = init_test_tracing();
    let restricted = json!({
        "@id": LEDGER,
        "policy": {"policy": deny_ssn(), "default-allow": true}
    });
    let in_member = json!({"@id": "?s", "ex:name": "?n", "ex:ssn": "?v"});

    let mut wrong = Vec::new();
    for (label, from) in [
        ("default graph unrestricted", json!(LEDGER)),
        ("default graph under the same rule", restricted.clone()),
    ] {
        let query = json!({
            "@context": {"ex": EX},
            "from": from,
            "fromNamed": {"restricted": restricted.clone()},
            "select": ["?n", "?v"],
            "where": [["graph", "restricted", in_member.clone()]]
        });
        let before = store.find_events("fast-path outcome").len();
        let result = fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{label}: {e}"));
        let probe = outcomes(&store, before, PROBE_SITE);
        let rows = row_count(&result);
        // The probe lane's policy gate must have been consulted, or this
        // shape never reached the lane and proves nothing.
        if probe.is_empty() {
            wrong.push(format!("{label}: the probe lane was never consulted"));
        }
        if rows != 0 || probe.iter().any(|o| o == "proceed") {
            wrong.push(format!(
                "{label}: {rows} rows with ex:ssn, probe-lane stamps {probe:?}: {result}"
            ));
        }
    }
    drop(guard);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const GRAPH_LEDGER: &str = "policy/predicate-lanes-graph:main";
const HR_GRAPH: &str = "http://example.org/hr";

/// A ledger whose default graph has no view policy and whose named graph
/// `HR_GRAPH` holds three people under a per-graph policy default that hides
/// `ex:ssn` (rules of class `ex:HrPolicy`, stored in the default graph), over
/// a persisted index. The named graph keeps trees of its own, as a large one
/// would, since the batched lanes do not read a pooled graph.
async fn indexed_graph_with_own_policy() -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, GRAPH_LEDGER).await;
    let config_iri = format!("urn:fluree:{GRAPH_LEDGER}#config");
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <{EX}> .

        ex:denySsn rdf:type f:AccessPolicy , ex:HrPolicy ;
                   f:action f:view ;
                   f:required true ;
                   f:onProperty ex:ssn ;
                   f:allow false .
        ex:pub ex:name "Public" .

        GRAPH <{HR_GRAPH}> {{
            ex:alice ex:name "Alice" ; ex:ssn "111" .
            ex:bob ex:name "Bob" ; ex:ssn "222" .
            ex:carol ex:name "Carol" ; ex:ssn "333" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig ;
                              f:indexingDefaults [ f:graphPlacement f:PlacementDedicated ] ;
                              f:graphOverrides <urn:config:hr> .
            <urn:config:hr> rdf:type f:GraphConfig ;
                            f:targetGraph <{HR_GRAPH}> ;
                            f:policyDefaults <urn:config:hr-policy> .
            <urn:config:hr-policy> f:defaultAllow true ;
                                   f:policyClass ex:HrPolicy .
        }}
    "#
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed graphs and config");
    fluree
        .reindex(GRAPH_LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// A named graph's own view policy (a per-graph policy default in the
/// ledger's config) decides the raw-row lanes inside its graph scope, whatever
/// graph is the dataset's default. With the named graph alone in the dataset
/// it is the policy the query runs under; beside the ledger's default graph,
/// which has none, it is a member's policy only. Either way a join inside
/// `GRAPH` returns no `ex:ssn` value and the probe lane declines for it.
/// SPARQL and JSON-LD twins.
#[tokio::test(flavor = "current_thread")]
async fn a_named_graph_policy_decides_probe_lanes_in_its_graph_scope() {
    let fluree = indexed_graph_with_own_policy().await;
    let (store, guard) = init_test_tracing();
    let member = format!("{GRAPH_LEDGER}#{HR_GRAPH}");
    let join = "?s <http://example.org/ns/name> ?n . ?s <http://example.org/ns/ssn> ?v";
    let jsonld = |from: Option<&str>| {
        let mut q = json!({
            "@context": {"ex": EX},
            "fromNamed": {"hr": {"@id": GRAPH_LEDGER, "graph": HR_GRAPH}},
            "select": ["?n", "?v"],
            "where": [["graph", "hr", {"@id": "?s", "ex:name": "?n", "ex:ssn": "?v"}]]
        });
        if let Some(from) = from {
            q["from"] = json!(from);
        }
        q
    };

    let mut wrong = Vec::new();
    // The fixture: the member shows its three names and hides every `ex:ssn`.
    for (pattern, want) in [
        ("?s <http://example.org/ns/name> ?v", 3),
        ("?s <http://example.org/ns/ssn> ?v", 0),
    ] {
        let sparql = format!(
            "SELECT ?v FROM <{GRAPH_LEDGER}> FROM NAMED <{member}> \
             WHERE {{ GRAPH <{member}> {{ {pattern} }} }}"
        );
        let result = fluree
            .query_from()
            .sparql(&sparql)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{pattern}: {e}"));
        let rows = result.pointer("/results/bindings").map_or(0, row_count);
        if rows != want {
            wrong.push(format!(
                "fixture {pattern}: {rows} rows, want {want}: {result}"
            ));
        }
    }
    for (label, sparql, jsonld) in [
        (
            "named graph alone",
            format!("SELECT ?n ?v FROM NAMED <{member}> WHERE {{ GRAPH <{member}> {{ {join} }} }}"),
            jsonld(None),
        ),
        (
            "named graph beside the default graph",
            format!(
                "SELECT ?n ?v FROM <{GRAPH_LEDGER}> FROM NAMED <{member}> \
                 WHERE {{ GRAPH <{member}> {{ {join} }} }}"
            ),
            jsonld(Some(GRAPH_LEDGER)),
        ),
    ] {
        for surface in ["SPARQL", "JSON-LD"] {
            let before = store.find_events("fast-path outcome").len();
            let result = match surface {
                "SPARQL" => {
                    fluree
                        .query_from()
                        .sparql(&sparql)
                        .execute_formatted()
                        .await
                }
                _ => {
                    fluree
                        .query_from()
                        .jsonld(&jsonld)
                        .execute_formatted()
                        .await
                }
            }
            .unwrap_or_else(|e| panic!("{label} {surface}: {e}"));
            let rows = result
                .pointer("/results/bindings")
                .map_or_else(|| row_count(&result), row_count);
            let probe = outcomes(&store, before, PROBE_SITE);
            if probe.is_empty() {
                wrong.push(format!(
                    "{label} {surface}: the probe lane was never consulted"
                ));
            }
            if rows != 0 || probe.iter().any(|o| o == "proceed") {
                wrong.push(format!(
                    "{label} {surface}: {rows} rows with ex:ssn, probe-lane stamps \
                     {probe:?}: {result}"
                ));
            }
        }
    }
    drop(guard);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same named graph reached by a `GRAPH` pattern on a view of the ledger,
/// with no dataset: its own policy decides the raw-row lanes inside the
/// scope, as it does for a dataset member. A join on `ex:ssn` declines the
/// probe lane and returns nothing; a predicate the policy does not cover
/// keeps a raw-row lane. SPARQL and JSON-LD twins.
#[tokio::test(flavor = "current_thread")]
async fn a_named_graph_policy_decides_lanes_in_a_graph_scope_on_a_ledger_view() {
    let fluree = indexed_graph_with_own_policy().await;
    let view = fluree
        .wrap_policy_defaults(fluree.db(GRAPH_LEDGER).await.expect("view"))
        .await
        .expect("defaults");
    let (store, guard) = init_test_tracing();

    let mut wrong = Vec::new();
    let hidden: [(&str, QueryInput<'_>); 2] = [
        (
            "SPARQL",
            QueryInput::Sparql(
                "SELECT ?n ?v WHERE { GRAPH <http://example.org/hr> { \
                 ?s <http://example.org/ns/name> ?n . ?s <http://example.org/ns/ssn> ?v } }",
            ),
        ),
        (
            "JSON-LD",
            QueryInput::JsonLd(&json!({
                "@context": {"ex": EX},
                "select": ["?n", "?v"],
                "where": [["graph", HR_GRAPH, {"@id": "?s", "ex:name": "?n", "ex:ssn": "?v"}]]
            })),
        ),
    ];
    for (surface, query) in hidden {
        let before = store.find_events("fast-path outcome").len();
        let result = fluree
            .query(&view, query)
            .await
            .unwrap_or_else(|e| panic!("{surface}: {e}"));
        let rows = row_count(&result.to_jsonld(&view.snapshot).expect("jsonld"));
        let probe = outcomes(&store, before, PROBE_SITE);
        if probe.is_empty() {
            wrong.push(format!("{surface}: the probe lane was never consulted"));
        }
        if rows != 0 || probe.iter().any(|o| o == "proceed") {
            wrong.push(format!(
                "{surface}: {rows} rows with ex:ssn, probe-lane stamps {probe:?}"
            ));
        }
    }

    let before = store.find_events("fast-path outcome").len();
    let names = fluree
        .query(
            &view,
            "SELECT ?n WHERE { GRAPH <http://example.org/hr> { ?s <http://example.org/ns/name> ?n } }",
        )
        .await
        .expect("names");
    let rows = row_count(&names.to_jsonld(&view.snapshot).expect("jsonld"));
    let scan = outcomes(&store, before, SCAN_SITE);
    if rows != 3 || !scan.iter().any(|o| o == "proceed") {
        wrong.push(format!(
            "an uncovered predicate: {rows} rows, scan-lane stamps {scan:?}"
        ));
    }
    drop(guard);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const NESTED_LEDGER: &str = "policy/predicate-lanes-nested:main";
const OPEN_GRAPH: &str = "http://example.org/open";

/// A ledger with two named graphs over a persisted index, each holding three
/// people with `ex:ssn`: `HR_GRAPH` under a per-graph policy default that
/// hides `ex:ssn`, and `OPEN_GRAPH` under no policy.
async fn indexed_governed_and_open_graphs() -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, NESTED_LEDGER).await;
    let config_iri = format!("urn:fluree:{NESTED_LEDGER}#config");
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <{EX}> .

        ex:denySsn rdf:type f:AccessPolicy , ex:HrPolicy ;
                   f:action f:view ;
                   f:required true ;
                   f:onProperty ex:ssn ;
                   f:allow false .

        GRAPH <{HR_GRAPH}> {{
            ex:alice ex:name "Alice" ; ex:ssn "111" .
            ex:bob ex:name "Bob" ; ex:ssn "222" .
            ex:carol ex:name "Carol" ; ex:ssn "333" .
        }}

        GRAPH <{OPEN_GRAPH}> {{
            ex:dan ex:name "Dan" ; ex:ssn "444" .
            ex:eve ex:name "Eve" ; ex:ssn "555" .
            ex:fay ex:name "Fay" ; ex:ssn "666" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig ;
                              f:indexingDefaults [ f:graphPlacement f:PlacementDedicated ] ;
                              f:graphOverrides <urn:config:hr> .
            <urn:config:hr> rdf:type f:GraphConfig ;
                            f:targetGraph <{HR_GRAPH}> ;
                            f:policyDefaults <urn:config:hr-policy> .
            <urn:config:hr-policy> f:defaultAllow true ;
                                   f:policyClass ex:HrPolicy .
        }}
    "#
    );
    fluree
        .stage_owned(ledger)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed graphs and config");
    fluree
        .reindex(NESTED_LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// A dataset member is read under the same policy at any `GRAPH` depth: the
/// graph a nested scope names reads under its own policy, not the enclosing
/// scope's. Inside `GRAPH <hr>`, the open graph still shows its three
/// `ex:ssn` values, and inside `GRAPH <open>`, the governed graph still hides
/// all of its. Each graph's scope at the top level is the oracle. SPARQL and
/// JSON-LD twins.
#[tokio::test(flavor = "current_thread")]
async fn a_member_reads_under_its_own_policy_in_a_nested_graph_scope() {
    let fluree = indexed_governed_and_open_graphs().await;
    let hr = format!("{NESTED_LEDGER}#{HR_GRAPH}");
    let open = format!("{NESTED_LEDGER}#{OPEN_GRAPH}");
    let ssn = "?s <http://example.org/ns/ssn> ?v";
    let sparql = |scopes: &[&str]| {
        let inner = scopes.iter().rev().fold(ssn.to_string(), |body, g| {
            format!("GRAPH <{g}> {{ {body} }}")
        });
        format!(
            "SELECT ?v FROM <{NESTED_LEDGER}> FROM NAMED <{hr}> FROM NAMED <{open}> \
             WHERE {{ {inner} }}"
        )
    };
    let jsonld = |scopes: &[&str]| {
        let inner = scopes
            .iter()
            .rev()
            .fold(json!({"@id": "?s", "ex:ssn": "?v"}), |body, alias| {
                json!(["graph", alias, body])
            });
        json!({
            "@context": {"ex": EX},
            "from": NESTED_LEDGER,
            "fromNamed": {
                "hr": {"@id": NESTED_LEDGER, "graph": HR_GRAPH},
                "open": {"@id": NESTED_LEDGER, "graph": OPEN_GRAPH}
            },
            "select": ["?v"],
            "where": [inner]
        })
    };

    let mut wrong = Vec::new();
    for (label, sparql_scopes, jsonld_scopes, want) in [
        ("open alone", vec![open.as_str()], vec!["open"], 3),
        ("hr alone", vec![hr.as_str()], vec!["hr"], 0),
        (
            "open inside hr",
            vec![hr.as_str(), open.as_str()],
            vec!["hr", "open"],
            3,
        ),
        (
            "hr inside open",
            vec![open.as_str(), hr.as_str()],
            vec!["open", "hr"],
            0,
        ),
    ] {
        for surface in ["SPARQL", "JSON-LD"] {
            let result = match surface {
                "SPARQL" => {
                    fluree
                        .query_from()
                        .sparql(&sparql(&sparql_scopes))
                        .execute_formatted()
                        .await
                }
                _ => {
                    fluree
                        .query_from()
                        .jsonld(&jsonld(&jsonld_scopes))
                        .execute_formatted()
                        .await
                }
            }
            .unwrap_or_else(|e| panic!("{label} {surface}: {e}"));
            let rows = result
                .pointer("/results/bindings")
                .map_or_else(|| row_count(&result), row_count);
            if rows != want {
                wrong.push(format!(
                    "{label} {surface}: {rows} ex:ssn values, want {want}: {result}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
