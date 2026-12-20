//! Every route to a graph reads it under one policy.
//!
//! A ledger's config can govern one graph apart from the others
//! (`f:graphOverrides` with `f:policyDefaults`). A query reaches a graph by
//! many routes (a view of it, a dataset member, a `GRAPH` pattern, a graph
//! variable, the union default graph, a `FROM` within a view) and answers
//! through many readers (a scan, a batched join, a count). Each cell of that
//! table must return what a view of the graph itself returns.

#![cfg(feature = "native")]

use crate::support::genesis_ledger;
use fluree_db_api::{
    Fluree, FlureeBuilder, GovernanceOptions, GraphDb, QueryExecutionOptions, ReindexOptions,
    ResultCacheOutcome, ResultCacheStatus,
};
use serde_json::{json, Value as JsonValue};

const EX: &str = "http://example.org/ns/";
const HR: &str = "http://example.org/hr";
const OPEN: &str = "http://example.org/open";
const NAME: &str = "<http://example.org/ns/name>";
const SSN: &str = "<http://example.org/ns/ssn>";

/// Which trees a named graph's rows are indexed in: readers differ by it.
#[derive(Clone, Copy, Debug)]
enum Placement {
    Pooled,
    Dedicated,
}

/// A ledger with one subject in its default graph, three in `HR` and one in
/// `OPEN`, each with a name and an `ex:ssn`. `HR` alone is governed by
/// `ex:HrPolicy`, which hides `ex:ssn`; the other graphs have no policy.
async fn ledger_with_a_governed_graph(ledger_id: &str, placement: Placement) -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = format!("urn:fluree:{ledger_id}#config");
    let indexing = match placement {
        Placement::Pooled => "",
        Placement::Dedicated => "f:indexingDefaults [ f:graphPlacement f:PlacementDedicated ] ;",
    };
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
        ex:pub ex:name "Public" ; ex:ssn "000" .

        GRAPH <{HR}> {{
            ex:alice ex:name "Alice" ; ex:ssn "111" .
            ex:bob ex:name "Bob" ; ex:ssn "222" .
            ex:carol ex:name "Carol" ; ex:ssn "333" .
        }}

        GRAPH <{OPEN}> {{
            ex:dave ex:name "Dave" ; ex:ssn "999" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig ;
                              {indexing}
                              f:graphOverrides <urn:config:hr> .
            <urn:config:hr> rdf:type f:GraphConfig ;
                            f:targetGraph <{HR}> ;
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
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// How a query is handed to the engine.
#[derive(Clone, Copy)]
enum Via<'a> {
    /// `Fluree::query` on a view.
    View(&'a GraphDb),
    /// A tracked query on a view, which resolves a `FROM` on its own path.
    Tracked(&'a GraphDb),
    /// `Fluree::sparql_dataset_within_ledger` on a view, then the dataset
    /// queried.
    DatasetWithinLedger(&'a GraphDb),
    /// A connection query, which builds its dataset from the query text.
    Connection,
    /// `Fluree::sparql_graph_source` over the ledger's state.
    RawEntry,
}

/// One way of reaching a set of graphs.
struct Route<'a> {
    label: &'static str,
    via: Via<'a>,
    /// `FROM` / `FROM NAMED` clauses and pragmas, if the route needs them.
    dataset: String,
    /// Wraps a basic graph pattern in what the route reads it through.
    scope: Box<dyn Fn(&str) -> String + 'a>,
    /// Subjects with a name, and `ex:ssn` values, the route may show.
    names: usize,
    ssns: usize,
}

fn first_integer(value: &JsonValue) -> Option<u64> {
    match value {
        JsonValue::Number(n) => n.as_u64(),
        JsonValue::String(s) => s.parse().ok(),
        JsonValue::Array(items) => items.iter().find_map(first_integer),
        JsonValue::Object(map) => map
            .get("value")
            .and_then(first_integer)
            .or_else(|| map.values().find_map(first_integer)),
        _ => None,
    }
}

/// Rows of a `SELECT`, whichever shape the route's formatter gives them.
fn rows(result: &JsonValue) -> &[JsonValue] {
    result
        .pointer("/results/bindings")
        .unwrap_or(result)
        .as_array()
        .map_or(&[], Vec::as_slice)
}

async fn run(fluree: &Fluree, ledger_id: &str, via: &Via<'_>, sparql: &str) -> JsonValue {
    let fail = |e: &dyn std::fmt::Display| -> ! { panic!("{sparql}\n{e}") };
    match via {
        Via::View(view) => {
            let result = fluree
                .query(view, sparql)
                .await
                .unwrap_or_else(|e| fail(&e));
            result
                .to_jsonld(&view.snapshot)
                .unwrap_or_else(|e| fail(&e))
        }
        Via::Tracked(view) => {
            view.query(fluree)
                .sparql(sparql)
                .execute_tracked()
                .await
                .unwrap_or_else(|e| fail(&e.error))
                .result
        }
        Via::DatasetWithinLedger(view) => {
            let dataset = fluree
                .sparql_dataset_within_ledger(view, sparql)
                .await
                .unwrap_or_else(|e| fail(&e))
                .unwrap_or_else(|| fail(&"no dataset clause"));
            let result = fluree
                .query_dataset(&dataset, sparql)
                .await
                .unwrap_or_else(|e| fail(&e));
            result
                .to_jsonld(&view.snapshot)
                .unwrap_or_else(|e| fail(&e))
        }
        Via::Connection => fluree
            .query_from()
            .sparql(sparql)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| fail(&e)),
        Via::RawEntry => {
            let ledger = fluree.ledger(ledger_id).await.expect("ledger");
            let result = fluree
                .sparql_graph_source(&ledger, sparql)
                .await
                .unwrap_or_else(|e| fail(&e));
            result
                .to_jsonld(&ledger.snapshot)
                .unwrap_or_else(|e| fail(&e))
        }
    }
}

/// Every reader of every route, against what the route may show.
async fn check_routes(
    fluree: &Fluree,
    ledger_id: &str,
    routes: &[Route<'_>],
    wrong: &mut Vec<String>,
) {
    for route in routes {
        let select = |projection: &str, pattern: &str| {
            format!(
                "{}SELECT {projection} {} WHERE {{ {} }}",
                if route.dataset.starts_with('#') {
                    format!("{}\n", route.dataset)
                } else {
                    String::new()
                },
                if route.dataset.starts_with('#') {
                    ""
                } else {
                    route.dataset.as_str()
                },
                (route.scope)(pattern)
            )
        };
        let name_scan = format!("?s {NAME} ?v");
        let ssn_scan = format!("?s {SSN} ?v");
        let join = format!("?s {NAME} ?n . ?s {SSN} ?v");
        let readers: [(&str, String, usize); 4] = [
            ("name scan", select("?v", &name_scan), route.names),
            ("ssn scan", select("?v", &ssn_scan), route.ssns),
            ("name-ssn join", select("?n ?v", &join), route.ssns),
            (
                "ssn count",
                select("(COUNT(?v) AS ?c)", &ssn_scan),
                route.ssns,
            ),
        ];
        // A `FROM` within a view is resolved on each entry's own path.
        let vias = match route.via {
            Via::View(view) if route.dataset.starts_with("FROM") => vec![
                ("", route.via),
                (" (tracked)", Via::Tracked(view)),
                (
                    " (dataset within the ledger)",
                    Via::DatasetWithinLedger(view),
                ),
            ],
            via => vec![("", via)],
        };
        for (reader, sparql, want) in &readers {
            for (entry, via) in &vias {
                let result = run(fluree, ledger_id, via, sparql).await;
                let got = if *reader == "ssn count" {
                    first_integer(&result).unwrap_or(0) as usize
                } else {
                    rows(&result).len()
                };
                if got != *want {
                    wrong.push(format!(
                        "{}{entry} / {reader}: {got}, want {want}\n    {sparql}\n    {result}",
                        route.label
                    ));
                }
            }
        }
    }
}

fn graph_scope(graph: String) -> Box<dyn Fn(&str) -> String> {
    Box::new(move |pattern| format!("GRAPH {graph} {{ {pattern} }}"))
}

fn no_scope() -> Box<dyn Fn(&str) -> String> {
    Box::new(str::to_string)
}

async fn every_route_reads_the_graph_under_its_own_policy(placement: Placement, request: bool) {
    let ledger_id = match (placement, request) {
        (Placement::Pooled, false) => "policy/graph-routes-pooled:main",
        (Placement::Dedicated, false) => "policy/graph-routes-dedicated:main",
        (Placement::Pooled, true) => "policy/graph-routes-pooled-request:main",
        (Placement::Dedicated, true) => "policy/graph-routes-dedicated-request:main",
    };
    let fluree = ledger_with_a_governed_graph(ledger_id, placement).await;
    let hr_address = format!("{ledger_id}#{HR}");
    // A request that selects no policy runs under the ledger's defaults; one
    // that states its own inputs has them merged with each graph's config.
    let governed = |view: GraphDb| {
        let fluree = &fluree;
        async move {
            if request {
                let opts = GovernanceOptions {
                    default_allow: Some(true),
                    ..Default::default()
                };
                fluree.wrap_policy(view, &opts).await.expect("wrap policy")
            } else {
                fluree
                    .wrap_policy_defaults(view)
                    .await
                    .expect("wrap defaults")
            }
        }
    };
    let ledger_view = governed(fluree.db(ledger_id).await.expect("ledger view")).await;
    let hr_view = governed(fluree.db(&hr_address).await.expect("graph view")).await;

    let mut routes = vec![
        Route {
            label: "a view of the graph",
            via: Via::View(&hr_view),
            dataset: String::new(),
            scope: no_scope(),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "GRAPH <iri> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: graph_scope(format!("<{HR}>")),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "GRAPH ?g on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: graph_scope("?g".to_string()),
            names: 4,
            ssns: 1,
        },
        Route {
            label: "the union default graph on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: "# PRAGMA union-default-graph: true".to_string(),
            scope: no_scope(),
            names: 5,
            ssns: 2,
        },
        Route {
            label: "GRAPH <iri> beside the union default graph",
            via: Via::View(&ledger_view),
            dataset: "# PRAGMA union-default-graph: true".to_string(),
            scope: graph_scope(format!("<{HR}>")),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "FROM <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM <{HR}>"),
            scope: no_scope(),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "FROM NAMED <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM NAMED <{HR}>"),
            scope: graph_scope(format!("<{HR}>")),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "FROM <open> FROM NAMED <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM <{OPEN}> FROM NAMED <{HR}>"),
            scope: graph_scope("?g".to_string()),
            names: 3,
            ssns: 0,
        },
        Route {
            label: "the default graph on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: no_scope(),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "another graph on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "another graph on a view of the graph",
            via: Via::View(&hr_view),
            dataset: String::new(),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
    ];
    if !request {
        routes.extend([
            Route {
                label: "a connection query FROM the graph",
                via: Via::Connection,
                dataset: format!("FROM <{hr_address}>"),
                scope: no_scope(),
                names: 3,
                ssns: 0,
            },
            Route {
                label: "a connection query FROM NAMED the graph",
                via: Via::Connection,
                dataset: format!("FROM <{ledger_id}> FROM NAMED <{hr_address}>"),
                scope: graph_scope(format!("<{hr_address}>")),
                names: 3,
                ssns: 0,
            },
            Route {
                label: "GRAPH <iri> on the raw graph-source entry point",
                via: Via::RawEntry,
                dataset: String::new(),
                scope: graph_scope(format!("<{HR}>")),
                names: 3,
                ssns: 0,
            },
            Route {
                label: "GRAPH ?g on the raw graph-source entry point",
                via: Via::RawEntry,
                dataset: String::new(),
                scope: graph_scope("?g".to_string()),
                names: 4,
                ssns: 1,
            },
        ]);
    }

    let mut wrong = Vec::new();
    check_routes(&fluree, ledger_id, &routes, &mut wrong).await;

    // JSON-LD twins of the routes a query body spells differently.
    let twins = [
        (
            "JSON-LD graph IRI",
            json!({"@context": {"ex": EX}, "select": "?v",
                   "where": [["graph", HR, {"@id": "?s", "ex:ssn": "?v"}]]}),
            0,
        ),
        (
            "JSON-LD graph variable",
            json!({"@context": {"ex": EX}, "select": "?v",
                   "where": [["graph", "?g", {"@id": "?s", "ex:ssn": "?v"}]]}),
            1,
        ),
        (
            "JSON-LD union default graph",
            json!({"@context": {"ex": EX}, "select": "?v",
                   "where": {"@id": "?s", "ex:ssn": "?v"},
                   "opts": {"unionDefaultGraph": true}}),
            2,
        ),
    ];
    for (label, query, want) in twins {
        let result = fluree
            .query(&ledger_view, &query)
            .await
            .unwrap_or_else(|e| panic!("{label}: {e}"))
            .to_jsonld(&ledger_view.snapshot)
            .expect("jsonld");
        let got = rows(&result).len();
        if got != want {
            wrong.push(format!("{label}: {got}, want {want}\n    {result}"));
        }
    }
    if !request {
        let ledger = fluree.ledger(ledger_id).await.expect("ledger");
        let query = &twins_raw_entry();
        let result = fluree
            .query_graph_source(&ledger, query)
            .await
            .expect("raw entry")
            .to_jsonld(&ledger.snapshot)
            .expect("jsonld");
        if !rows(&result).is_empty() {
            wrong.push(format!("JSON-LD raw graph-source entry point: {result}"));
        }
    }

    assert!(
        wrong.is_empty(),
        "{placement:?}, request policy {request}: {} cells differ from a view of the graph\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

fn twins_raw_entry() -> JsonValue {
    json!({"@context": {"ex": EX}, "select": "?v",
           "where": [["graph", HR, {"@id": "?s", "ex:ssn": "?v"}]]})
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_a_pooled_graph_under_its_own_policy() {
    every_route_reads_the_graph_under_its_own_policy(Placement::Pooled, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_a_dedicated_graph_under_its_own_policy() {
    every_route_reads_the_graph_under_its_own_policy(Placement::Dedicated, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_a_pooled_graph_under_a_request_policy() {
    every_route_reads_the_graph_under_its_own_policy(Placement::Pooled, true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_a_dedicated_graph_under_a_request_policy() {
    every_route_reads_the_graph_under_its_own_policy(Placement::Dedicated, true).await;
}

/// The inverse of [`ledger_with_a_governed_graph`]: the default graph is
/// governed apart, by `ex:HrPolicy`, and `OPEN` has no policy. One subject in
/// each, with a name and an `ex:ssn`.
async fn ledger_with_a_governed_default_graph(ledger_id: &str, placement: Placement) -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = format!("urn:fluree:{ledger_id}#config");
    let indexing = match placement {
        Placement::Pooled => "",
        Placement::Dedicated => "f:indexingDefaults [ f:graphPlacement f:PlacementDedicated ] ;",
    };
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
        ex:pub ex:name "Public" ; ex:ssn "000" .

        GRAPH <{OPEN}> {{
            ex:dave ex:name "Dave" ; ex:ssn "999" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig ;
                              {indexing}
                              f:graphOverrides <urn:config:default> .
            <urn:config:default> rdf:type f:GraphConfig ;
                                 f:targetGraph f:defaultGraph ;
                                 f:policyDefaults <urn:config:default-policy> .
            <urn:config:default-policy> f:defaultAllow true ;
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
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex");
    fluree
}

/// A graph with no policy, on a ledger that governs its default graph apart,
/// is read unfiltered on every route, as a view of it is: never under the
/// default graph's policy, which a view of the ledger carries.
async fn every_route_reads_an_ungoverned_graph_unfiltered(placement: Placement, request: bool) {
    let ledger_id = match (placement, request) {
        (Placement::Pooled, false) => "policy/graph-routes-inverse-pooled:main",
        (Placement::Dedicated, false) => "policy/graph-routes-inverse-dedicated:main",
        (Placement::Pooled, true) => "policy/graph-routes-inverse-pooled-request:main",
        (Placement::Dedicated, true) => "policy/graph-routes-inverse-dedicated-request:main",
    };
    let fluree = ledger_with_a_governed_default_graph(ledger_id, placement).await;
    let open_address = format!("{ledger_id}#{OPEN}");
    let governed = |view: GraphDb| {
        let fluree = &fluree;
        async move {
            if request {
                let opts = GovernanceOptions {
                    default_allow: Some(true),
                    ..Default::default()
                };
                fluree.wrap_policy(view, &opts).await.expect("wrap policy")
            } else {
                fluree
                    .wrap_policy_defaults(view)
                    .await
                    .expect("wrap defaults")
            }
        }
    };
    let ledger_view = governed(fluree.db(ledger_id).await.expect("ledger view")).await;
    let open_view = governed(fluree.db(&open_address).await.expect("graph view")).await;

    let mut routes = vec![
        Route {
            label: "a view of the graph",
            via: Via::View(&open_view),
            dataset: String::new(),
            scope: no_scope(),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "the default graph on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: no_scope(),
            names: 1,
            ssns: 0,
        },
        Route {
            label: "GRAPH <iri> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "GRAPH ?g on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: String::new(),
            scope: graph_scope("?g".to_string()),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "the union default graph on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: "# PRAGMA union-default-graph: true".to_string(),
            scope: no_scope(),
            names: 2,
            ssns: 1,
        },
        Route {
            label: "GRAPH <iri> beside the union default graph",
            via: Via::View(&ledger_view),
            dataset: "# PRAGMA union-default-graph: true".to_string(),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "FROM <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM <{OPEN}>"),
            scope: no_scope(),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "FROM NAMED <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM NAMED <{OPEN}>"),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "FROM <ledger> FROM NAMED <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM <{ledger_id}> FROM NAMED <{OPEN}>"),
            scope: graph_scope(format!("<{OPEN}>")),
            names: 1,
            ssns: 1,
        },
        Route {
            label: "FROM <ledger> FROM <graph> on a view of the ledger",
            via: Via::View(&ledger_view),
            dataset: format!("FROM <{ledger_id}> FROM <{OPEN}>"),
            scope: no_scope(),
            names: 2,
            ssns: 1,
        },
    ];
    if !request {
        routes.extend([
            Route {
                label: "a connection query FROM the graph",
                via: Via::Connection,
                dataset: format!("FROM <{open_address}>"),
                scope: no_scope(),
                names: 1,
                ssns: 1,
            },
            Route {
                label: "a connection query FROM <ledger> FROM NAMED the graph",
                via: Via::Connection,
                dataset: format!("FROM <{ledger_id}> FROM NAMED <{open_address}>"),
                scope: graph_scope(format!("<{open_address}>")),
                names: 1,
                ssns: 1,
            },
            Route {
                label: "a connection query FROM <ledger> FROM the graph",
                via: Via::Connection,
                dataset: format!("FROM <{ledger_id}> FROM <{open_address}>"),
                scope: no_scope(),
                names: 2,
                ssns: 1,
            },
            Route {
                label: "GRAPH <iri> on the raw graph-source entry point",
                via: Via::RawEntry,
                dataset: String::new(),
                scope: graph_scope(format!("<{OPEN}>")),
                names: 1,
                ssns: 1,
            },
            Route {
                label: "GRAPH ?g on the raw graph-source entry point",
                via: Via::RawEntry,
                dataset: String::new(),
                scope: graph_scope("?g".to_string()),
                names: 1,
                ssns: 1,
            },
        ]);
    }

    let mut wrong = Vec::new();
    check_routes(&fluree, ledger_id, &routes, &mut wrong).await;
    assert!(
        wrong.is_empty(),
        "{placement:?}, request policy {request}: {} cells differ from a view of the graph\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_an_ungoverned_pooled_graph_unfiltered() {
    every_route_reads_an_ungoverned_graph_unfiltered(Placement::Pooled, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_an_ungoverned_dedicated_graph_unfiltered() {
    every_route_reads_an_ungoverned_graph_unfiltered(Placement::Dedicated, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_an_ungoverned_pooled_graph_unfiltered_under_a_request_policy() {
    every_route_reads_an_ungoverned_graph_unfiltered(Placement::Pooled, true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_route_reads_an_ungoverned_dedicated_graph_unfiltered_under_a_request_policy() {
    every_route_reads_an_ungoverned_graph_unfiltered(Placement::Dedicated, true).await;
}

/// A view of the ledger carries no policy of its own, but a query on it can
/// read the governed graph, so it is a query under a view policy: what only
/// an unrestricted caller may ask for is refused as it is on a view of the
/// governed graph. A query-time rule could copy a hidden value to a property
/// the policy does not cover, and a measured plan would count hidden rows.
#[tokio::test(flavor = "current_thread")]
async fn a_governed_graph_puts_a_ledger_query_under_a_view_policy() {
    let ledger_id = "policy/graph-routes-restricted:main";
    let fluree = ledger_with_a_governed_graph(ledger_id, Placement::Pooled).await;
    let view = fluree
        .wrap_policy_defaults(fluree.db(ledger_id).await.expect("view"))
        .await
        .expect("defaults");

    let copy_ssn = json!({
        "@context": {"ex": EX},
        "select": "?v",
        "where": {"@id": "?s", "ex:copied": "?v"},
        "opts": {"unionDefaultGraph": true},
        "reasoning": "datalog",
        "rules": [{
            "@context": {"ex": EX},
            "where": {"@id": "?s", "ex:ssn": "?v"},
            "insert": {"@id": "?s", "ex:copied": "?v"}
        }]
    });
    let refused = fluree
        .query(&view, &copy_ssn)
        .await
        .expect_err("a query-time rule beside a governed graph");
    assert!(
        refused
            .to_string()
            .contains("query-time datalog rules need an unrestricted view"),
        "{refused}"
    );

    let measured = fluree
        .explain_analyze(
            &view,
            format!("SELECT ?v WHERE {{ GRAPH <{HR}> {{ ?s {SSN} ?v }} }}").as_str(),
            QueryExecutionOptions::default(),
        )
        .await
        .expect_err("a measured plan beside a governed graph");
    assert!(
        measured
            .to_string()
            .contains("not available under a policy"),
        "{measured}"
    );
}

/// A ledger whose `HR` graph reads its policies from a graph of their own and
/// lets a request choose among them; no other graph has a policy source. Two
/// requests that select different policy classes then differ only in `HR`.
async fn ledger_whose_graph_takes_request_classes(ledger_id: &str) -> Fluree {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger(&fluree, ledger_id).await;
    let config_iri = format!("urn:fluree:{ledger_id}#config");
    let trig = format!(
        r#"
        @prefix f: <https://ns.flur.ee/db#> .
        @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex: <{EX}> .

        ex:pub ex:name "Public" ; ex:ssn "000" .

        GRAPH <{EX}policies> {{
            ex:denySsn rdf:type f:AccessPolicy , ex:HrPolicy ;
                       f:action f:view ;
                       f:required true ;
                       f:onProperty ex:ssn ;
                       f:allow false .
        }}

        GRAPH <{HR}> {{
            ex:alice ex:name "Alice" ; ex:ssn "111" .
            ex:bob ex:name "Bob" ; ex:ssn "222" .
            ex:carol ex:name "Carol" ; ex:ssn "333" .
        }}

        GRAPH <{config_iri}> {{
            <urn:config:main> rdf:type f:LedgerConfig ;
                              f:graphOverrides <urn:config:hr> .
            <urn:config:hr> rdf:type f:GraphConfig ;
                            f:targetGraph <{HR}> ;
                            f:policyDefaults <urn:config:hr-policy> .
            <urn:config:hr-policy> f:defaultAllow true ;
                                   f:policySource [
                                       rdf:type f:GraphRef ;
                                       f:graphSource [ f:graphSelector <{EX}policies> ]
                                   ] ;
                                   f:overrideControl f:OverrideAll .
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
}

/// A cached answer is keyed by the policy of each graph the query reads, not
/// only the view's: requests whose policies differ only in a graph the ledger
/// governs apart never share an entry, whichever runs first.
#[tokio::test(flavor = "current_thread")]
async fn the_result_cache_keys_the_policy_of_each_graph_read() {
    let sparql = format!("SELECT ?v WHERE {{ GRAPH <{HR}> {{ ?s {SSN} ?v }} }}");
    let request = |class: &str| GovernanceOptions {
        policy_class: Some(vec![format!("{EX}{class}")]),
        default_allow: Some(true),
        ..Default::default()
    };
    for (n, order) in [["Unselected", "HrPolicy"], ["HrPolicy", "Unselected"]]
        .into_iter()
        .enumerate()
    {
        let ledger_id = format!("policy/graph-routes-cached-{n}:main");
        let fluree = ledger_whose_graph_takes_request_classes(&ledger_id).await;
        for class in order {
            let view = fluree
                .wrap_policy(fluree.db(&ledger_id).await.expect("view"), &request(class))
                .await
                .expect("wrap policy");
            let uncached: JsonValue = serde_json::from_str(
                &view
                    .query(&fluree)
                    .sparql(&sparql)
                    .execute_formatted_string()
                    .await
                    .expect("uncached"),
            )
            .expect("json");
            let want = if class == "HrPolicy" { 0 } else { 3 };
            assert_eq!(rows(&uncached).len(), want, "{class}: {uncached}");

            let outcome = ResultCacheOutcome::new();
            let cached: JsonValue = serde_json::from_str(
                &view
                    .query(&fluree)
                    .sparql(&sparql)
                    .result_cache(&outcome)
                    .execute_formatted_string()
                    .await
                    .expect("cached"),
            )
            .expect("json");
            assert_eq!(
                (rows(&cached).len(), outcome.status()),
                (want, Some(ResultCacheStatus::Miss)),
                "{order:?}, {class}: {cached}"
            );
        }
    }
}
