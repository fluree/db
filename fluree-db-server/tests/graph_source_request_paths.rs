//! Every request path that names a ledger by id also answers for a graph
//! source the id names: it runs the request against the source, or refuses
//! it with a reason a graph source can act on, and never answers `404 Ledger
//! not found`.
//!
//! Several paths resolved the id through a ledger-only load: SPARQL on the
//! ledger route with policy inputs (`db_with_policy`) and its default
//! context, the MCP SPARQL tool, Cypher on the ledger route, GraphQL, and
//! explain. Each answered a graph source's id with the ledger load's 404. And
//! a graph source's view queried through `GraphDb::query` or Cypher ran
//! without the R2RML provider, so resolving it alone turned that 404 into
//! an empty answer; reaching the catalog shows the provider read it.
//!
//! The graph source is registered over an unreachable catalog: a request
//! routed to it fails reading the table (a 5xx), which tells it apart from a
//! 404 without a live catalog.
#![cfg(feature = "iceberg")]

use axum::body::Body;
use fluree_db_api::R2rmlCreateConfig;
use fluree_db_server::mcp::tools::FlureeToolService;
use fluree_db_server::routes::build_router;
use fluree_db_server::{AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const MAPPING_TTL: &str = r#"
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix ex: <http://example.org/> .

<http://example.org/mapping#M> a rr:TriplesMap ;
    rr:logicalTable [ rr:tableName "openflights.airlines" ] ;
    rr:subjectMap [
        rr:template "http://example.org/airline/{id}" ;
        rr:class ex:Airline
    ] ;
    rr:predicateObjectMap [
        rr:predicate ex:name ;
        rr:objectMap [ rr:column "name" ]
    ] .
"#;

/// Policy inputs the graph source's view can name: a class no policy has,
/// with default-allow, so a request routed to the source reads it.
const POLICY: [(&str, &str); 2] = [
    (
        "fluree-policy-class",
        "http://www.w3.org/2000/01/rdf-schema#Class",
    ),
    ("fluree-default-allow", "true"),
];
const IDENTITY: (&str, &str) = ("fluree-identity", "did:key:z6MkExample");

async fn state_with_graph_source() -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    state
        .fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new(
                "gs",
                "https://example.invalid",
                "openflights.airlines",
                MAPPING_TTL,
            )
            .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect("graph source registration");
    (tmp, state)
}

async fn post(
    state: &Arc<AppState>,
    uri: &str,
    headers: &[(&str, &str)],
    body: String,
) -> (StatusCode, String) {
    let mut req = Request::builder().method("POST").uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = build_router(state.clone())
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// A request that reached the graph source: it failed reading the table over
/// the unreachable catalog, not looking the id up.
fn reached_the_source((status, body): &(StatusCode, String)) {
    assert!(
        status.is_server_error() && body.contains("catalog"),
        "expected the request to reach the graph source and fail at its catalog, got {status}: {body}"
    );
}

/// The missing ledger's own not-found, typed and worded as its load wrote it.
fn ledger_not_found((status, body): &(StatusCode, String)) {
    assert_eq!(*status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains("err:db/LedgerNotFound"), "{body}");
    assert!(
        body.contains("Ledger error: Ledger not found: nope:main"),
        "{body}"
    );
}

const SPARQL: &str = "SELECT ?s WHERE { ?s ?p ?o } LIMIT 1";

#[tokio::test]
async fn sparql_with_policy_on_the_ledger_route_reaches_a_graph_source() {
    let (_tmp, state) = state_with_graph_source().await;
    let ct = ("content-type", "application/sparql-query");
    for policy in [&POLICY[..], &[IDENTITY]] {
        let headers: Vec<_> = std::iter::once(ct).chain(policy.iter().copied()).collect();
        reached_the_source(
            &post(&state, "/v1/fluree/query/gs:main", &headers, SPARQL.into()).await,
        );
        // The default context, asked for, is none for a graph source.
        reached_the_source(
            &post(
                &state,
                "/v1/fluree/query/gs:main?default-context=true",
                &headers,
                SPARQL.into(),
            )
            .await,
        );
        ledger_not_found(
            &post(
                &state,
                "/v1/fluree/query/nope:main",
                &headers,
                SPARQL.into(),
            )
            .await,
        );
    }
}

#[tokio::test]
async fn jsonld_with_policy_on_the_ledger_route_reaches_a_graph_source() {
    let (_tmp, state) = state_with_graph_source().await;
    let ct = ("content-type", "application/json");
    let query = json!({
        "select": ["?s"],
        "where": {"@id": "?s", "?p": "?o"},
        "limit": 1,
        "opts": {"policy-class": [POLICY[0].1], "default-allow": true}
    })
    .to_string();
    reached_the_source(&post(&state, "/v1/fluree/query/gs:main", &[ct], query.clone()).await);
    reached_the_source(
        &post(
            &state,
            "/v1/fluree/query/gs:main?default-context=true",
            &[ct],
            query.clone(),
        )
        .await,
    );
    ledger_not_found(&post(&state, "/v1/fluree/query/nope:main", &[ct], query).await);
}

/// An id that names neither a ledger nor a graph source keeps its load's own
/// not-found on the ledger route, with no policy and in each body: SPARQL,
/// JSON-LD, and JSON-LD naming it in `from`.
#[tokio::test]
async fn a_missing_ledger_keeps_its_loads_not_found_on_the_ledger_route() {
    let (_tmp, state) = state_with_graph_source().await;
    let sparql = ("content-type", "application/sparql-query");
    let jsonld = ("content-type", "application/json");
    let query = json!({"select": ["?s"], "where": {"@id": "?s", "?p": "?o"}, "limit": 1});
    let mut from = query.clone();
    from["from"] = json!("nope:main");
    for (headers, body) in [
        (sparql, SPARQL.to_string()),
        (jsonld, query.to_string()),
        (jsonld, from.to_string()),
    ] {
        ledger_not_found(&post(&state, "/v1/fluree/query/nope:main", &[headers], body).await);
    }
}

/// A policy class the graph source's view cannot name is refused alike on
/// SPARQL and JSON-LD, as on a ledger that cannot name it: never as a
/// missing ledger.
#[tokio::test]
async fn an_unnameable_policy_class_is_refused_alike_on_both_surfaces() {
    let (_tmp, state) = state_with_graph_source().await;
    let class = "http://example.org/Reader";
    let sparql = post(
        &state,
        "/v1/fluree/query/gs:main",
        &[
            ("content-type", "application/sparql-query"),
            ("fluree-policy-class", class),
        ],
        SPARQL.into(),
    )
    .await;
    let jsonld = post(
        &state,
        "/v1/fluree/query/gs:main",
        &[("content-type", "application/json")],
        json!({
            "select": ["?s"],
            "where": {"@id": "?s", "?p": "?o"},
            "opts": {"policy-class": [class]}
        })
        .to_string(),
    )
    .await;
    assert_eq!(sparql.0, StatusCode::BAD_REQUEST, "{}", sparql.1);
    assert!(
        sparql.1.contains(&format!("policy-class '{class}'")),
        "{}",
        sparql.1
    );
    assert_eq!(sparql, jsonld);
}

#[tokio::test]
async fn cypher_on_the_ledger_route_reaches_a_graph_source() {
    let (_tmp, state) = state_with_graph_source().await;
    let ct = ("content-type", "application/cypher");
    let cypher = "MATCH (n:`http://example.org/Airline`) RETURN n LIMIT 1".to_string();
    reached_the_source(&post(&state, "/v1/fluree/query/gs:main", &[ct], cypher.clone()).await);
    ledger_not_found(&post(&state, "/v1/fluree/query/nope:main", &[ct], cypher).await);
}

#[tokio::test]
async fn graphql_names_a_graph_source_as_unsupported() {
    let (_tmp, state) = state_with_graph_source().await;
    let ct = ("content-type", "application/json");
    let query = json!({"query": "{ __typename }"}).to_string();
    let (status, body) = post(&state, "/v1/fluree/graphql/gs:main", &[ct], query.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("not supported for graph sources"), "{body}");
    let (status, body) = post(&state, "/v1/fluree/graphql/nope:main", &[ct], query).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// Explain plans against a ledger's own indexes and has no plan for a graph
/// source: it says so, on the ledger route and the connection route alike,
/// with the dataset in the path or in the body. A `FROM` on the ledger route
/// planned the source's empty genesis snapshot.
#[tokio::test]
async fn explain_names_a_graph_source_as_unsupported() {
    let (_tmp, state) = state_with_graph_source().await;
    let sparql = ("content-type", "application/sparql-query");
    let cypher = ("content-type", "application/cypher");
    let jsonld = ("content-type", "application/json");
    let jsonld_query = |from: Option<&str>| {
        let mut q = json!({"select": ["?s"], "where": {"@id": "?s", "?p": "?o"}, "limit": 1});
        if let Some(from) = from {
            q["from"] = json!(from);
        }
        q.to_string()
    };
    for id in ["gs:main", "nope:main"] {
        let on_ledger = format!("/v1/fluree/explain/{id}");
        let requests = [
            (on_ledger.clone(), sparql, SPARQL.to_string()),
            (
                on_ledger.clone(),
                cypher,
                "MATCH (n:`http://example.org/Airline`) RETURN n LIMIT 1".to_string(),
            ),
            (on_ledger.clone(), jsonld, jsonld_query(None)),
            (
                on_ledger.clone(),
                sparql,
                format!("SELECT ?s FROM <{id}> WHERE {{ ?s ?p ?o }} LIMIT 1"),
            ),
            (on_ledger, jsonld, jsonld_query(Some(id))),
            (
                "/v1/fluree/explain".to_string(),
                sparql,
                format!("SELECT ?s FROM <{id}> WHERE {{ ?s ?p ?o }} LIMIT 1"),
            ),
            (
                "/v1/fluree/explain".to_string(),
                jsonld,
                jsonld_query(Some(id)),
            ),
        ];
        for (uri, ct, body) in requests {
            let (status, body) = post(&state, &uri, &[ct], body).await;
            if id == "gs:main" {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {ct:?}: {body}");
                assert!(
                    body.contains("explain is not supported for graph sources"),
                    "{uri} {ct:?}: {body}"
                );
            } else {
                assert_eq!(status, StatusCode::NOT_FOUND, "{uri} {ct:?}: {body}");
            }
        }
    }
}

/// A graph source has no transaction time. An `@t:` pin on one, or a
/// `fluree-min-t` to wait for, is refused by that reason on query and explain
/// alike; the wait for the `t` answered it as a missing ledger.
#[tokio::test]
async fn a_transaction_time_on_a_graph_source_is_refused_by_its_reason() {
    let (_tmp, state) = state_with_graph_source().await;
    let sparql = ("content-type", "application/sparql-query");
    let min_t = ("fluree-min-t", "1");
    for id in ["gs:main", "nope:main"] {
        let pinned = format!("SELECT ?s FROM <{id}@t:1> WHERE {{ ?s ?p ?o }} LIMIT 1");
        let on_ledger = format!("/v1/fluree/query/{id}");
        let requests = [
            ("/v1/fluree/query".to_string(), vec![sparql], pinned.clone()),
            (format!("/v1/fluree/explain/{id}"), vec![sparql], pinned),
            (on_ledger.clone(), vec![sparql, min_t], SPARQL.to_string()),
            (
                format!("/v1/fluree/explain/{id}"),
                vec![sparql, min_t],
                SPARQL.to_string(),
            ),
        ];
        for (uri, headers, body) in requests {
            let (status, body) = post(&state, &uri, &headers, body).await;
            if id == "gs:main" {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {headers:?}: {body}");
                assert!(
                    body.contains("Graph sources have no transaction numbers"),
                    "{uri} {headers:?}: {body}"
                );
            } else {
                ledger_not_found(&(status, body));
            }
        }
    }
}

#[tokio::test]
async fn the_mcp_sparql_tool_reaches_a_graph_source() {
    let (_tmp, state) = state_with_graph_source().await;
    let tools = FlureeToolService::new(state.clone());
    for identity in [None, Some("did:key:z6MkExample")] {
        let error = tools
            .execute_sparql_agent_json("gs:main", SPARQL, identity, None, 32_768)
            .await
            .expect_err("the catalog is unreachable");
        assert!(
            error.status_code() != 404 && error.to_string().contains("catalog"),
            "identity {identity:?}: {error}"
        );
        let error = tools
            .execute_sparql_agent_json("nope:main", SPARQL, identity, None, 32_768)
            .await
            .expect_err("no ledger is named nope");
        assert!(error.is_not_found(), "identity {identity:?}: {error}");
    }
}
