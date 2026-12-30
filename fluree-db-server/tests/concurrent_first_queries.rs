//! Concurrent queries against one id on a freshly started server get the
//! answer a lone query gets.
//!
//! A query names a ledger or a graph source by id, and the server loads the id
//! as a ledger first. Concurrent loads of one id are single-flight: one caller
//! loads, the rest wait for its result. A graph source's id is no ledger, so
//! that load fails not-found and the server answers from the graph source. A
//! waiter was handed the failure as a bare 404 the fallback did not recognize,
//! so all but one of a burst of queries to a graph source answered `404 Ledger
//! not found`, on a cold server and a warm one alike.
//!
//! The graph source is registered over an unreachable catalog: a query routed
//! to it fails reading the table, not with a 404, which is all these tests need
//! to tell the two routes apart.
#![cfg(feature = "iceberg")]

use axum::body::Body;
use fluree_db_api::R2rmlCreateConfig;
use fluree_db_server::routes::build_router;
use fluree_db_server::{AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::path::Path;
use std::sync::Arc;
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

/// Concurrent requests per burst.
const BURST: usize = 16;

async fn server_at(path: &Path) -> axum::Router {
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(path.to_path_buf()),
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    build_router(state)
}

async fn post(
    app: &axum::Router,
    uri: &str,
    content_type: &str,
    body: String,
) -> (StatusCode, String) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// Storage holding a graph source `gs` and a ledger `led` with two subjects,
/// written by one server and read below by another, as after a restart.
async fn storage() -> tempfile::TempDir {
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
    let app = build_router(state);
    let (status, body) = post(
        &app,
        "/v1/fluree/create",
        "application/json",
        json!({"ledger": "led"}).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let data = json!({
        "@context": {"ex": "http://example.org/"},
        "@graph": [{"@id": "ex:a", "ex:n": 1}, {"@id": "ex:b", "ex:n": 2}]
    });
    let (status, body) = post(
        &app,
        "/v1/fluree/insert/led",
        "application/json",
        data.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    tmp
}

const SPARQL: &str = "SELECT (COUNT(?s) AS ?n) WHERE { ?s ?p ?o }";

fn jsonld(id: &str) -> String {
    json!({"from": id, "select": ["?s"], "where": [["?s", "?p", "?o"]], "limit": 1}).to_string()
}

/// `BURST` requests released together, as a server sees them on a restart
/// with clients waiting.
async fn burst(
    app: &axum::Router,
    uri: &str,
    content_type: &'static str,
    body: String,
) -> Vec<(StatusCode, String)> {
    let start = Arc::new(tokio::sync::Barrier::new(BURST));
    let requests: Vec<_> = (0..BURST)
        .map(|_| {
            let (app, uri, body, start) =
                (app.clone(), uri.to_string(), body.clone(), start.clone());
            tokio::spawn(async move {
                start.wait().await;
                post(&app, &uri, content_type, body).await
            })
        })
        .collect();
    let mut answers = Vec::new();
    for request in requests {
        answers.push(request.await.unwrap());
    }
    answers
}

/// The status and `@type` of an answer: an error's message may name a
/// request-specific detail, its kind may not differ.
fn kind((status, body): &(StatusCode, String)) -> (StatusCode, Option<String>) {
    let error_type = serde_json::from_str::<JsonValue>(body).ok().and_then(|v| {
        v.get("@type")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    });
    (*status, error_type)
}

/// Every request of a burst gets the kind of answer a lone request gets.
async fn every_answer_is_the_lone_answer(
    app: &axum::Router,
    uri: &str,
    content_type: &'static str,
    body: String,
) -> (StatusCode, String) {
    let answers = burst(app, uri, content_type, body.clone()).await;
    let lone = post(app, uri, content_type, body).await;
    let differ: Vec<_> = answers.iter().filter(|a| kind(a) != kind(&lone)).collect();
    assert!(
        differ.is_empty(),
        "{} of {BURST} concurrent requests to {uri} answered other than a lone one ({:?}): {:?}",
        differ.len(),
        kind(&lone),
        differ.first()
    );
    lone
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_queries_of_a_graph_source_are_routed_to_it() {
    let storage = storage().await;
    // A server just started: nothing is loaded, every request is a first one.
    let app = server_at(storage.path()).await;
    for _ in 0..2 {
        let (status, body) = every_answer_is_the_lone_answer(
            &app,
            "/v1/fluree/query/gs:main",
            "application/sparql-query",
            SPARQL.to_string(),
        )
        .await;
        assert_ne!(
            status,
            StatusCode::NOT_FOUND,
            "a graph source is no missing ledger: {body}"
        );
        assert!(!body.contains("Ledger not found"), "{body}");
    }
    let (status, body) = every_answer_is_the_lone_answer(
        &app,
        "/v1/fluree/query",
        "application/json",
        jsonld("gs:main"),
    )
    .await;
    assert_ne!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_queries_of_a_ledger_answer_alike() {
    let storage = storage().await;
    let app = server_at(storage.path()).await;
    let (status, body) = every_answer_is_the_lone_answer(
        &app,
        "/v1/fluree/query/led:main",
        "application/sparql-query",
        SPARQL.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_queries_of_a_missing_ledger_are_all_its_not_found() {
    let storage = storage().await;
    let app = server_at(storage.path()).await;
    let (status, body) = every_answer_is_the_lone_answer(
        &app,
        "/v1/fluree/query/nope:main",
        "application/sparql-query",
        SPARQL.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains("err:db/LedgerNotFound"), "{body}");
    let (status, body) = every_answer_is_the_lone_answer(
        &app,
        "/v1/fluree/query",
        "application/json",
        jsonld("nope:main"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}
