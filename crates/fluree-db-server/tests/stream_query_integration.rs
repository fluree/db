//! HTTP integration tests for the streaming query endpoint
//! (`POST /v1/fluree/stream/query/*ledger`).
//!
//! These exercise the full server handler — content-type routing, the
//! Single-vs-Dataset decision, NDJSON framing, and the security/parity
//! refusals (policy headers, history `to`, ASK/CONSTRUCT) — which the
//! API-producer tests in `crates/fluree-db-api/tests/it_stream_query.rs` bypass.

use axum::body::Body;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::{Signer, SigningKey};
use fluree_db_server::{routes::build_router, AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tower::ServiceExt;

async fn test_state() -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

async fn create_ledger(app: &axum::Router, ledger: &str) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/create")
                .header("content-type", "application/json")
                .body(Body::from(format!(r#"{{"ledger":"{ledger}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED, "create {ledger}");
}

async fn insert_name(app: &axum::Router, ledger: &str, id: &str, name: &str) {
    let body = json!({
        "@context": { "ex": "http://example.org/" },
        "insert":   { "@id": id, "ex:name": name }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/insert/{ledger}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "insert into {ledger}");
}

/// Send a request and parse the response as NDJSON records (one per line).
async fn ndjson_records(
    resp: http::Response<Body>,
) -> (StatusCode, Option<String>, Vec<JsonValue>) {
    let status = resp.status();
    let content_type = resp
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    let text = String::from_utf8(bytes.to_vec()).expect("utf-8 body");
    let records = text
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str::<JsonValue>(l).expect("each NDJSON line is valid JSON"))
        .collect();
    (status, content_type, records)
}

async fn stream_jsonld(
    app: &axum::Router,
    ledger: &str,
    query: &JsonValue,
) -> http::Response<Body> {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/stream/query/{ledger}"))
                .header("content-type", "application/json")
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn stream_sparql(
    app: &axum::Router,
    ledger: &str,
    sparql: &str,
    extra_header: Option<(&str, &str)>,
) -> http::Response<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("/v1/fluree/stream/query/{ledger}"))
        .header("content-type", "application/sparql-query");
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
    }
    app.clone()
        .oneshot(builder.body(Body::from(sparql.to_string())).unwrap())
        .await
        .unwrap()
}

async fn stream_jsonld_connection(app: &axum::Router, query: &JsonValue) -> http::Response<Body> {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/stream/query")
                .header("content-type", "application/json")
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn stream_sparql_connection(
    app: &axum::Router,
    sparql: &str,
    extra_header: Option<(&str, &str)>,
) -> http::Response<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/v1/fluree/stream/query")
        .header("content-type", "application/sparql-query");
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
    }
    app.clone()
        .oneshot(builder.body(Body::from(sparql.to_string())).unwrap())
        .await
        .unwrap()
}

/// Connection-scoped (no path ledger): JSON-LD `from: [a, b]` unions both.
#[tokio::test]
async fn connection_jsonld_from_streams_union() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-ca:main").await;
    create_ledger(&app, "strm-cb:main").await;
    insert_name(&app, "strm-ca:main", "ex:p", "Alice").await;
    insert_name(&app, "strm-cb:main", "ex:q", "Bob").await;

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from": ["strm-ca:main", "strm-cb:main"],
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld_connection(&app, &query).await;
    let (status, ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct.as_deref(), Some("application/x-ndjson"));
    assert_eq!(records.last().unwrap()["type"], "end");
    let mut names: Vec<String> = records
        .iter()
        .filter(|r| r["type"] == "row")
        .map(|r| r["row"]["name"]["value"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    assert_eq!(names, vec!["Alice", "Bob"]);
}

/// Connection-scoped SPARQL with `FROM` streams.
#[tokio::test]
async fn connection_sparql_from_streams() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-csp:main").await;
    insert_name(&app, "strm-csp:main", "ex:x", "Xavier").await;

    let resp = stream_sparql_connection(
        &app,
        "SELECT ?name FROM <strm-csp:main> WHERE { ?s <http://example.org/name> ?name }",
        None,
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(records.last().unwrap()["rows"], 1);
}

/// Connection-scoped JSON-LD without any ledger spec (no `from`) → 4xx.
#[tokio::test]
async fn connection_missing_ledger_spec_rejected() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld_connection(&app, &query).await;
    assert!(
        resp.status().is_client_error(),
        "missing ledger spec should be 4xx, got {}",
        resp.status()
    );
}

/// Connection SPARQL enforces supplied policies; a missing class grants no rows.
#[tokio::test]
async fn connection_sparql_policy_enforced() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-cpr:main").await;
    insert_name(&app, "strm-cpr:main", "ex:x", "Xavier").await;

    let resp = stream_sparql_connection(
        &app,
        "SELECT ?name FROM <strm-cpr:main> WHERE { ?s <http://example.org/name> ?name }",
        Some(("fluree-policy-class", "http://example.org/PublicClass")),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("Xavier"));
}

async fn state_no_heartbeat() -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        stream_heartbeat_ms: 0, // disabled
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

#[tokio::test]
async fn heartbeat_disabled_still_streams() {
    let (_tmp, state) = state_no_heartbeat().await;
    let app = build_router(state);
    create_ledger(&app, "strm-nohb:main").await;
    insert_name(&app, "strm-nohb:main", "ex:x", "Xavier").await;

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld(&app, "strm-nohb:main", &query).await;
    let (status, ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct.as_deref(), Some("application/x-ndjson"));
    assert_eq!(records.first().unwrap()["type"], "head");
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(records.last().unwrap()["rows"], 1);
    assert_eq!(
        records.iter().filter(|r| r["type"] == "heartbeat").count(),
        0,
        "no heartbeat records when disabled"
    );
}

#[tokio::test]
async fn jsonld_select_streams_ndjson() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-sel:main").await;
    insert_name(&app, "strm-sel:main", "ex:x", "Xavier").await;
    insert_name(&app, "strm-sel:main", "ex:y", "Yolanda").await;

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/stream/query/strm-sel:main")
                .header("content-type", "application/json")
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();

    let (status, content_type, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/x-ndjson"));

    assert_eq!(records.first().unwrap()["type"], "head");
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(records.last().unwrap()["rows"], 2);
    assert_eq!(
        records.iter().filter(|r| r["type"] == "row").count(),
        2,
        "two row records"
    );
    // end carries fuel since the streaming endpoint tracks it.
    assert!(records.last().unwrap()["fuel"].as_f64().unwrap() >= 1.0);
}

#[tokio::test]
async fn sparql_select_streams_ndjson() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-sparql:main").await;
    insert_name(&app, "strm-sparql:main", "ex:x", "Xavier").await;

    let resp = stream_sparql(
        &app,
        "strm-sparql:main",
        "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        None,
    )
    .await;
    let (status, content_type, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/x-ndjson"));
    assert_eq!(records.first().unwrap()["type"], "head");
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(records.last().unwrap()["rows"], 1);
}

#[tokio::test]
async fn multi_ledger_from_streams_union() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-a:main").await;
    create_ledger(&app, "strm-b:main").await;
    insert_name(&app, "strm-a:main", "ex:p", "Alice").await;
    insert_name(&app, "strm-b:main", "ex:q", "Bob").await;

    // `from: [a, b]` routes through the connection/dataset streaming path.
    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from": ["strm-a:main", "strm-b:main"],
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld(&app, "strm-a:main", &query).await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.last().unwrap()["type"], "end");

    let mut names: Vec<String> = records
        .iter()
        .filter(|r| r["type"] == "row")
        .map(|r| r["row"]["name"]["value"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    assert_eq!(names, vec!["Alice", "Bob"], "union across both ledgers");
}

#[tokio::test]
async fn ask_query_rejected() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-ask:main").await;

    let resp = stream_sparql(&app, "strm-ask:main", "ASK { ?s ?p ?o }", None).await;
    assert_eq!(
        resp.status(),
        StatusCode::BAD_REQUEST,
        "ASK is rejected before the stream"
    );
}

#[tokio::test]
async fn construct_query_rejected() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-con:main").await;

    let resp = stream_sparql(
        &app,
        "strm-con:main",
        "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
        None,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "CONSTRUCT rejected");
}

#[tokio::test]
async fn history_to_query_rejected() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-hist:main").await;
    insert_name(&app, "strm-hist:main", "ex:x", "Xavier").await;

    // Top-level `to` (history) must be rejected, not planned at current view.
    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from": "strm-hist:main",
        "to": 1,
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld(&app, "strm-hist:main", &query).await;
    assert_eq!(
        resp.status(),
        StatusCode::BAD_REQUEST,
        "history `to` is rejected on the streaming endpoint"
    );
}

/// SPARQL `max-fuel` arrives via the `Fluree-Max-Fuel` header (no body opts).
/// A sub-floor value trips the fuel floor → `fuel_exhausted` error terminal.
#[tokio::test]
async fn sparql_max_fuel_header_emits_error_code() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-sfuel:main").await;
    insert_name(&app, "strm-sfuel:main", "ex:x", "Xavier").await;

    let resp = stream_sparql(
        &app,
        "strm-sfuel:main",
        "SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        Some(("fluree-max-fuel", "0.5")),
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK, "stream committed before execution");
    let terminal = records.last().expect("a terminal record");
    assert_eq!(terminal["type"], "error");
    assert_eq!(terminal["error"]["code"], "fuel_exhausted");
}

/// Twin of the header test above: `# PRAGMA max-fuel` in the query text.
#[tokio::test]
async fn sparql_max_fuel_pragma_emits_error_code() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm:pfuel").await;
    insert_name(&app, "strm:pfuel", "ex:x", "Xavier").await;

    let resp = stream_sparql(
        &app,
        "strm:pfuel",
        "# PRAGMA max-fuel: 0.5
SELECT ?name WHERE { ?s <http://example.org/name> ?name }",
        None,
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK, "stream committed before execution");
    let terminal = records.last().expect("a terminal record");
    assert_eq!(terminal["type"], "error");
    assert_eq!(terminal["error"]["code"], "fuel_exhausted");
}

/// A SPARQL `FROM` clause is no longer rejected — it routes through the
/// connection/dataset streaming path (FROM selects graphs within the ledger).
#[tokio::test]
async fn sparql_from_clause_streams() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-from:main").await;
    insert_name(&app, "strm-from:main", "ex:x", "Xavier").await;
    insert_name(&app, "strm-from:main", "ex:y", "Yolanda").await;

    let resp = stream_sparql(
        &app,
        "strm-from:main",
        "SELECT ?name FROM <strm-from:main> WHERE { ?s <http://example.org/name> ?name }",
        None,
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK, "SPARQL FROM streams (not refused)");
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(
        records.iter().filter(|r| r["type"] == "row").count(),
        2,
        "both rows stream via the dataset path"
    );
}

/// A SPARQL request carrying a `Fluree-Policy-Class` header is enforced (not
/// refused): it routes through the connection/dataset streaming path with the
/// policy applied, so only rows the class permits are streamed.
#[tokio::test]
async fn sparql_policy_class_header_enforced() {
    let (_tmp, state) = policy_state().await;
    let app = build_router(state);
    setup_policy_ledger(&app, "strm-sparql:main-pol").await;

    let resp = stream_sparql(
        &app,
        "strm-sparql:main-pol",
        "SELECT ?name WHERE { ?d <http://example.org/name> ?name }",
        Some(("fluree-policy-class", "http://example.org/PublicClass")),
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK, "SPARQL + policy header streams");
    let names: Vec<&str> = records
        .iter()
        .filter(|r| r["type"] == "row")
        .filter_map(|r| r["row"]["name"]["value"].as_str())
        .collect();
    assert_eq!(
        names,
        vec!["Public"],
        "policy-class header filters to the public doc"
    );
}

/// Build a state with data-auth Optional (so body `opts.identity` is honored)
/// and a ledger with three classification-tagged docs + per-class policies.
async fn policy_state() -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        data_auth_mode: fluree_db_server::config::DataAuthMode::Optional,
        data_auth_insecure_accept_any_issuer: true,
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

async fn insert(app: &axum::Router, ledger: &str, tx: &JsonValue) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/insert/{ledger}"))
                .header("content-type", "application/json")
                .body(Body::from(tx.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "insert into {ledger}");
}

/// Create a ledger with three classification-tagged docs and per-class
/// policies (`ex:PublicClass` → public only, `ex:ManagerClass` → f:allow true)
/// plus identity→class bindings. Shared by the JSON-LD and SPARQL policy tests.
async fn setup_policy_ledger(app: &axum::Router, ledger: &str) {
    create_ledger(app, ledger).await;
    insert(
        app,
        ledger,
        &json!({
            "@context": { "ex": "http://example.org/" },
            "insert": [
                {"@id": "ex:d1", "@type": "ex:Doc", "ex:name": "Public",  "ex:class": "public"},
                {"@id": "ex:d2", "@type": "ex:Doc", "ex:name": "Internal","ex:class": "internal"},
                {"@id": "ex:d3", "@type": "ex:Doc", "ex:name": "Secret",  "ex:class": "confidential"}
            ]
        }),
    )
    .await;
    insert(
        app,
        ledger,
        &json!({
            "@context": { "f": "https://ns.flur.ee/db#", "ex": "http://example.org/" },
            "insert": [
                {
                    "@id": "ex:public-policy",
                    "@type": ["f:AccessPolicy", "ex:PublicClass"],
                    "f:action": [{"@id": "f:view"}],
                    "f:query": {
                        "@type": "@json",
                        "@value": {
                            "@context": {"ex": "http://example.org/"},
                            "where": [{"@id": "?$this", "ex:class": "public"}]
                        }
                    }
                },
                {
                    "@id": "ex:manager-policy",
                    "@type": ["f:AccessPolicy", "ex:ManagerClass"],
                    "f:action": [{"@id": "f:view"}],
                    "f:allow": true
                },
                {"@id": "http://example.org/public-user", "f:policyClass": [{"@id": "ex:PublicClass"}]},
                {"@id": "http://example.org/manager-user", "f:policyClass": [{"@id": "ex:ManagerClass"}]}
            ]
        }),
    )
    .await;
}

/// Policy enforcement must apply on the streaming path: a query carrying
/// `opts.identity` upgrades to the connection/dataset streaming path, which
/// enforces the identity's policy class — so a restricted identity streams
/// fewer rows than an unrestricted one.
#[tokio::test]
async fn policy_identity_filters_streamed_rows() {
    let (_tmp, state) = policy_state().await;
    let app = build_router(state);
    setup_policy_ledger(&app, "strm-pol:main-enf").await;

    let docs_query = |identity: &str| {
        json!({
            "@context": { "ex": "http://example.org/" },
            "opts": { "identity": identity, "default-allow": false },
            "select": ["?name"],
            "where": [
                {"@id": "?d", "@type": "ex:Doc"},
                {"@id": "?d", "ex:name": "?name"}
            ]
        })
    };

    // Restricted identity → only the public doc streams.
    let resp = stream_jsonld(
        &app,
        "strm-pol:main-enf",
        &docs_query("http://example.org/public-user"),
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    let public_rows: Vec<&str> = records
        .iter()
        .filter(|r| r["type"] == "row")
        .filter_map(|r| r["row"]["name"]["value"].as_str())
        .collect();
    assert_eq!(
        public_rows,
        vec!["Public"],
        "public-user sees only the public doc"
    );

    // Manager identity (f:allow true) → all three stream.
    let resp = stream_jsonld(
        &app,
        "strm-pol:main-enf",
        &docs_query("http://example.org/manager-user"),
    )
    .await;
    let (_status, _ct, records) = ndjson_records(resp).await;
    let manager_count = records.iter().filter(|r| r["type"] == "row").count();
    assert_eq!(
        manager_count, 3,
        "manager sees all docs; policy upgrade enforced on stream"
    );
}

/// The streaming endpoint must answer "was this enforced?" the same way the
/// buffered one does. Before the terminal `end` record carried it, a caller
/// streaming a policy-filtered result had no signal at all — and the docs tell
/// readers that absence means unenforced, so silence there was a false
/// negative on exactly the question the surface exists to answer.
#[tokio::test]
async fn stream_end_record_reports_policy_enforcement() {
    let (_tmp, state) = policy_state().await;
    let app = build_router(state);
    setup_policy_ledger(&app, "strm-pol:main-track").await;

    let query = |identity: &str, meta: bool| {
        let mut opts = json!({ "identity": identity, "default-allow": false });
        if meta {
            opts["meta"] = json!({ "policy": true });
        }
        json!({
            "@context": { "ex": "http://example.org/" },
            "opts": opts,
            "select": ["?name"],
            "where": [
                {"@id": "?d", "@type": "ex:Doc"},
                {"@id": "?d", "ex:name": "?name"}
            ]
        })
    };

    let end_record = |records: &[JsonValue]| -> JsonValue {
        records
            .iter()
            .find(|r| r["type"] == "end")
            .unwrap_or_else(|| panic!("stream must terminate with an end record: {records:?}"))
            .clone()
    };

    // An identity whose policies grant it something: enforced, and the view
    // set is not empty.
    let resp = stream_jsonld(
        &app,
        "strm-pol:main-track",
        &query("http://example.org/public-user", true),
    )
    .await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    let end = end_record(&records);
    assert_eq!(
        end["policy_enforcement"],
        json!({"enforced": true, "denies_all_data": false}),
        "end record must report enforcement; got: {end}"
    );

    // Same request without asking for policy tracking: the signal stays
    // opt-in, exactly as on the buffered path.
    let resp = stream_jsonld(
        &app,
        "strm-pol:main-track",
        &query("http://example.org/public-user", false),
    )
    .await;
    let (_status, _ct, records) = ndjson_records(resp).await;
    let end = end_record(&records);
    assert!(
        end.get("policy_enforcement").is_none(),
        "enforcement is opt-in via meta.policy; got: {end}"
    );

    // An identity with no policy class under a fail-closed default: no data
    // flake could have been returned.
    let resp = stream_jsonld(
        &app,
        "strm-pol:main-track",
        &query("http://example.org/nobody", true),
    )
    .await;
    let (_status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(
        records.iter().filter(|r| r["type"] == "row").count(),
        0,
        "fail-closed identity streams no rows"
    );
    let end = end_record(&records);
    assert_eq!(
        end["policy_enforcement"],
        json!({"enforced": true, "denies_all_data": true}),
        "end record must distinguish total denial from an empty result; got: {end}"
    );

    // Anonymous: no policy context, so no enforcement is claimed and the
    // record keeps the shape it had before this field existed.
    let anon = json!({
        "@context": { "ex": "http://example.org/" },
        "opts": { "meta": { "policy": true } },
        "select": ["?name"],
        "where": [
            {"@id": "?d", "@type": "ex:Doc"},
            {"@id": "?d", "ex:name": "?name"}
        ]
    });
    let resp = stream_jsonld(&app, "strm-pol:main-track", &anon).await;
    let (_status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(
        records.iter().filter(|r| r["type"] == "row").count(),
        3,
        "unenforced request streams every row"
    );
    let end = end_record(&records);
    assert!(
        end.get("policy_enforcement").is_none(),
        "no policy context was built, so no enforcement is claimed; got: {end}"
    );
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn create_jws(claims: &JsonValue, key: &SigningKey) -> String {
    let pubkey_b64 = URL_SAFE_NO_PAD.encode(key.verifying_key().to_bytes());
    let header = json!({"alg": "EdDSA", "jwk": {"kty": "OKP", "crv": "Ed25519", "x": pubkey_b64}});
    let header_b64 = URL_SAFE_NO_PAD.encode(header.to_string().as_bytes());
    let payload_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
    let signing_input = format!("{header_b64}.{payload_b64}");
    let sig_b64 = URL_SAFE_NO_PAD.encode(key.sign(signing_input.as_bytes()).to_bytes());
    format!("{header_b64}.{payload_b64}.{sig_b64}")
}

fn read_token(ledgers: &[&str], seed: u8) -> String {
    let key = SigningKey::from_bytes(&[seed; 32]);
    create_jws(
        &json!({
            "iss": fluree_db_credential::did_from_pubkey(&key.verifying_key().to_bytes()),
            "exp": now_secs() + 3600,
            "iat": now_secs(),
            "fluree.ledger.read.ledgers": ledgers,
            "fluree.ledger.write.ledgers": ledgers
        }),
        &key,
    )
}

async fn required_auth_state() -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        data_auth_mode: fluree_db_server::config::DataAuthMode::Required,
        data_auth_insecure_accept_any_issuer: true,
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

async fn stream_jsonld_token(
    app: &axum::Router,
    ledger: &str,
    query: &JsonValue,
    token: &str,
) -> http::Response<Body> {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/stream/query/{ledger}"))
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// A read token scoped to one ledger must not stream another via the streaming
/// endpoint — same bearer-scope enforcement as `/query` (404, no existence leak).
#[tokio::test]
async fn bearer_scope_enforced_on_stream() {
    let (_tmp, state) = required_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-scopeA:main").await;
    create_ledger(&app, "strm-scopeB:main").await;

    let tok_a = read_token(&["strm-scopeA:main"], 7);
    let tok_b = read_token(&["strm-scopeB:main"], 8);

    // Seed B with its own token.
    let seed = json!({
        "@context": { "ex": "http://example.org/" },
        "insert": { "@id": "ex:x", "ex:name": "Bee" }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/insert/strm-scopeB:main")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {tok_b}"))
                .body(Body::from(seed.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "seed B");

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });

    // Token scoped to A streaming B → 404 (out of scope).
    let resp = stream_jsonld_token(&app, "strm-scopeB:main", &query, &tok_a).await;
    assert_eq!(
        resp.status(),
        StatusCode::NOT_FOUND,
        "A-scoped token must not stream B"
    );

    // Token scoped to B streaming B → 200 + rows.
    let resp = stream_jsonld_token(&app, "strm-scopeB:main", &query, &tok_b).await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK, "B-scoped token streams B");
    assert_eq!(records.last().unwrap()["type"], "end");
    assert_eq!(records.last().unwrap()["rows"], 1);
}

/// A fuel overrun surfaces as a terminal `error` record carrying a
/// machine-readable `code`. A `max-fuel` below the 1.0 floor trips the floor
/// charge before any row, so the stream is a single error terminal (the 200 is
/// already committed when the body starts).
#[tokio::test]
async fn fuel_overrun_emits_error_code_terminal() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-fuel:main").await;
    insert_name(&app, "strm-fuel:main", "ex:x", "Xavier").await;

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "opts": { "max-fuel": 0.5 },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld(&app, "strm-fuel:main", &query).await;
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "stream is committed before execution"
    );

    let terminal = records.last().expect("a terminal record");
    assert_eq!(terminal["type"], "error");
    assert_eq!(terminal["error"]["code"], "fuel_exhausted");
}

#[tokio::test]
async fn unknown_ledger_streams_error_terminal_or_4xx() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);

    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "select": ["?name"],
        "where": { "@id": "?s", "ex:name": "?name" }
    });
    let resp = stream_jsonld(&app, "strm-nope:main", &query).await;
    // Loading a missing ledger fails before the stream commits → 4xx.
    assert!(
        resp.status().is_client_error() || resp.status().is_server_error(),
        "missing ledger should not 200, got {}",
        resp.status()
    );
}

/// The streaming endpoint shares `ledger_scoped_sparql_dataset_spec` with
/// `/query`, so it inherits the SPARQL §13.2 dataset semantics — and must
/// surface the same advisory header on the one shape whose answer changed
/// (azure-chat#50). Pre-fix this streamed 4 rows for the `GRAPH ?g` query
/// (the ledger alias was a second named-graph key) and 1 row for the
/// non-GRAPH query (the injected default graph).
#[tokio::test]
async fn sparql_from_named_dataset_semantics_stream() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-dsem:main").await;

    let trig = "@prefix ex: <http://ex.org/> .\n\
                ex:d1 ex:name \"D\" .\n\
                <http://ex.org/g1> {\n\
                  ex:s1 ex:name \"A\" .\n\
                  ex:s2 ex:name \"B\" .\n\
                }\n";
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/upsert/strm-dsem:main")
                .header("content-type", "application/trig")
                .body(Body::from(trig))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "trig upsert");

    // GRAPH ?g over the one declared graph: one row per triple, no warning.
    let resp = stream_sparql(
        &app,
        "strm-dsem:main",
        "PREFIX ex: <http://ex.org/>\n\
         SELECT ?g ?n FROM NAMED <http://ex.org/g1> WHERE { GRAPH ?g { ?s ex:name ?n } }",
        None,
    )
    .await;
    assert!(resp.headers().get("x-fdb-warning").is_none());
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 2);

    // FROM NAMED with no FROM: empty default graph, and say so on the wire.
    let resp = stream_sparql(
        &app,
        "strm-dsem:main",
        "PREFIX ex: <http://ex.org/>\n\
         SELECT ?n FROM NAMED <http://ex.org/g1> WHERE { ?s ex:name ?n }",
        None,
    )
    .await;
    let warning = resp
        .headers()
        .get("x-fdb-warning")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .expect("streaming path must warn too");
    assert!(warning.contains("FROM NAMED"), "{warning}");
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 0);
}

/// The streaming endpoints share the dataset-clause semantics of `/query` for
/// JSON-LD too: a `fromNamed`-only body keeps its empty default graph on both
/// the ledger-scoped and connection-scoped forms, and carries the advisory
/// header. Pre-branch both streamed the ledger's default-graph row instead.
#[tokio::test]
async fn jsonld_from_named_dataset_semantics_stream() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-jdsem:main").await;

    let trig = "@prefix ex: <http://ex.org/> .\n\
                ex:d1 ex:name \"D\" .\n\
                <http://ex.org/g1> {\n\
                  ex:s1 ex:name \"A\" .\n\
                }\n";
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/upsert/strm-jdsem:main")
                .header("content-type", "application/trig")
                .body(Body::from(trig))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "trig upsert");

    let body = json!({
        "@context": {"ex": "http://ex.org/"},
        "fromNamed": {"g1": {"@id": "strm-jdsem:main", "@graph": "http://ex.org/g1"}},
        "select": ["?n"],
        "where": {"@id": "?s", "ex:name": "?n"}
    });

    // Ledger-scoped streaming form.
    let resp = stream_jsonld(&app, "strm-jdsem:main", &body).await;
    let warning = resp
        .headers()
        .get("x-fdb-warning")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .expect("ledger-scoped streaming must warn");
    assert!(warning.contains("fromNamed"), "{warning}");
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        records.iter().filter(|r| r["type"] == "row").count(),
        0,
        "empty default graph streams no rows"
    );

    // Connection-scoped streaming form (no path ledger).
    let resp = stream_jsonld_connection(&app, &body).await;
    let warning = resp
        .headers()
        .get("x-fdb-warning")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .expect("connection streaming must warn too");
    assert!(warning.contains("fromNamed"), "{warning}");
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 0);

    // The named half still streams, and draws no warning.
    let graph_body = json!({
        "@context": {"ex": "http://ex.org/"},
        "fromNamed": {"g1": {"@id": "strm-jdsem:main", "@graph": "http://ex.org/g1"}},
        "select": ["?n"],
        "where": [["graph", "g1", {"@id": "?s", "ex:name": "?n"}]]
    });
    let resp = stream_jsonld(&app, "strm-jdsem:main", &graph_body).await;
    assert!(resp.headers().get("x-fdb-warning").is_none());
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 1);
}

/// PR #1631 review (stream_query.rs:115): the connection-scoped SPARQL
/// streaming surface computed no advisory, so `FROM NAMED` with no `FROM`
/// warned on `/v1/fluree/query` and on the ledger-scoped streaming route but
/// was silent here — the surface where a caller is least likely to notice that
/// a 200 carried fewer rows than they expected. All four SPARQL surfaces warn.
#[tokio::test]
async fn connection_sparql_from_named_only_warns_on_stream() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    create_ledger(&app, "strm-cwarn:main").await;

    let trig = "@prefix ex: <http://ex.org/> .\n\
                ex:d1 ex:name \"D\" .\n\
                <http://ex.org/g1> {\n\
                  ex:s1 ex:name \"A\" .\n\
                }\n";
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/upsert/strm-cwarn:main")
                .header("content-type", "application/trig")
                .body(Body::from(trig))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "trig upsert");

    // FROM NAMED with no FROM, matching outside GRAPH: empty default graph.
    let resp = stream_sparql_connection(
        &app,
        "PREFIX ex: <http://ex.org/>\n\
         SELECT ?n FROM NAMED <strm-cwarn:main> WHERE { ?s ex:name ?n }",
        None,
    )
    .await;
    let warning = resp
        .headers()
        .get("x-fdb-warning")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .expect("connection-scoped SPARQL streaming must warn too");
    assert!(warning.contains("FROM NAMED"), "{warning}");
    // Route-neutral phrasing: on this route a clause IRI names a ledger, so the
    // advisory must not tell the caller about "the ledger's" default graph.
    assert!(
        !warning.contains("ledger's default graph"),
        "advisory must read correctly on the connection route: {warning}"
    );
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 0);

    // Everything inside GRAPH: correct, and nothing to advise about. On this
    // route a clause IRI names a LEDGER, which resolves to that ledger's
    // default graph — so `?g` binds the one declared name and yields the "D"
    // triple, not g1's contents. (Selecting a graph *within* a ledger is the
    // ledger-scoped route's job.)
    let resp = stream_sparql_connection(
        &app,
        "PREFIX ex: <http://ex.org/>\n\
         SELECT ?n FROM NAMED <strm-cwarn:main> WHERE { GRAPH ?g { ?s ex:name ?n } }",
        None,
    )
    .await;
    assert!(resp.headers().get("x-fdb-warning").is_none());
    let (status, _ct, records) = ndjson_records(resp).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(records.iter().filter(|r| r["type"] == "row").count(), 1);
}

/// A reasoning run its budget capped says so in the stream's `end` record, as
/// a tracked buffered response does: the rows streamed may be missing
/// entailments, and nothing else in the stream says so. Without the budget
/// the run says `capped: false`. In SPARQL and JSON-LD. A caller under a
/// non-root view policy gets the block #2466 trims for it.
#[tokio::test]
async fn stream_end_record_reports_the_reasoning_outcome() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    let ledger = "strm-reason:main";
    create_ledger(&app, ledger).await;
    // Three of the four earn enough for the stored rule: a budget of one fact
    // caps the run.
    let data = r#"
        @prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        ex:p0 ex:name "P0" ; ex:salary 150000 .
        ex:p1 ex:name "P1" ; ex:salary 250000 .
        ex:p2 ex:name "P2" ; ex:salary 300000 .
        ex:p3 ex:name "P3" ; ex:salary 400000 .
        ex:highEarnerRule f:rule """PREFIX ex: <http://example.org/>
            CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }"""^^f:sparql .
    "#;
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/upsert/{ledger}"))
                .header("content-type", "text/turtle")
                .body(Body::from(data))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "seed");

    let end_record = |records: &[JsonValue]| -> JsonValue {
        records
            .iter()
            .find(|r| r["type"] == "end")
            .unwrap_or_else(|| panic!("stream must terminate with an end record: {records:?}"))
            .clone()
    };
    let jsonld = |opts: JsonValue, budget: bool| {
        let mut query = json!({
            "@context": { "ex": "http://example.org/" },
            "select": ["?n"],
            "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
            "reasoning": "datalog",
            "opts": opts
        });
        if budget {
            query["reasoningBudget"] = json!({"maxFacts": 1});
        }
        query
    };

    for budget in [true, false] {
        let pragma = if budget {
            "# PRAGMA reasoning-max-facts: 1\n"
        } else {
            ""
        };
        let sparql = format!(
            "# PRAGMA reasoning: datalog\n{pragma}PREFIX ex: <http://example.org/>\n\
             SELECT ?n WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}"
        );
        let (status, _ct, records) =
            ndjson_records(stream_sparql(&app, ledger, &sparql, None).await).await;
        assert_eq!(status, StatusCode::OK, "{records:?}");
        let end = end_record(&records);
        assert_eq!(end["reasoning"]["capped"], budget, "sparql: {end}");

        let (status, _ct, records) =
            ndjson_records(stream_jsonld(&app, ledger, &jsonld(json!({}), budget)).await).await;
        assert_eq!(status, StatusCode::OK, "{records:?}");
        let end = end_record(&records);
        assert_eq!(end["reasoning"]["capped"], budget, "jsonld: {end}");
        if !budget {
            assert_eq!(end["rows"], 3, "the complete run derives all three: {end}");
            assert!(end["reasoning"].get("derived_facts").is_some(), "{end}");
        }
    }

    // Restricted to names: the block names no rules and counts nothing.
    let restricted = json!({
        "policy": [{
            "@id": "ex:readNames",
            "f:onProperty": [{"@id": "http://example.org/name"}],
            "f:action": "f:view",
            "f:allow": true
        }],
        "default-allow": false
    });
    let (status, _ct, records) =
        ndjson_records(stream_jsonld(&app, ledger, &jsonld(restricted, false)).await).await;
    assert_eq!(status, StatusCode::OK, "{records:?}");
    let end = end_record(&records);
    let mut keys: Vec<&str> = end["reasoning"]
        .as_object()
        .unwrap_or_else(|| panic!("a reasoning block: {end}"))
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["capped", "data", "duration_ms", "rule_set"],
        "nothing else is shown: {end}"
    );
}

/// A streamed query a persisted reasoning index answers names the index in
/// its `end` record's `reasoning` block, as the tracked buffered response
/// does, with the rules the generation was computed with: the rows came from
/// a generation computed at its `basisT`, not from reasoning at query time.
/// Under a view policy the block is the one the buffered response gives that
/// caller: the basis, without the index's id. `strict` freshness makes the
/// index the only way to answer. The ledger route's plain lane (SPARQL and
/// JSON-LD) and its policy lane, and the connection route, each plan the
/// index their own way (one view, or a dataset over it).
#[tokio::test]
async fn stream_end_record_names_the_reasoning_index() {
    let (_tmp, state) = test_state().await;
    let app = build_router(state);
    let ledger = "strm-index:main";
    create_ledger(&app, ledger).await;
    let data = r#"
        @prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        ex:p0 ex:name "P0" ; ex:salary 150000 .
        ex:p1 ex:name "P1" ; ex:salary 250000 .
        ex:p2 ex:name "P2" ; ex:salary 300000 .
        ex:p3 ex:name "P3" ; ex:salary 400000 .
        ex:highEarnerRule f:rule """PREFIX ex: <http://example.org/>
            CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }"""^^f:sparql .
    "#;
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/upsert/{ledger}"))
                .header("content-type", "text/turtle")
                .body(Body::from(data))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "seed");

    let post = |uri: String, body: JsonValue| {
        let app = app.clone();
        async move {
            let resp = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = resp.status();
            let bytes = resp.into_body().collect().await.expect("body").to_bytes();
            (
                status,
                serde_json::from_slice::<JsonValue>(&bytes).unwrap_or(JsonValue::Null),
            )
        }
    };
    let (status, registered) = post(
        "/v1/fluree/reasoning-indexes/register".to_string(),
        json!({"ledger": ledger, "program": {"reasoning": "datalog"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{registered}");
    let (status, refreshed) = post(
        "/v1/fluree/reasoning-indexes/refresh".to_string(),
        json!({"ledger": ledger}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{refreshed}");
    assert_eq!(
        refreshed["results"][0]["outcome"], "published",
        "{refreshed}"
    );

    let jsonld = |opts: JsonValue| {
        json!({
            "@context": { "ex": "http://example.org/" },
            "select": ["?n"],
            "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
            "reasoning": "datalog",
            "reasoningFreshness": "strict",
            "opts": opts
        })
    };
    // What the tracked buffered response says.
    let (status, buffered) = post(
        format!("/v1/fluree/query/{ledger}"),
        jsonld(json!({"meta": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{buffered}");
    let reasoning = buffered["reasoning"].clone();
    assert_eq!(
        reasoning["index"]["indexId"], registered["indexId"],
        "{buffered}"
    );
    // The rules it was computed with: the one stored rule.
    assert_eq!(
        reasoning["rules"].as_array().map(Vec::len),
        Some(1),
        "{buffered}"
    );

    let sparql = "# PRAGMA reasoning: datalog\n# PRAGMA reasoning-freshness: strict\n\
                  PREFIX ex: <http://example.org/>\n\
                  SELECT ?n WHERE { ?p a ex:HighEarner ; ex:name ?n }";
    // A non-root policy that hides nothing the query reads.
    let policy = json!([{
        "@id": "ex:hideSecrets",
        "f:onProperty": [{"@id": "http://example.org/secret"}],
        "f:action": "f:view",
        "f:allow": false
    }]);
    let restricted = jsonld(json!({"policy": policy, "default-allow": true}));
    let (status, buffered) = post(
        format!("/v1/fluree/query/{ledger}"),
        jsonld(json!({"policy": policy, "default-allow": true, "meta": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{buffered}");
    let restricted_reasoning = buffered["reasoning"].clone();
    assert_eq!(
        restricted_reasoning["index"]["basisT"], reasoning["index"]["basisT"],
        "{buffered}"
    );
    assert!(
        restricted_reasoning["index"].get("indexId").is_none(),
        "{buffered}"
    );
    let mut connection = jsonld(json!({}));
    connection["from"] = json!(ledger);
    for (lane, resp, expected) in [
        (
            "ledger, SPARQL",
            stream_sparql(&app, ledger, sparql, None).await,
            &reasoning,
        ),
        (
            "ledger, JSON-LD",
            stream_jsonld(&app, ledger, &jsonld(json!({}))).await,
            &reasoning,
        ),
        (
            "ledger, JSON-LD under a policy",
            stream_jsonld(&app, ledger, &restricted).await,
            &restricted_reasoning,
        ),
        (
            "connection, JSON-LD",
            stream_jsonld_connection(&app, &connection).await,
            &reasoning,
        ),
    ] {
        let (status, _ct, records) = ndjson_records(resp).await;
        assert_eq!(status, StatusCode::OK, "{lane}: {records:?}");
        let end = records
            .iter()
            .find(|r| r["type"] == "end")
            .unwrap_or_else(|| panic!("{lane}: an end record: {records:?}"));
        assert_eq!(end["rows"], 3, "{lane}: {end}");
        assert_eq!(&end["reasoning"], expected, "{lane}: {end}");
    }
}
