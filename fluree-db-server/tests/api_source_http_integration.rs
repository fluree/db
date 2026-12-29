//! An API graph source over HTTP: `POST /api/map`, then queries through the
//! query route, against a fake API.
#![cfg(feature = "http")]

use axum::body::Body;
use fluree_db_server::routes::build_router;
use fluree_db_server::{AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;
use wiremock::matchers::{header, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn server() -> (TempDir, Arc<AppState>) {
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

async fn post(state: &Arc<AppState>, uri: &str, kind: &str, body: String) -> (StatusCode, String) {
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/fluree/{uri}"))
        .header("content-type", kind)
        .header("accept", "application/json")
        .body(Body::from(body))
        .unwrap();
    let response = build_router(state.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn map_body(base_url: &str) -> Value {
    json!({
        "name": "payee-api",
        "base_url": base_url,
        "ledger": "payments:main",
        "headers": {"X-Api-Key": "k-secret"},
        "mappings": {"payees": {
            "version": 1,
            "@context": {"ex": "http://ex/"},
            "subject": {"@type": "ex:Payee"},
            "request": {"get": "/payees/{id}"},
            "node": {"@id": "http://ex/payee/{id}", "ex:status": "$.status"}
        }},
    })
}

#[tokio::test]
async fn a_source_is_mapped_and_queried_over_http() {
    let api = MockServer::start().await;
    Mock::given(path("/payees/1"))
        .and(header("x-api-key", "k-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"status": "ACTIVE"}"#))
        .mount(&api)
        .await;
    Mock::given(path("/payees/3"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&api)
        .await;
    let (_tmp, state) = server().await;
    let json = "application/json";
    let (status, body) = post(
        &state,
        "create",
        json,
        json!({"ledger": "payments:main"}).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let payees = json!({
        "@context": {"ex": "http://ex/"},
        "ledger": "payments:main",
        "insert": [
            {"@id": "http://ex/payee/1", "@type": "ex:Payee", "ex:name": "Ada"},
            {"@id": "http://ex/payee/2", "@type": "ex:Payee", "ex:name": "Bo"},
            {"@id": "http://ex/payee/3", "@type": "ex:Payee", "ex:name": "Cy"},
        ],
    });
    let (status, body) = post(&state, "update", json, payees.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = post(&state, "api/map", json, map_body(&api.uri()).to_string()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let created: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(created["graph_source_id"], "payee-api:main");
    assert_eq!(created["mappings"][0]["name"], "payees");
    assert!(!body.contains("k-secret"), "{body}");

    let query = |filter: &str| {
        format!(
            "PREFIX ex: <http://ex/> SELECT ?name ?status FROM <payments:main> \
             FROM NAMED <payee-api:main> WHERE {{ ?payee ex:name ?name . {filter} \
             OPTIONAL {{ GRAPH <payee-api:main> {{ ?payee ex:status ?status }} }} }} ORDER BY ?name"
        )
    };
    let sparql = "application/sparql-query";
    let (status, body) = post(&state, "query", sparql, query("FILTER(?name != \"Cy\")")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows: Value = serde_json::from_str(&body).unwrap();
    let rows = rows["results"]["bindings"].as_array().unwrap().clone();
    assert_eq!(rows.len(), 2, "{body}");
    assert_eq!(rows[0]["status"]["value"], "ACTIVE");
    assert!(rows[1].get("status").is_none(), "a 404 is no value: {body}");

    // A failure of the API is not one of this server.
    let (status, body) = post(&state, "query", sparql, query("")).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert!(body.contains("err:db/GraphSourceCall"), "{body}");
    assert!(
        body.contains("GET /payees/{id}: the API answered 500"),
        "{body}"
    );

    let unbound =
        "SELECT * FROM NAMED <payee-api:main> WHERE { GRAPH <payee-api:main> { ?s ?p ?o } }";
    let (status, body) = post(&state, "query", sparql, unbound.into()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("nothing binds ?s"), "{body}");
}

/// The request chooses where a secret is sent, so it cannot name just any
/// variable of the server's.
#[tokio::test]
async fn a_request_cannot_name_an_unlisted_variable_or_an_unknown_field() {
    let (_tmp, state) = server().await;
    for (change, why) in [
        (
            json!({"headers": {"X-Api-Key": {"env_var": "PATH"}}}),
            "headers.X-Api-Key",
        ),
        (
            json!({"auth": {"type": "bearer", "token": {"env_var": "PATH"}}}),
            "auth.token",
        ),
        (json!({"leger": "payments:main"}), "leger"),
        (
            json!({"limits": {"calls_per_qurey": 5}}),
            "limits.calls_per_qurey",
        ),
        (json!({"limits": {"calls_per_query": -5}}), "limits"),
        (
            json!({"limits": {"in_flight": u64::MAX}}),
            "`in_flight` cannot be over",
        ),
        (
            json!({"base_url": "http://169.254.169.254/latest"}),
            "metadata",
        ),
    ] {
        let mut body = map_body("http://127.0.0.1:9");
        body.as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let (status, text) = post(&state, "api/map", "application/json", body.to_string()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{why}: {text}");
        assert!(text.contains(why), "{why}: {text}");
    }
}
