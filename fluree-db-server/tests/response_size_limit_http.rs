//! `--max-response-bytes` over HTTP: a buffered answer that passes the limit
//! is refused with a 400 typed `err:db/ResponseTooLarge` on every route that
//! writes one (JSON-LD and SPARQL, ledger and connection routes, tracked
//! responses, TSV, a multi-query envelope); one that fits is answered
//! byte-for-byte as without the limit; the streaming endpoint is not
//! limited. A tracked response and a multi-query envelope are sent in pieces
//! and still carry their `Content-Length`.

use axum::body::Body;
use fluree_db_server::{routes::build_router, AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const LEDGER: &str = "response-size-limit:main";

const SPARQL: &str = "PREFIX ex: <http://example.org/> \
                      SELECT ?s ?n WHERE { ?s ex:name ?n } ORDER BY ?n";

async fn app(
    max_response_bytes: Option<usize>,
    multi_query_max_response_bytes: Option<usize>,
) -> (TempDir, axum::Router) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        max_response_bytes,
        ..Default::default()
    };
    if let Some(max) = multi_query_max_response_bytes {
        cfg.multi_query_max_response_bytes = max;
    }
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    let app = build_router(state);
    let (status, _, _) = send(
        &app,
        "/v1/fluree/create",
        "application/json",
        &[],
        json!({ "ledger": LEDGER }).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create ledger");
    let mut turtle = String::from("@prefix ex: <http://example.org/> .\n");
    for i in 0..100 {
        turtle.push_str(&format!("ex:s{i} ex:name \"subject number {i}\" .\n"));
    }
    let (status, _, body) = send(
        &app,
        &format!("/v1/fluree/upsert/{LEDGER}"),
        "text/turtle",
        &[],
        turtle,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    (tmp, app)
}

async fn send(
    app: &axum::Router,
    uri: &str,
    content_type: &str,
    headers: &[(&str, &str)],
    body: String,
) -> (StatusCode, http::HeaderMap, Vec<u8>) {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", content_type);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, headers, bytes)
}

fn jsonld() -> String {
    json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s", "?n"],
        "where": {"@id": "?s", "ex:name": "?n"},
        "orderBy": "?n"
    })
    .to_string()
}

fn connection_sparql() -> String {
    SPARQL.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1)
}

/// A request: what it is, its URI, content type, headers and body.
type TestRequest = (
    &'static str,
    String,
    &'static str,
    Vec<(&'static str, &'static str)>,
    String,
);

/// The requests the limit covers.
fn requests() -> Vec<TestRequest> {
    let ledger_uri = format!("/v1/fluree/query/{LEDGER}");
    vec![
        (
            "ledger jsonld",
            ledger_uri.clone(),
            "application/json",
            vec![],
            jsonld(),
        ),
        (
            "ledger sparql",
            ledger_uri.clone(),
            "application/sparql-query",
            vec![],
            SPARQL.to_string(),
        ),
        (
            "ledger sparql tracked",
            ledger_uri.clone(),
            "application/sparql-query",
            vec![("fluree-track-fuel", "true")],
            SPARQL.to_string(),
        ),
        (
            "ledger sparql tsv",
            ledger_uri.clone(),
            "application/sparql-query",
            vec![("accept", "text/tab-separated-values")],
            SPARQL.to_string(),
        ),
        (
            "ledger sparql agent json",
            ledger_uri,
            "application/sparql-query",
            vec![("accept", "application/vnd.fluree.agent+json")],
            SPARQL.to_string(),
        ),
        (
            "connection sparql",
            "/v1/fluree/query".to_string(),
            "application/sparql-query",
            vec![],
            connection_sparql(),
        ),
        (
            "connection sparql tracked",
            "/v1/fluree/query".to_string(),
            "application/sparql-query",
            vec![("fluree-track-meta", "true")],
            connection_sparql(),
        ),
    ]
}

#[tokio::test]
async fn answers_past_the_limit_are_refused_and_answers_within_it_are_unchanged() {
    let (_tmp, unlimited) = app(None, None).await;
    for (what, uri, ct, headers, body) in requests() {
        let (status, resp_headers, full) = send(&unlimited, &uri, ct, &headers, body.clone()).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{what}: {}",
            String::from_utf8_lossy(&full)
        );
        let length = resp_headers
            .get("content-length")
            .unwrap_or_else(|| panic!("{what}: a buffered answer has a Content-Length"));
        assert_eq!(length.to_str().unwrap(), full.len().to_string(), "{what}");
        if what.ends_with("tracked") {
            let doc: JsonValue = serde_json::from_slice(&full).unwrap();
            assert!(
                doc["result"].is_object() && doc["fuel"].is_number(),
                "{what}: {doc}"
            );
        }

        // Room for exactly this answer. A tracked one carries the time it
        // took, and an agent JSON one the time it was written, so leave
        // those a little room and do not compare their bytes.
        let room = if what.ends_with("tracked") || what.contains("agent") {
            16
        } else {
            0
        };
        let (_tmp, fits) = app(Some(full.len() + room), None).await;
        let (status, _, again) = send(&fits, &uri, ct, &headers, body.clone()).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{what}: {}",
            String::from_utf8_lossy(&again)
        );
        if room == 0 {
            assert_eq!(again, full, "{what}: unchanged under the limit");
        }

        let (_tmp, tight) = app(Some(full.len() / 2), None).await;
        let (status, _, err) = send(&tight, &uri, ct, &headers, body).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{what}: {}",
            String::from_utf8_lossy(&err)
        );
        let err: JsonValue = serde_json::from_slice(&err).unwrap();
        assert_eq!(err["@type"], "err:db/ResponseTooLarge", "{what}: {err}");
        assert!(
            err["error"]
                .as_str()
                .unwrap()
                .contains("streaming query endpoint"),
            "{what}: {err}"
        );
    }
}

#[tokio::test]
async fn the_streaming_endpoint_is_not_limited() {
    let (_tmp, app) = app(Some(64), None).await;
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/fluree/stream/query/{LEDGER}"))
                .header("content-type", "application/sparql-query")
                .body(Body::from(SPARQL))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.len() > 64, "streamed past the buffered limit");
    assert!(!String::from_utf8_lossy(&body).contains("ResponseTooLarge"));
}

fn envelope(aliases: &[&str]) -> String {
    let mut queries = serde_json::Map::new();
    for alias in aliases {
        queries.insert(
            (*alias).to_string(),
            json!({"language": "sparql", "query": connection_sparql()}),
        );
    }
    json!({ "queries": queries }).to_string()
}

#[tokio::test]
async fn multi_query_envelopes_are_held_to_their_limit() {
    let (_tmp, unlimited) = app(None, None).await;
    let (status, headers, one) = send(
        &unlimited,
        "/v1/fluree/multi-query",
        "application/json",
        &[],
        envelope(&["a"]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&one));
    assert_eq!(
        headers.get("content-length").unwrap().to_str().unwrap(),
        one.len().to_string()
    );
    let doc: JsonValue = serde_json::from_slice(&one).unwrap();
    let result_len = serde_json::to_string(&doc["results"]["a"]).unwrap().len();

    // Each result fits, the two together do not: a 400, not the 500 it was.
    let (_tmp, tight) = app(None, Some(result_len + result_len / 2)).await;
    let (status, _, err) = send(
        &tight,
        "/v1/fluree/multi-query",
        "application/json",
        &[],
        envelope(&["a", "b"]),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&err)
    );
    let err: JsonValue = serde_json::from_slice(&err).unwrap();
    assert_eq!(err["@type"], "err:db/ResponseTooLarge", "{err}");

    // `--max-response-bytes` applies to an envelope when it is the tighter:
    // a result past it on its own is reported in `errors`.
    let (_tmp, general) = app(Some(result_len - 1), None).await;
    let (status, _, body) = send(
        &general,
        "/v1/fluree/multi-query",
        "application/json",
        &[],
        envelope(&["a"]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let doc: JsonValue = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["errors"]["a"]["code"], "response_too_large", "{doc}");
}

/// On a socket, a response sent in pieces is framed by its `Content-Length`,
/// not chunked, and its pieces are the whole document; a connection carries
/// more than one of them.
#[tokio::test]
async fn piecewise_responses_are_framed_by_their_length() {
    let (_tmp, app) = app(None, None).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let client = reqwest::Client::new();
    let tracked = || {
        client
            .post(format!("{base}/v1/fluree/query/{LEDGER}"))
            .header("content-type", "application/sparql-query")
            .header("fluree-track-fuel", "true")
            .body(SPARQL)
    };
    let multi = || {
        client
            .post(format!("{base}/v1/fluree/multi-query"))
            .header("content-type", "application/json")
            .body(envelope(&["a", "b"]))
    };
    for (what, request) in [
        ("tracked", tracked()),
        ("multi", multi()),
        ("tracked again", tracked()),
        ("multi again", multi()),
    ] {
        let response = request.send().await.expect(what);
        assert_eq!(response.status(), 200, "{what}");
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/json",
            "{what}"
        );
        assert!(
            response.headers().get("transfer-encoding").is_none(),
            "{what}: framed by its length"
        );
        let length: usize = response
            .headers()
            .get("content-length")
            .unwrap_or_else(|| panic!("{what}: Content-Length"))
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = response.bytes().await.expect(what);
        assert_eq!(body.len(), length, "{what}");
        let doc: JsonValue = serde_json::from_slice(&body).expect(what);
        let rows = |v: &JsonValue| v["results"]["bindings"].as_array().unwrap().len();
        if what.starts_with("tracked") {
            assert_eq!(rows(&doc["result"]), 100, "{what}");
        } else {
            assert_eq!(rows(&doc["results"]["a"]), 100, "{what}");
            assert_eq!(rows(&doc["results"]["b"]), 100, "{what}");
        }
    }
    server.abort();
}

/// A Cypher answer is built as a value, and its text is held to the limit as
/// it is written.
#[tokio::test]
async fn cypher_answers_are_held_to_the_limit() {
    let uri = format!("/v1/fluree/query/{LEDGER}");
    let cypher = "UNWIND range(1, 200) AS n RETURN n".to_string();
    let headers = [("accept", "application/json")];
    let (_tmp, unlimited) = app(None, None).await;
    let (status, _, full) = send(
        &unlimited,
        &uri,
        "application/cypher",
        &headers,
        cypher.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&full));
    let (_tmp, fits) = app(Some(full.len()), None).await;
    let (status, _, again) =
        send(&fits, &uri, "application/cypher", &headers, cypher.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again, full);
    let (_tmp, tight) = app(Some(full.len() - 1), None).await;
    let (status, _, err) = send(&tight, &uri, "application/cypher", &headers, cypher).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err: JsonValue = serde_json::from_slice(&err).unwrap();
    assert_eq!(err["@type"], "err:db/ResponseTooLarge", "{err}");
}

/// `0` is no limit, for both settings.
#[tokio::test]
async fn zero_is_no_limit() {
    let (_tmp, zero) = app(Some(0), Some(0)).await;
    for (what, uri, ct, headers, body) in requests() {
        let (status, _, text) = send(&zero, &uri, ct, &headers, body).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{what}: {}",
            String::from_utf8_lossy(&text)
        );
    }
    let (status, _, text) = send(
        &zero,
        "/v1/fluree/multi-query",
        "application/json",
        &[],
        envelope(&["a", "b"]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&text));
    let doc: JsonValue = serde_json::from_slice(&text).unwrap();
    assert_eq!(doc["status"], "ok", "{doc}");
}
