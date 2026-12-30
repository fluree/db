//! Ledger scopes name branches, and every spelling of an id authorizes alike.
//!
//! A token scope `mydb` means `mydb:main` (there is no whole-ledger scope),
//! routes authorize the branch they actually read, and a scope check covers
//! every ledger the request will touch — not a stand-in like the header.

use axum::body::Body;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::{Signer, SigningKey};
use fluree_db_server::{routes::build_router, AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

async fn data_auth_state() -> (TempDir, Arc<AppState>) {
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

fn now_secs() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn create_jws(claims: &JsonValue, signing_key: &SigningKey) -> String {
    let pubkey = signing_key.verifying_key().to_bytes();
    let pubkey_b64 = URL_SAFE_NO_PAD.encode(pubkey);
    let header = json!({
        "alg": "EdDSA",
        "jwk": { "kty": "OKP", "crv": "Ed25519", "x": pubkey_b64 }
    });
    let header_b64 = URL_SAFE_NO_PAD.encode(header.to_string().as_bytes());
    let payload_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
    let signing_input = format!("{header_b64}.{payload_b64}");
    let signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(signature.to_bytes());
    format!("{header_b64}.{payload_b64}.{sig_b64}")
}

async fn json_body(resp: http::Response<Body>) -> (StatusCode, JsonValue) {
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let json: JsonValue = serde_json::from_slice(&bytes).unwrap_or(JsonValue::Null);
    (status, json)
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

async fn insert_one(app: &axum::Router, ledger: &str, id: &str, name: &str, token: &str) {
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
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "insert into {ledger}");
}

fn write_scoped_token(ledgers: &[&str], secret_seed: u8) -> String {
    let signing_key = SigningKey::from_bytes(&[secret_seed; 32]);
    let claims = json!({
        "iss": fluree_db_credential::did_from_pubkey(&signing_key.verifying_key().to_bytes()),
        "exp": now_secs() + 3600,
        "iat": now_secs(),
        "fluree.ledger.read.ledgers":  ledgers,
        "fluree.ledger.write.ledgers": ledgers
    });
    create_jws(&claims, &signing_key)
}

fn read_scoped_token(ledgers: &[&str], secret_seed: u8) -> String {
    let signing_key = SigningKey::from_bytes(&[secret_seed; 32]);
    let claims = json!({
        "iss": fluree_db_credential::did_from_pubkey(&signing_key.verifying_key().to_bytes()),
        "exp": now_secs() + 3600,
        "iat": now_secs(),
        "fluree.ledger.read.ledgers": ledgers
    });
    create_jws(&claims, &signing_key)
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    headers: &[(&str, &str)],
    content_type: &str,
    body: String,
) -> (StatusCode, JsonValue) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", content_type);
    if !token.is_empty() {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    json_body(resp).await
}

async fn sparql_query(app: &axum::Router, ledger: &str, token: &str) -> StatusCode {
    send(
        app,
        "POST",
        &format!("/v1/fluree/query/{ledger}"),
        token,
        &[],
        "application/sparql-query",
        "SELECT ?s WHERE { ?s ?p ?o }".to_string(),
    )
    .await
    .0
}

/// `fluree-ledger: allowed:main@t:1` routes explain through the dataset path,
/// which explains against FROM. Authorizing only the header let a token scoped
/// to `allowed` explain `FROM <secret:main>`.
#[tokio::test]
async fn explain_authorizes_every_from_ledger_not_just_the_header() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "allowed").await;
    create_ledger(&app, "secret").await;
    let writer = write_scoped_token(&["allowed", "secret"], 51);
    insert_one(&app, "allowed:main", "ex:a", "A", &writer).await;
    insert_one(&app, "secret:main", "ex:s", "S", &writer).await;
    let reader = read_scoped_token(&["allowed"], 52);

    let explain = |from: &'static str| {
        let app = app.clone();
        let reader = reader.clone();
        async move {
            send(
                &app,
                "POST",
                "/v1/fluree/explain",
                &reader,
                &[("fluree-ledger", "allowed:main@t:1")],
                "application/sparql-query",
                format!("SELECT ?s FROM <{from}> WHERE {{ ?s ?p ?o }}"),
            )
            .await
            .0
        }
    };
    assert_eq!(explain("allowed:main@t:1").await, StatusCode::OK, "control");
    assert_eq!(explain("secret:main@t:1").await, StatusCode::NOT_FOUND);
}

/// A token scoped to `mydb:main` sees only that branch in the listing and
/// cannot preview another branch through the bare-name path.
#[tokio::test]
async fn branch_routes_authorize_the_branch_they_read() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "mydb").await;
    let writer = write_scoped_token(&["mydb"], 61);
    insert_one(&app, "mydb", "ex:a", "A", &writer).await;
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/branch")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"ledger":"mydb","branch":"secret"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "create branch: {}",
        resp.status()
    );
    let main_only = read_scoped_token(&["mydb"], 62);

    let (status, listed) = send(
        &app,
        "GET",
        "/v1/fluree/branch/mydb",
        &main_only,
        &[],
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let branches: Vec<&str> = listed
        .as_array()
        .expect("array")
        .iter()
        .map(|b| b["branch"].as_str().unwrap())
        .collect();
    assert_eq!(branches, ["main"], "listing must hide unreadable branches");

    let get = |uri: &'static str| {
        let app = app.clone();
        let token = main_only.clone();
        async move {
            send(
                &app,
                "GET",
                uri,
                &token,
                &[],
                "application/json",
                String::new(),
            )
            .await
            .0
        }
    };
    assert_eq!(
        get("/v1/fluree/merge-preview/mydb?source=secret&target=main").await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get("/v1/fluree/revert-preview/mydb?branch=secret").await,
        StatusCode::NOT_FOUND
    );
    // Control: the readable branch passes authorization and fails only on the
    // missing commit selector.
    assert_eq!(
        get("/v1/fluree/revert-preview/mydb?branch=main").await,
        StatusCode::BAD_REQUEST
    );
}

/// Every spelling of one ledger authorizes the same way, in the token and in
/// the request; a scope for another branch authorizes neither.
#[tokio::test]
async fn scope_checks_agree_across_spellings() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "spell").await;
    let writer = write_scoped_token(&["spell:main"], 71);
    insert_one(&app, "spell", "ex:a", "A", &writer).await;

    for (scope, seed) in [("spell", 72u8), ("spell:main", 73)] {
        let token = read_scoped_token(&[scope], seed);
        for path in ["spell", "spell:main"] {
            assert_eq!(
                sparql_query(&app, path, &token).await,
                StatusCode::OK,
                "scope {scope} must authorize /query/{path}"
            );
        }
    }
    let other_branch = read_scoped_token(&["spell:dev"], 74);
    assert_eq!(
        sparql_query(&app, "spell", &other_branch).await,
        StatusCode::NOT_FOUND
    );
}

/// The connection stream route read-checks every ledger a SPARQL dataset
/// names, as `/query` does.
#[tokio::test]
async fn stream_query_dataset_is_read_checked() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "open").await;
    create_ledger(&app, "shut").await;
    let writer = write_scoped_token(&["open", "shut"], 93);
    insert_one(&app, "open", "ex:a", "A", &writer).await;
    insert_one(&app, "shut", "ex:b", "B", &writer).await;
    let reader = read_scoped_token(&["open"], 94);

    let sparql = |ledger: &str| format!("SELECT ?s FROM <{ledger}:main> WHERE {{ ?s ?p ?o }}");
    for (ledger, expected) in [("open", StatusCode::OK), ("shut", StatusCode::NOT_FOUND)] {
        let (status, body) = send(
            &app,
            "POST",
            "/v1/fluree/stream/query",
            &reader,
            &[],
            "application/sparql-query",
            sparql(ledger),
        )
        .await;
        assert_eq!(status, expected, "{ledger}: {body}");
    }
}

/// `urn:fluree:` is a spelling of a ledger address, so the read check on a
/// dataset applies to the ledger it names.
#[tokio::test]
async fn urn_spelling_in_a_dataset_is_read_checked() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "open").await;
    create_ledger(&app, "shut").await;
    let writer = write_scoped_token(&["open", "shut"], 91);
    insert_one(&app, "open", "ex:a", "A", &writer).await;
    insert_one(&app, "shut", "ex:b", "B", &writer).await;
    let reader = read_scoped_token(&["open"], 92);

    let sparql =
        |ledger: &str| format!("SELECT ?s FROM <urn:fluree:{ledger}:main> WHERE {{ ?s ?p ?o }}");
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/query",
        &reader,
        &[],
        "application/sparql-query",
        sparql("open"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "control: {body}");
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/query",
        &reader,
        &[],
        "application/sparql-query",
        sparql("shut"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let jsonld = json!({
        "from": "urn:fluree:shut:main",
        "select": ["?s"],
        "where": { "@id": "?s" }
    });
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/query",
        &reader,
        &[],
        "application/json",
        jsonld.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// A token that may not read a ledger gets the same answer from the ledger's
/// JSON-LD query, stream and explain routes whatever graph the body names:
/// the read check comes before anything is looked up in the ledger.
#[tokio::test]
async fn ledger_routes_check_read_access_before_resolving_the_dataset() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "closed").await;
    let writer = write_scoped_token(&["closed"], 83);
    insert_one(&app, "closed", "ex:a", "A", &writer).await;
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/update/closed:main",
        &writer,
        &[],
        "application/sparql-update",
        "INSERT DATA { GRAPH <urn:held> { <http://example.org/b> <http://example.org/name> \"B\" } }"
            .to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "seed a named graph: {body}");
    let outsider = read_scoped_token(&["elsewhere"], 84);

    for route in ["query", "stream/query", "explain"] {
        let mut answers = Vec::new();
        for from in [
            json!("urn:held"),
            json!("urn:absent"),
            json!({ "@id": "closed:main", "graph": "txn-meta" }),
            json!({ "@id": "closed:main", "graph": "http://example.org/no-such-graph" }),
        ] {
            let body = json!({
                "select": ["?s"],
                "where": { "@id": "?s" },
                "from": from
            });
            answers.push(
                send(
                    &app,
                    "POST",
                    &format!("/v1/fluree/{route}/closed:main"),
                    &outsider,
                    &[],
                    "application/json",
                    body.to_string(),
                )
                .await,
            );
        }
        assert_eq!(
            answers[0].0,
            StatusCode::NOT_FOUND,
            "{route}: {:?}",
            answers[0]
        );
        for answer in &answers[1..] {
            assert_eq!(
                &answers[0], answer,
                "{route}: the answer must not depend on the graph named"
            );
        }
    }
}

/// Unauthenticated listing is refused when data auth is required, and a token
/// sees only the ledgers it can read.
#[tokio::test]
async fn ledgers_listing_follows_data_auth() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "listed").await;
    create_ledger(&app, "hidden").await;

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/fluree/ledgers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let token = read_scoped_token(&["listed"], 81);
    let (status, body) = send(
        &app,
        "GET",
        "/v1/fluree/ledgers",
        &token,
        &[],
        "application/json",
        String::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = body
        .as_array()
        .expect("array")
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["listed"]);
}

// ---------------------------------------------------------------------------
// MCP: issuer trust admits a token; its ledger claims decide what it reaches.
// ---------------------------------------------------------------------------

/// An MCP server without data auth; `issuer` (if any) is the MCP trusted issuer.
async fn mcp_state(issuer: Option<&str>) -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        mcp_enabled: true,
        mcp_auth_trusted_issuers: issuer.into_iter().map(str::to_string).collect(),
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

/// One JSON-RPC exchange over the streamable HTTP transport; returns the
/// response headers and the JSON message (SSE-framed or plain). An empty
/// `token` sends no Authorization header.
async fn mcp_post(
    app: &axum::Router,
    token: &str,
    session: Option<&str>,
    body: JsonValue,
) -> (http::HeaderMap, JsonValue) {
    let mut req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if !token.is_empty() {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    if let Some(s) = session {
        req = req.header("mcp-session-id", s);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&bytes);
    let json = text
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .find_map(|d| serde_json::from_str(d.trim()).ok())
        .or_else(|| serde_json::from_str(&text).ok())
        .unwrap_or(JsonValue::Null);
    (headers, json)
}

/// Call `tool` with `args` in a fresh session; returns the tool result.
async fn mcp_tool(app: &axum::Router, token: &str, tool: &str, args: JsonValue) -> JsonValue {
    let (headers, _) = mcp_post(
        app,
        token,
        None,
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"}
            }
        }),
    )
    .await;
    let session = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .expect("session id")
        .to_string();
    mcp_post(
        app,
        token,
        Some(&session),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )
    .await;
    let (_, resp) = mcp_post(
        app,
        token,
        Some(&session),
        json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": tool, "arguments": args}
        }),
    )
    .await;
    resp["result"].clone()
}

fn tool_text(result: &JsonValue) -> String {
    result["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[tokio::test]
async fn mcp_tools_authorize_the_requested_ledger() {
    let signing_key = SigningKey::from_bytes(&[91; 32]);
    let issuer = fluree_db_credential::did_from_pubkey(&signing_key.verifying_key().to_bytes());
    let (_tmp, state) = mcp_state(Some(&issuer)).await;
    let app = build_router(state);
    create_ledger(&app, "open").await;
    create_ledger(&app, "closed").await;

    // Same issuer for both tokens: only the ledger claims differ.
    let scoped = read_scoped_token(&["open"], 91);
    let unscoped = {
        let claims = json!({
            "iss": issuer, "exp": now_secs() + 3600, "iat": now_secs(), "sub": "agent"
        });
        create_jws(&claims, &signing_key)
    };

    let model = |ledger: &str| json!({"ledger": ledger});
    let query = |ledger: &str| json!({"ledger": ledger, "query": "SELECT ?s WHERE { ?s ?p ?o }"});

    let allowed = mcp_tool(&app, &scoped, "get_data_model", model("open")).await;
    assert_ne!(allowed["isError"], json!(true), "control: {allowed}");
    let allowed = mcp_tool(&app, &scoped, "sparql_query", query("open")).await;
    assert_ne!(allowed["isError"], json!(true), "control: {allowed}");

    for (token, ledger) in [(&scoped, "closed"), (&unscoped, "open")] {
        for (tool, args) in [
            ("get_data_model", model(ledger)),
            ("sparql_query", query(ledger)),
        ] {
            let denied = mcp_tool(&app, token, tool, args).await;
            assert_eq!(
                denied["isError"],
                json!(true),
                "{tool} on {ledger}: {denied}"
            );
            assert_eq!(tool_text(&denied), "Ledger not found");
        }
    }
}

/// A query's `# PRAGMA rules-from:` reads another ledger's stored rules, so
/// the tool checks that ledger as it checks `ledger`: a token scoped to
/// `open` gets "Ledger not found" for rules in `closed`, and for a ledger
/// that does not exist, while a token scoped to both runs them.
#[tokio::test]
async fn mcp_sparql_query_authorizes_its_rules_from_ledger() {
    let signing_key = SigningKey::from_bytes(&[92; 32]);
    let issuer = fluree_db_credential::did_from_pubkey(&signing_key.verifying_key().to_bytes());
    let (_tmp, state) = mcp_state(Some(&issuer)).await;
    let app = build_router(state);
    create_ledger(&app, "open").await;
    create_ledger(&app, "closed").await;
    insert_one(&app, "open", "ex:p", "P", "").await;
    let rule = json!({
        "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
        "insert": { "@id": "ex:named", "f:rule": { "@type": "@json", "@value": {
            "@context": { "ex": "http://example.org/" },
            "where": { "@id": "?s", "ex:name": "?n" },
            "insert": { "@id": "?s", "@type": "ex:Named" }
        }}}
    });
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/insert/closed",
        "",
        &[],
        "application/json",
        rule.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "store the rule: {body}");

    let query = |rules: &str| {
        json!({"ledger": "open", "query": format!(
            "# PRAGMA rules-from: {rules}\n\
             SELECT ?s WHERE {{ ?s a <http://example.org/Named> }}"
        )})
    };
    let both = read_scoped_token(&["open", "closed"], 92);
    let ran = mcp_tool(&app, &both, "sparql_query", query("closed")).await;
    assert_ne!(ran["isError"], json!(true), "control: {ran}");
    assert!(tool_text(&ran).contains("\"rowCount\":1"), "{ran}");

    let open_only = read_scoped_token(&["open"], 92);
    for rules in ["closed", "nope"] {
        let denied = mcp_tool(&app, &open_only, "sparql_query", query(rules)).await;
        assert_eq!(denied["isError"], json!(true), "{rules}: {denied}");
        assert_eq!(tool_text(&denied), "Ledger not found", "{rules}");
    }
}

/// `/mcp` on a server without data auth is as open as `/query`: no token
/// needed, every ledger reachable, and a presented token is ignored.
#[tokio::test]
async fn mcp_runs_tokenless_without_data_auth() {
    let (_tmp, state) = mcp_state(None).await;
    let app = build_router(state);
    create_ledger(&app, "a").await;
    create_ledger(&app, "b").await;

    let ignored = read_scoped_token(&["a"], 92);
    for token in ["", ignored.as_str()] {
        for ledger in ["a", "b"] {
            let model = mcp_tool(&app, token, "get_data_model", json!({"ledger": ledger})).await;
            assert_ne!(model["isError"], json!(true), "{ledger}: {model}");
            let query = json!({"ledger": ledger, "query": "SELECT ?s WHERE { ?s ?p ?o }"});
            let rows = mcp_tool(&app, token, "sparql_query", query).await;
            assert_ne!(rows["isError"], json!(true), "{ledger}: {rows}");
        }
    }
}

/// Configuring an MCP issuer turns tokens on even when data auth is off.
#[tokio::test]
async fn a_configured_mcp_issuer_requires_a_token() {
    let (_tmp, state) = mcp_state(Some("did:key:z6MkConfigured")).await;
    let app = build_router(state);
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 1, "method": "initialize",
                        "params": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": {},
                            "clientInfo": {"name": "test", "version": "0"}
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

/// A tokenless MCP request has no identity, like an anonymous `/query`, so the
/// ledger's configured policy defaults must govern both alike.
#[tokio::test]
async fn tokenless_mcp_applies_the_ledgers_policy_defaults() {
    let (_tmp, state) = mcp_state(None).await;
    let app = build_router(state);
    create_ledger(&app, "gov").await;
    insert_one(&app, "gov", "ex:alice", "Alice", "").await;

    let query = "SELECT ?s WHERE { ?s <http://example.org/name> ?o }";
    let rows = |app: axum::Router| async move {
        let result = mcp_tool(
            &app,
            "",
            "sparql_query",
            json!({"ledger": "gov", "query": query}),
        )
        .await;
        let envelope: JsonValue = serde_json::from_str(&tool_text(&result)).expect("envelope");
        envelope["rowCount"].as_u64().expect("rowCount")
    };
    assert_eq!(rows(app.clone()).await, 1, "control: unconfigured ledger");

    let config = r"@prefix f: <https://ns.flur.ee/db#> .
        GRAPH <urn:fluree:gov:main#config> {
          <urn:cfg:main> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
          <urn:cfg:policy> f:defaultAllow false .
        }";
    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/upsert/gov",
        "",
        &[],
        "application/trig",
        config.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = send(
        &app,
        "POST",
        "/v1/fluree/query/gov",
        "",
        &[],
        "application/sparql-query",
        query.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["results"]["bindings"].as_array().map(Vec::len),
        Some(0),
        "anonymous /query is denied by the defaults: {body}"
    );
    assert_eq!(
        rows(app.clone()).await,
        0,
        "tokenless MCP must be denied too"
    );

    // `get_data_model` reports the schema and counts without the policy, as
    // `GET /info` does. Pinned so that changing either is a deliberate choice
    // (#1981).
    let model = tool_text(&mcp_tool(&app, "", "get_data_model", json!({"ledger": "gov"})).await);
    assert!(model.contains("- Triples (flakes): 2"), "{model}");
}

/// A graph name that spells the address of something outside the request's
/// ledgers reads as a name nothing has: an empty graph, on every query route,
/// whether the name belongs to a graph source, to an index, or to nothing. A
/// request that reads the source is told how to name it, which is of use only
/// then.
#[cfg(feature = "iceberg")]
#[tokio::test]
async fn a_graph_name_outside_the_requests_ledgers_reads_as_an_unknown_name() {
    let signing_key = SigningKey::from_bytes(&[95; 32]);
    let issuer = fluree_db_credential::did_from_pubkey(&signing_key.verifying_key().to_bytes());
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        data_auth_mode: fluree_db_server::config::DataAuthMode::Required,
        data_auth_trusted_issuers: vec![issuer.clone()],
        mcp_enabled: true,
        mcp_auth_trusted_issuers: vec![issuer],
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    let app = build_router(state.clone());
    create_ledger(&app, "open").await;
    insert_one(
        &app,
        "open:main",
        "ex:a",
        "A",
        &write_scoped_token(&["open"], 95),
    )
    .await;
    state
        .fluree
        .create_r2rml_graph_source(
            fluree_db_api::R2rmlCreateConfig::new(
                "source",
                "https://example.invalid",
                "db.people",
                r#"@prefix rr: <http://www.w3.org/ns/r2rml#> .
                   <http://example.org/mapping#M> a rr:TriplesMap ;
                     rr:logicalTable [ rr:tableName "db.people" ] ;
                     rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
                     rr:predicateObjectMap [
                       rr:predicate <http://example.org/name> ;
                       rr:objectMap [ rr:column "name" ] ] ."#,
            )
            .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect("register graph source");
    state
        .fluree
        .publisher()
        .expect("read-write nameservice")
        .publish_graph_source(
            "index",
            "main",
            fluree_db_nameservice::GraphSourceType::Bm25,
            "{}",
            &[],
        )
        .await
        .expect("publish index record");

    let sparql = "application/sparql-query";
    let jsonld = "application/json";
    // Each query, as (label, uri, content type, body), over graph `g`.
    let requests = |g: &str| {
        let body = "?s <http://example.org/name> ?name";
        let scopes = [
            (
                "GRAPH",
                format!("SELECT ?name FROM WHERE {{ GRAPH <{g}> {{ {body} }} }}"),
            ),
            (
                "COUNT",
                format!("SELECT (COUNT(*) AS ?n) FROM WHERE {{ GRAPH <{g}> {{ {body} }} }}"),
            ),
            (
                "VALUES",
                format!(
                    "SELECT ?name FROM WHERE {{ VALUES ?g {{ <{g}> }} GRAPH ?g {{ {body} }} }}"
                ),
            ),
        ];
        let mut out = Vec::new();
        for (shape, query) in scopes {
            for route in ["query", "stream/query"] {
                let on_ledger = format!("/v1/fluree/{route}/open:main");
                out.push((
                    format!("{shape} {route} ledger"),
                    on_ledger.clone(),
                    sparql,
                    query.replace("FROM ", ""),
                ));
                out.push((
                    format!("{shape} {route} ledger, FROM"),
                    on_ledger,
                    sparql,
                    query.replace("FROM ", "FROM <open:main> "),
                ));
                out.push((
                    format!("{shape} {route} connection"),
                    format!("/v1/fluree/{route}"),
                    sparql,
                    query.replace("FROM ", "FROM <open:main> "),
                ));
            }
        }
        out.push((
            "multi-query".to_string(),
            "/v1/fluree/multi-query".to_string(),
            jsonld,
            json!({"queries": {
                "sparql": {
                    "language": "sparql",
                    "query": format!(
                        "SELECT ?name FROM <open:main> WHERE {{ GRAPH <{g}> {{ {body} }} }}"
                    ),
                },
                "jsonld": {
                    "language": "jsonld",
                    "query": {
                        "from": "open:main",
                        "select": ["?name"],
                        "where": [["graph", g, {"@id": "?s", "http://example.org/name": "?name"}]],
                    },
                },
            }})
            .to_string(),
        ));
        for route in ["query", "stream/query"] {
            let mut query = json!({
                "select": ["?name"],
                "where": [["graph", g, {"@id": "?s", "http://example.org/name": "?name"}]],
            });
            out.push((
                format!("JSON-LD {route} ledger"),
                format!("/v1/fluree/{route}/open:main"),
                jsonld,
                query.to_string(),
            ));
            query["from"] = json!("open:main");
            out.push((
                format!("JSON-LD {route} connection"),
                format!("/v1/fluree/{route}"),
                jsonld,
                query.to_string(),
            ));
        }
        out
    };
    // A response with what varies from run to run taken out.
    async fn answer(
        app: &axum::Router,
        token: &str,
        uri: &str,
        ct: &str,
        body: String,
    ) -> (StatusCode, Vec<JsonValue>) {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", ct)
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let records = String::from_utf8_lossy(&bytes)
            .lines()
            .map(|line| {
                let mut v: JsonValue = serde_json::from_str(line).unwrap_or_else(|_| json!(line));
                if let Some(obj) = v.as_object_mut() {
                    obj.remove("time");
                    obj.remove("fuel");
                }
                if let Some(JsonValue::Object(snapshot)) = v.get_mut("snapshot") {
                    snapshot.remove("asOf");
                }
                v
            })
            .filter(|v| v["type"] != json!("heartbeat"))
            .collect();
        (status, records)
    }

    let limited = read_scoped_token(&["open"], 95);
    let reads_both = read_scoped_token(&["open", "source", "index"], 95);
    let mut wrong = Vec::new();
    for name in ["source:main", "urn:fluree:source:main", "index:main"] {
        for ((label, uri, ct, body), (_, _, _, unknown)) in
            requests(name).into_iter().zip(requests("nothing:main"))
        {
            let expected = answer(&app, &limited, &uri, ct, unknown).await;
            if expected.0 != StatusCode::OK || format!("{:?}", expected.1).contains("error") {
                wrong.push(format!("{label}, unknown name: {expected:?}"));
            }
            let got = answer(&app, &limited, &uri, ct, body.clone()).await;
            if got != expected {
                wrong.push(format!("{label} <{name}>: {got:?}, expected {expected:?}"));
            }
            // A constant name is refused with its reason to a request that
            // reads what it names.
            if !label.starts_with("VALUES") || name != "index:main" {
                let told = answer(&app, &reads_both, &uri, ct, body).await;
                if !format!("{:?}", told.1).contains("raph source") {
                    wrong.push(format!("{label} <{name}>, reading both: {told:?}"));
                }
            }
        }
        let query = |g: &str| {
            json!({"ledger": "open", "query":
                format!("SELECT ?name WHERE {{ GRAPH <{g}> {{ ?s <http://example.org/name> ?name }} }}")})
        };
        let expected = mcp_tool(&app, &limited, "sparql_query", query("nothing:main")).await;
        assert_ne!(expected["isError"], json!(true), "MCP: {expected}");
        let got = mcp_tool(&app, &limited, "sparql_query", query(name)).await;
        if got != expected {
            wrong.push(format!("MCP <{name}>: {got}, expected {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
