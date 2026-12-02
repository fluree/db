//! Bearer-scope enforcement for connection-scoped **dataset** JSON-LD queries
//! (`POST /v1/fluree/query` with a multi-default-graph `from: [array]` or a
//! `fromNamed` map).
//!
//! Review finding (PR #1267): the single-query handler derived one
//! representative ledger from `from`/`fromNamed` and only scope-checked that
//! one. A `from: ["a", "b"]` union therefore let a token scoped to `a` read
//! `b` by piggy-backing it onto the dataset. These tests assert the handler
//! now rejects the whole request (404, existence-leak-avoiding) when any
//! referenced ledger is outside the token's read scope — parity with the
//! multi-query envelope path in `multi_query_auth_integration.rs`.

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

async fn post_query(app: &axum::Router, query: &JsonValue, token: &str) -> (StatusCode, JsonValue) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/query")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(query.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    json_body(resp).await
}

/// A `from: [in-scope, out-of-scope]` union must be rejected wholesale (404),
/// not silently allowed because the *first* ledger is in scope.
#[tokio::test]
async fn connection_from_array_outside_scope_returns_404() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "dca:a").await;
    create_ledger(&app, "dca:b").await;
    let write_a = write_scoped_token(&["dca:a"], 31);
    insert_one(&app, "dca:a", "ex:p", "P", &write_a).await;
    let write_b = write_scoped_token(&["dca:b"], 32);
    insert_one(&app, "dca:b", "ex:q", "Q", &write_b).await;

    // Read token scoped to dca:a ONLY. dca:a is first in `from`, so the old
    // single-ledger check passed and dca:b leaked into the union.
    let read_a_only = read_scoped_token(&["dca:a"], 33);
    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from":   ["dca:a", "dca:b"],
        "select": ["?name"],
        "where":  { "@id": "?s", "ex:name": "?name" }
    });
    let (status, _body) = post_query(&app, &query, &read_a_only).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "out-of-scope ledger in a `from` union must 404"
    );
}

/// A token scoped to BOTH union ledgers succeeds — the check rejects only
/// genuinely out-of-scope ledgers, not every multi-ledger query.
#[tokio::test]
async fn connection_from_array_inside_scope_succeeds() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "dca:c").await;
    create_ledger(&app, "dca:d").await;
    let write_c = write_scoped_token(&["dca:c"], 41);
    insert_one(&app, "dca:c", "ex:p", "P", &write_c).await;
    let write_d = write_scoped_token(&["dca:d"], 42);
    insert_one(&app, "dca:d", "ex:q", "Q", &write_d).await;

    let read_both = read_scoped_token(&["dca:c", "dca:d"], 43);
    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from":   ["dca:c", "dca:d"],
        "select": ["?name"],
        "where":  { "@id": "?s", "ex:name": "?name" }
    });
    let (status, body) = post_query(&app, &query, &read_both).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "in-scope union should succeed: {body}"
    );
}

/// Same gap via a `fromNamed` map: the out-of-scope ledger is reachable only
/// through a named-graph alias, never as the representative `from` id.
#[tokio::test]
async fn connection_from_named_outside_scope_returns_404() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "dca:e").await;
    create_ledger(&app, "dca:f").await;
    let write_e = write_scoped_token(&["dca:e"], 51);
    insert_one(&app, "dca:e", "ex:p", "P", &write_e).await;
    let write_f = write_scoped_token(&["dca:f"], 52);
    insert_one(&app, "dca:f", "ex:q", "Q", &write_f).await;

    let read_e_only = read_scoped_token(&["dca:e"], 53);
    let query = json!({
        "@context": { "ex": "http://example.org/" },
        "from":      "dca:e",
        "fromNamed": { "other": { "@id": "dca:f" } },
        "select":    ["?name"],
        "where":     ["graph", "other", { "@id": "?s", "ex:name": "?name" }]
    });
    let (status, _body) = post_query(&app, &query, &read_e_only).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "out-of-scope ledger behind a fromNamed alias must 404"
    );
}

// =============================================================================
// Ledgers a request reads beyond its dataset: `rulesFrom`
// =============================================================================

/// One request to send once per token.
struct Probe {
    what: &'static str,
    uri: &'static str,
    content_type: &'static str,
    body: String,
}

async fn send(app: &axum::Router, probe: &Probe, token: &str) -> (StatusCode, String) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(probe.uri)
                .header("content-type", probe.content_type)
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(probe.body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// `rules_ledger` named as the rules source, in every request shape that
/// carries one: a JSON-LD `rulesFrom` (top level and in `opts`), a SPARQL
/// `# PRAGMA rules-from:`, on the connection and ledger-scoped query,
/// stream and explain routes, and in multi-query aliases of both languages.
fn rules_from_probes(rules_ledger: &str) -> Vec<Probe> {
    let jsonld = |extra: JsonValue| {
        let mut query = json!({
            "@context": { "ex": "http://example.org/" },
            "select": ["?s"],
            "where": { "@id": "?s", "@type": "ex:Named" }
        });
        query
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        query
    };
    let connection = jsonld(json!({ "from": "dca:pa", "rulesFrom": rules_ledger }));
    let in_opts = jsonld(json!({ "from": "dca:pa", "opts": { "rulesFrom": rules_ledger } }));
    let scoped = jsonld(json!({ "rulesFrom": rules_ledger }));
    let sparql_from = format!(
        "# PRAGMA rules-from: {rules_ledger}\n\
         PREFIX ex: <http://example.org/>\n\
         SELECT ?s FROM <dca:pa> WHERE {{ ?s a ex:Named }}"
    );
    let sparql_scoped = format!(
        "# PRAGMA rules-from: {rules_ledger}\n\
         PREFIX ex: <http://example.org/>\n\
         SELECT ?s WHERE {{ ?s a ex:Named }}"
    );
    let probe = |what, uri, content_type, body: String| Probe {
        what,
        uri,
        content_type,
        body,
    };
    let (json_ct, sparql_ct) = ("application/json", "application/sparql-query");
    vec![
        probe(
            "query, rulesFrom",
            "/v1/fluree/query",
            json_ct,
            connection.to_string(),
        ),
        probe(
            "query, opts.rulesFrom",
            "/v1/fluree/query",
            json_ct,
            in_opts.to_string(),
        ),
        probe(
            "ledger query, rulesFrom",
            "/v1/fluree/query/dca:pa",
            json_ct,
            scoped.to_string(),
        ),
        probe(
            "query, pragma",
            "/v1/fluree/query",
            sparql_ct,
            sparql_from.clone(),
        ),
        probe(
            "ledger query, pragma",
            "/v1/fluree/query/dca:pa",
            sparql_ct,
            sparql_scoped.clone(),
        ),
        probe(
            "multi-query, JSON-LD alias",
            "/v1/fluree/multi-query",
            json_ct,
            json!({ "queries": {
                "ok": { "language": "jsonld", "query": jsonld(json!({ "from": "dca:pa" })) },
                "rules": { "language": "jsonld", "query": connection.clone() }
            }})
            .to_string(),
        ),
        probe(
            "multi-query, SPARQL alias",
            "/v1/fluree/multi-query",
            json_ct,
            json!({ "queries": {
                "rules": { "language": "sparql", "query": sparql_from.clone() }
            }})
            .to_string(),
        ),
        probe(
            "stream, rulesFrom",
            "/v1/fluree/stream/query",
            json_ct,
            connection.to_string(),
        ),
        probe(
            "stream, pragma",
            "/v1/fluree/stream/query",
            sparql_ct,
            sparql_from.clone(),
        ),
        probe(
            "ledger stream, rulesFrom",
            "/v1/fluree/stream/query/dca:pa",
            json_ct,
            scoped.to_string(),
        ),
        probe(
            "ledger stream, pragma",
            "/v1/fluree/stream/query/dca:pa",
            sparql_ct,
            sparql_scoped.clone(),
        ),
        probe(
            "explain, rulesFrom",
            "/v1/fluree/explain",
            json_ct,
            connection.to_string(),
        ),
        probe(
            "explain, pragma",
            "/v1/fluree/explain",
            sparql_ct,
            sparql_from,
        ),
        probe(
            "ledger explain, rulesFrom",
            "/v1/fluree/explain/dca:pa",
            json_ct,
            scoped.to_string(),
        ),
        probe(
            "ledger explain, pragma",
            "/v1/fluree/explain/dca:pa",
            sparql_ct,
            sparql_scoped,
        ),
    ]
}

/// The rules ledger's own policy governs a `rulesFrom` read of it on every
/// surface that runs the query: a token whose scope covers `dca:pc` may not
/// run its rules while its `f:policyDefaults` deny the caller, and may run
/// those of `dca:pb`, which has no policy (the next test). Explaining a plan
/// reads no rules.
#[tokio::test]
async fn rules_from_ledger_policy_is_applied_on_every_surface() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "dca:pa").await;
    create_ledger(&app, "dca:pc").await;
    let write = write_scoped_token(&["dca:pa", "dca:pc"], 71);
    insert_one(&app, "dca:pa", "ex:p", "P", &write).await;
    let trig = r#"@prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        ex:named f:rule """PREFIX ex: <http://example.org/>
            CONSTRUCT { ?s a ex:Named } WHERE { ?s ex:name ?n }"""^^f:sparql .
        GRAPH <urn:fluree:dca:pc#config> {
            <urn:cfg:main> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
            <urn:cfg:policy> f:defaultAllow false .
        }"#;
    let stored = Probe {
        what: "store the rule and the policy",
        uri: "/v1/fluree/upsert/dca:pc",
        content_type: "application/trig",
        body: trig.to_string(),
    };
    let (status, body) = send(&app, &stored, &write).await;
    assert_eq!(status, StatusCode::OK, "{}: {body}", stored.what);

    let read = read_scoped_token(&["dca:pa", "dca:pc"], 72);
    let mut ran = 0;
    for probe in rules_from_probes("dca:pc") {
        if probe.uri.contains("/explain") {
            continue;
        }
        let (status, body) = send(&app, &probe, &read).await;
        // An alias's failure is reported in the envelope's body.
        let expected = if probe.uri.ends_with("multi-query") {
            status
        } else {
            StatusCode::BAD_REQUEST
        };
        assert_eq!(status, expected, "{}: {body}", probe.what);
        assert!(
            body.contains("rules named with rulesFrom need an unrestricted view"),
            "{}: {status} {body}",
            probe.what
        );
        ran += 1;
    }
    assert_eq!(ran, 11, "every surface that runs the query");
}

/// A token scoped to `dca:pa` must not read `dca:pb` through the rules it
/// stores, however the request names them: a `rulesFrom` ledger outside the
/// token's scope gets the 404 an out-of-scope `from` ledger gets, byte for
/// byte, and so does one that does not exist, so the answer says nothing
/// about which ledgers exist. A token scoped to both runs every probe, so
/// each 404 is the scope check's, not a malformed request's.
#[tokio::test]
async fn rules_from_ledger_is_scope_checked_on_every_surface() {
    let (_tmp, state) = data_auth_state().await;
    let app = build_router(state);
    create_ledger(&app, "dca:pa").await;
    create_ledger(&app, "dca:pb").await;
    let write_a = write_scoped_token(&["dca:pa"], 61);
    insert_one(&app, "dca:pa", "ex:p", "P", &write_a).await;
    // dca:pb stores a rule in its default graph: anything named is ex:Named.
    let write_b = write_scoped_token(&["dca:pb"], 62);
    let rule = json!({
        "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
        "insert": { "@id": "ex:named", "f:rule": { "@type": "@json", "@value": {
            "@context": { "ex": "http://example.org/" },
            "where": { "@id": "?s", "ex:name": "?n" },
            "insert": { "@id": "?s", "@type": "ex:Named" }
        }}}
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/fluree/insert/dca:pb")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {write_b}"))
                .body(Body::from(rule.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "store the rule in dca:pb");

    let read_a_only = read_scoped_token(&["dca:pa"], 63);
    let read_both = read_scoped_token(&["dca:pa", "dca:pb"], 64);

    // What an out-of-scope `from` ledger gets.
    let from_both = Probe {
        what: "from: [pa, pb]",
        uri: "/v1/fluree/query",
        content_type: "application/json",
        body: json!({
            "@context": { "ex": "http://example.org/" },
            "from": ["dca:pa", "dca:pb"],
            "select": ["?s"],
            "where": { "@id": "?s", "ex:name": "?n" }
        })
        .to_string(),
    };
    let (status, out_of_scope) = send(&app, &from_both, &read_a_only).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "{}: {out_of_scope}",
        from_both.what
    );

    // The rules run for a token that may read both.
    let (status, body) = send(&app, &rules_from_probes("dca:pb")[0], &read_both).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body.contains("ex:p"),
        "dca:pb's rule ran over dca:pa: {body}"
    );

    for rules_ledger in ["dca:pb", "dca:nope"] {
        for probe in rules_from_probes(rules_ledger) {
            let (status, body) = send(&app, &probe, &read_a_only).await;
            assert_eq!(
                (status, body.as_str()),
                (StatusCode::NOT_FOUND, out_of_scope.as_str()),
                "{} naming {rules_ledger}, with a token scoped to dca:pa",
                probe.what
            );
        }
    }
    for probe in rules_from_probes("dca:pb") {
        let (status, body) = send(&app, &probe, &read_both).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}, with a token scoped to both: {body}",
            probe.what
        );
    }
}
