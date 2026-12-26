//! An API graph source over HTTP: `POST /api/map`, then queries through the
//! query route, against a fake API.
#![cfg(feature = "http")]

use axum::body::Body;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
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
    server_with(ServerConfig::default()).await
}

async fn server_with(config: ServerConfig) -> (TempDir, Arc<AppState>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        ..config
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    (tmp, state)
}

async fn post(state: &Arc<AppState>, uri: &str, kind: &str, body: String) -> (StatusCode, String) {
    post_with(state, uri, kind, &[], body).await
}

async fn post_with(
    state: &Arc<AppState>,
    uri: &str,
    kind: &str,
    headers: &[(&str, &str)],
    body: String,
) -> (StatusCode, String) {
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("/v1/fluree/{uri}"))
        .header("content-type", kind)
        .header("accept", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body)).unwrap();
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
/// A source attached to a graph by its config is read by every route that queries the
/// graph, and the errors have the statuses of any other.
#[tokio::test]
async fn an_attached_source_is_read_over_http() {
    let api = MockServer::start().await;
    Mock::given(path("/payees/1"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"status": "ACTIVE"}"#))
        .mount(&api)
        .await;
    Mock::given(path("/payees/3"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&api)
        .await;
    let (_tmp, state) = server().await;
    let (json, sparql) = ("application/json", "application/sparql-query");
    let ledger = json!({"ledger": "payments:main"});
    let (status, body) = post(&state, "create", json, ledger.to_string()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let mut source = map_body(&api.uri());
    // What is live is live for a class.
    source["mappings"]["payees"]["node"]["@type"] = json!("ex:Payee");
    let (status, body) = post(&state, "api/map", json, source.to_string()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let data = "@prefix ex: <http://ex/> . @prefix f: <https://ns.flur.ee/db#> .
        <http://ex/payee/1> a ex:Payee ; ex:name \"Ada\" ; ex:status \"OLD\" .
        <http://ex/payee/3> a ex:Payee ; ex:name \"Cy\" ; ex:status \"OLD\" .
        GRAPH <urn:fluree:payments:main#config> {
            <urn:cfg> a f:LedgerConfig ; f:liveDefaults [ f:liveSource [ f:apiSource <payee-api:main> ] ] .
        }";
    let uri = "insert/payments:main";
    let (status, body) = post(&state, uri, "application/trig", data.into()).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let of = |from: &str, name: &str| {
        format!(
            "PREFIX ex: <http://ex/> SELECT ?status {from}
             WHERE {{ ?payee a ex:Payee ; ex:name \"{name}\" ; ex:status ?status }}"
        )
    };
    let node = |name: &str| {
        let query = json!({
            "@context": {"ex": "http://ex/"}, "from": "payments:main",
            "select": {"?p": ["ex:name", "ex:status"]},
            "where": {"@id": "?p", "@type": "ex:Payee", "ex:name": name},
        });
        query.to_string()
    };
    let (from, scoped) = ("FROM <payments:main>", "query/payments:main");
    for (uri, kind, headers, live, failing) in [
        ("query", sparql, &[][..], of(from, "Ada"), of(from, "Cy")),
        (scoped, sparql, &[][..], of("", "Ada"), of("", "Cy")),
        (
            scoped,
            sparql,
            &[("fluree-cache", "true")][..],
            of("", "Ada"),
            of("", "Cy"),
        ),
        ("query", json, &[][..], node("Ada"), node("Cy")),
        (scoped, json, &[][..], node("Ada"), node("Cy")),
    ] {
        let (status, body) = post_with(&state, uri, kind, headers, live).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert!(
            body.contains("ACTIVE") && !body.contains("OLD"),
            "{uri}: {body}"
        );
        let (status, body) = post_with(&state, uri, kind, headers, failing).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{uri}: {body}");
        assert!(body.contains("err:db/GraphSourceCall"), "{uri}: {body}");
    }

    // An update can replace what is stored, but not write by it.
    let update = |change: &str| {
        format!(
            "PREFIX ex: <http://ex/> DELETE {{ ?p ex:status ?s }} INSERT {{ {change} }}
             WHERE {{ ?p a ex:Payee ; ex:status ?s }}"
        )
    };
    let (uri, kind) = ("update/payments:main", "application/sparql-update");
    let (status, body) = post(&state, uri, kind, update("?p ex:was ?s")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let why = "An update reads only what the graph stores";
    assert!(body.contains(why), "{body}");
    let (status, body) = post(&state, uri, kind, update("?p ex:status \"NEW\"")).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A time that is named reads what was stored then.
    for (at, stored) in [("@t:1", "OLD"), ("@t:2", "NEW")] {
        let from = format!("FROM <payments:main{at}>");
        let requests = [
            ("query".to_string(), of(&from, "Ada")),
            (format!("query/payments:main{at}"), of("", "Ada")),
        ];
        for (uri, query) in requests {
            let (status, body) = post(&state, &uri, sparql, query).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert!(
                body.contains(stored) && !body.contains("ACTIVE"),
                "{uri}: {body}"
            );
        }
    }
}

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

/// A bearer token with these claims, and the right to do anything with data.
fn token(claims: Value) -> String {
    let key = SigningKey::from_bytes(&[7; 32]);
    let public = key.verifying_key().to_bytes();
    let mut all = json!({
        "iss": fluree_db_credential::did_from_pubkey(&public),
        "exp": std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() + 600,
        "fluree.ledger.read.all": true,
        "fluree.ledger.write.all": true,
    });
    all.as_object_mut()
        .unwrap()
        .extend(claims.as_object().unwrap().clone());
    let encode = |bytes: &[u8]| URL_SAFE_NO_PAD.encode(bytes);
    let header =
        json!({"alg": "EdDSA", "jwk": {"kty": "OKP", "crv": "Ed25519", "x": encode(&public)}});
    let signed = format!(
        "{}.{}",
        encode(header.to_string().as_bytes()),
        encode(all.to_string().as_bytes())
    );
    let signature = key.sign(signed.as_bytes()).to_bytes();
    format!("Bearer {signed}.{}", encode(&signature))
}

/// The operator names a claim for the customer's id and a header for their
/// token. Nothing else in a request can set either.
#[tokio::test]
async fn an_api_is_sent_the_session_of_whoever_asks() {
    let api = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(|request: &wiremock::Request| {
            let header = |name: &str| request.headers[name].to_str().unwrap().to_owned();
            let status = format!("{} {}", header("authorization"), header("x-customer"));
            ResponseTemplate::new(200).set_body_string(json!({ "status": status }).to_string())
        })
        .mount(&api)
        .await;
    let (_tmp, state) = server_with(ServerConfig {
        data_auth_mode: fluree_db_server::config::DataAuthMode::Optional,
        data_auth_insecure_accept_any_issuer: true,
        data_auth_session_values: vec![
            "customerId=claim:customer_id".parse().unwrap(),
            "accessToken=header:x-customer-token".parse().unwrap(),
        ],
        ..Default::default()
    })
    .await;
    let json = "application/json";
    let gateway = token(json!({}));
    let auth = [("authorization", gateway.as_str())];
    let create = json!({"ledger": "payments:main"}).to_string();
    let (status, body) = post_with(&state, "create", json, &auth, create).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let payee = json!({
        "@context": {"ex": "http://ex/"},
        "ledger": "payments:main",
        "insert": [{"@id": "http://ex/payee/1", "@type": "ex:Payee", "ex:name": "Ada"}],
    });
    let (status, body) = post_with(&state, "update", json, &auth, payee.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut map = map_body(&api.uri());
    map["headers"] = json!({});
    map["session_headers"] = json!({"Authorization": "Bearer {session.accessToken}"});
    map["mappings"]["payees"]["request"]["headers"] = json!({"X-Customer": "{session.customerId}"});
    let (status, body) = post_with(&state, "api/map", json, &auth, map.to_string()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let sparql = "PREFIX ex: <http://ex/> SELECT ?status FROM <payments:main> \
                  FROM NAMED <payee-api:main> WHERE { ?payee ex:name ?name . \
                  GRAPH <payee-api:main> { ?payee ex:status ?status } }";
    let ada = token(json!({"customer_id": 42}));
    let bo = token(json!({"customer_id": "43"}));
    for uri in ["query", "stream/query"] {
        for (who, own, want) in [
            (&ada, "ada-token", "Bearer ada-token 42"),
            (&bo, "bo-token", "Bearer bo-token 43"),
        ] {
            let headers = [("authorization", who.as_str()), ("x-customer-token", own)];
            let kind = "application/sparql-query";
            let (status, body) = post_with(&state, uri, kind, &headers, sparql.into()).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert!(body.contains(want), "{uri}: {body}");
        }
    }
    let asked = api.received_requests().await.unwrap().len();
    for (headers, missing) in [
        (vec![("x-customer-token", "t")], "session.customerId"),
        (vec![("authorization", ada.as_str())], "session.accessToken"),
        // A claim that the table does not name, and headers called like values.
        (
            vec![
                ("authorization", gateway.as_str()),
                ("x-customer-token", "t"),
                ("customer_id", "42"),
                ("customerId", "42"),
            ],
            "session.customerId",
        ),
    ] {
        let kind = "application/sparql-query";
        let (status, body) = post_with(&state, "query", kind, &headers, sparql.into()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{missing}: {body}");
        assert!(body.contains(missing), "{missing}: {body}");
    }
    assert_eq!(api.received_requests().await.unwrap().len(), asked);
}
