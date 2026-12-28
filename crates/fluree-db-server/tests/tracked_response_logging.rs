//! A tracked request whose result fits the response-size limit but whose
//! response around it (the result plus the tally) does not is refused, and
//! is reported as a failure: no `status = "success"` line, an `ERROR` line,
//! and on a request span that carries an `error_code` field,
//! `error:ResponseTooLarge`. The response used to be built after success was
//! logged, so such a request answered 400 with a success line.

use axum::body::Body;
use fluree_db_server::{routes::build_router, AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tower::ServiceExt;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

const LEDGER: &str = "tracked-response-logging:main";

/// A view policy that shows the names the queries read: with it, a SPARQL
/// request takes the ledger route's identity-scoped lane.
const READ_NAMES: &str = r#"[{"@id": "ex:readNames", "f:onProperty": [{"@id": "http://example.org/name"}], "f:action": "f:view", "f:allow": true}]"#;

/// What a request reported: success lines, `ERROR` lines, and the
/// `error_code`s recorded on spans.
#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<String>>>);

#[derive(Default)]
struct Fields {
    status: Option<String>,
    error_code: Option<String>,
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "status" => self.status = Some(value.trim_matches('"').to_string()),
            "error_code" => self.error_code = Some(value.trim_matches('"').to_string()),
            _ => {}
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Reports {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let mut reports = self.0.lock().unwrap();
        if fields.status.as_deref() == Some("success") {
            reports.push("success".to_string());
        }
        if *event.metadata().level() == tracing::Level::ERROR {
            reports.push("error".to_string());
        }
    }

    fn on_record(
        &self,
        _: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _: Context<'_, S>,
    ) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        if let Some(code) = fields.error_code {
            self.0.lock().unwrap().push(format!("span: {code}"));
        }
    }
}

impl Reports {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

async fn app(max_response_bytes: Option<usize>) -> (TempDir, axum::Router) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        max_response_bytes,
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    let app = build_router(state);
    let (status, _) = send(
        &app,
        "/v1/fluree/create",
        "application/json",
        &[],
        json!({ "ledger": LEDGER }).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let mut turtle = String::from("@prefix ex: <http://example.org/> .\n");
    for i in 0..20 {
        turtle.push_str(&format!("ex:s{i} ex:name \"subject number {i}\" .\n"));
    }
    let (status, body) = send(
        &app,
        &format!("/v1/fluree/upsert/{LEDGER}"),
        "text/turtle",
        &[],
        turtle,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    (tmp, app)
}

async fn send(
    app: &axum::Router,
    uri: &str,
    content_type: &str,
    headers: &[(&str, &str)],
    body: String,
) -> (StatusCode, String) {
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
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// A tracked request to one route.
struct Tracked {
    what: &'static str,
    uri: String,
    content_type: &'static str,
    headers: Vec<(&'static str, &'static str)>,
    body: String,
    /// Whether the span the route reports on carries an `error_code` field.
    span_has_code: bool,
}

/// Every tracked route that writes the response around the result.
fn tracked_requests() -> Vec<Tracked> {
    let sparql =
        "PREFIX ex: <http://example.org/> SELECT ?s ?n WHERE { ?s ex:name ?n } ORDER BY ?n";
    let from = sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
    let jsonld = |extra: JsonValue| {
        let mut q = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?s", "?n"],
            "where": {"@id": "?s", "ex:name": "?n"},
            "orderBy": "?n",
            "opts": {"meta": true}
        });
        for (k, v) in extra.as_object().unwrap() {
            q[k] = v.clone();
        }
        q.to_string()
    };
    let ledger = format!("/v1/fluree/query/{LEDGER}");
    vec![
        Tracked {
            what: "connection sparql",
            uri: "/v1/fluree/query".to_string(),
            content_type: "application/sparql-query",
            headers: vec![("fluree-track-meta", "true")],
            body: from.clone(),
            span_has_code: true,
        },
        Tracked {
            what: "ledger sparql",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![("fluree-track-fuel", "true")],
            body: sparql.to_string(),
            span_has_code: false,
        },
        Tracked {
            what: "ledger sparql dataset",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![("fluree-track-fuel", "true")],
            body: from,
            span_has_code: false,
        },
        Tracked {
            what: "connection jsonld",
            uri: "/v1/fluree/query".to_string(),
            content_type: "application/json",
            headers: vec![],
            body: jsonld(json!({"from": LEDGER})),
            span_has_code: false,
        },
        Tracked {
            what: "ledger jsonld",
            uri: ledger.clone(),
            content_type: "application/json",
            headers: vec![],
            body: jsonld(json!({})),
            span_has_code: false,
        },
        Tracked {
            what: "ledger jsonld dataset",
            uri: ledger.clone(),
            content_type: "application/json",
            headers: vec![],
            body: jsonld(json!({"from": [LEDGER]})),
            span_has_code: false,
        },
        Tracked {
            what: "ledger sparql identity-scoped",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![
                ("fluree-track-fuel", "true"),
                ("fluree-policy", READ_NAMES),
                ("fluree-default-allow", "false"),
            ],
            body: sparql.to_string(),
            span_has_code: false,
        },
        Tracked {
            what: "ledger jsonld history",
            uri: ledger,
            content_type: "application/json",
            headers: vec![],
            body: json!({
                "@context": {"ex": "http://example.org/"},
                "from": format!("{LEDGER}@t:1"), "to": format!("{LEDGER}@t:latest"),
                "select": ["?n"],
                "where": {"@id": "ex:s1", "ex:name": "?n"},
                "opts": {"meta": true}
            })
            .to_string(),
            span_has_code: false,
        },
    ]
}

#[tokio::test]
async fn an_over_limit_tracked_response_is_reported_as_a_failure() {
    let reports = Reports::default();
    let _guard =
        fluree_test_support::scoped_default(tracing_subscriber::registry().with(reports.clone()));

    let (_tmp, unlimited) = app(None).await;
    let mut wrong = Vec::new();
    for Tracked {
        what,
        uri,
        content_type: ct,
        headers,
        body,
        span_has_code,
    } in tracked_requests()
    {
        let (status, text) = send(&unlimited, &uri, ct, &headers, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{what}: {text}");
        let doc: JsonValue = serde_json::from_str(&text).unwrap();
        // The result's own size: room for it, not for the tally around it.
        let result_len = serde_json::to_string(&doc["result"]).unwrap().len();
        assert!(result_len < text.len(), "{what}");

        let (_tmp, tight) = app(Some(result_len)).await;
        reports.take();
        let (status, text) = send(&tight, &uri, ct, &headers, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {text}");
        let err: JsonValue = serde_json::from_str(&text).unwrap();
        assert_eq!(err["@type"], "err:db/ResponseTooLarge", "{what}: {err}");
        let reported = reports.take();
        if reported.iter().any(|r| r == "success") {
            wrong.push(format!(
                "{what}: a refused response logged success: {reported:?}"
            ));
        }
        if !reported.iter().any(|r| r == "error") {
            wrong.push(format!("{what}: the refusal is not logged: {reported:?}"));
        }
        if span_has_code && !reported.iter().any(|r| r == "span: error:ResponseTooLarge") {
            wrong.push(format!("{what}: no error code on the span: {reported:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A tracked request for a text format gets the text the untracked request
/// gets, with the tally in its headers, so the text is the whole response:
/// one byte past the limit is refused, and reported as a failure, with no
/// success line. At the limit the request succeeds and says so, only once
/// its response is built.
#[tokio::test]
async fn an_over_limit_tracked_text_answer_is_reported_as_a_failure() {
    let reports = Reports::default();
    let _guard =
        fluree_test_support::scoped_default(tracing_subscriber::registry().with(reports.clone()));

    let select =
        "PREFIX ex: <http://example.org/> SELECT ?s ?n WHERE { ?s ex:name ?n } ORDER BY ?n";
    let from = select.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
    let construct =
        "PREFIX ex: <http://example.org/> CONSTRUCT { ?s ex:name ?n } WHERE { ?s ex:name ?n }";
    let jsonld = |extra: JsonValue| {
        let mut q = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?s", "?n"],
            "where": {"@id": "?s", "ex:name": "?n"},
            "orderBy": "?n",
            "opts": {"meta": true}
        });
        for (k, v) in extra.as_object().unwrap() {
            q[k] = v.clone();
        }
        q.to_string()
    };
    let ledger = format!("/v1/fluree/query/{LEDGER}");
    let track = ("fluree-track-fuel", "true");
    // None of these routes reports on a span with an `error_code` field.
    let requests = vec![
        Tracked {
            what: "ledger sparql, CSV",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![track, ("accept", "text/csv")],
            body: select.to_string(),
            span_has_code: false,
        },
        Tracked {
            what: "ledger sparql dataset, SPARQL XML",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![track, ("accept", "application/sparql-results+xml")],
            body: from,
            span_has_code: false,
        },
        Tracked {
            what: "ledger sparql identity-scoped, Turtle",
            uri: ledger.clone(),
            content_type: "application/sparql-query",
            headers: vec![
                track,
                ("accept", "text/turtle"),
                ("fluree-policy", READ_NAMES),
                ("fluree-default-allow", "false"),
            ],
            body: construct.to_string(),
            span_has_code: false,
        },
        Tracked {
            what: "ledger jsonld, TSV",
            uri: ledger,
            content_type: "application/json",
            headers: vec![("accept", "text/tab-separated-values")],
            body: jsonld(json!({})),
            span_has_code: false,
        },
        Tracked {
            what: "connection jsonld, CSV",
            uri: "/v1/fluree/query".to_string(),
            content_type: "application/json",
            headers: vec![("accept", "text/csv")],
            body: jsonld(json!({"from": LEDGER})),
            span_has_code: false,
        },
    ];

    let (_tmp, unlimited) = app(None).await;
    let mut wrong = Vec::new();
    for Tracked {
        what,
        uri,
        content_type: ct,
        headers,
        body,
        span_has_code,
    } in requests
    {
        let (status, text) = send(&unlimited, &uri, ct, &headers, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{what}: {text}");
        assert!(!text.starts_with('{'), "{what}: a text answer: {text}");

        let (_tmp, exact) = app(Some(text.len())).await;
        reports.take();
        let (status, at_limit) = send(&exact, &uri, ct, &headers, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{what}: {at_limit}");
        assert_eq!(at_limit, text, "{what}");
        let reported = reports.take();
        if !reported.iter().any(|r| r == "success") {
            wrong.push(format!(
                "{what}: an answer at the limit logged no success: {reported:?}"
            ));
        }

        let (_tmp, tight) = app(Some(text.len() - 1)).await;
        reports.take();
        let (status, refused) = send(&tight, &uri, ct, &headers, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {refused}");
        let err: JsonValue = serde_json::from_str(&refused).unwrap();
        assert_eq!(err["@type"], "err:db/ResponseTooLarge", "{what}: {err}");
        let reported = reports.take();
        if reported.iter().any(|r| r == "success") {
            wrong.push(format!(
                "{what}: a refused answer logged success: {reported:?}"
            ));
        }
        if !reported.iter().any(|r| r == "error") {
            wrong.push(format!("{what}: the refusal is not logged: {reported:?}"));
        }
        if span_has_code && !reported.iter().any(|r| r == "span: error:ResponseTooLarge") {
            wrong.push(format!(
                "{what}: the span is not marked ResponseTooLarge: {reported:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
