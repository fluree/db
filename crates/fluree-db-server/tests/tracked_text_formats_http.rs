//! A tracked request for a text format (CSV, TSV, SPARQL Results XML,
//! Turtle, N-Triples, RDF/XML, TriG, N-Quads) is answered with the body the
//! untracked request gets, byte for byte, and the tally in the `x-fdb-*`
//! headers, since a text format has no envelope to carry it. It was a `406`
//! (#2569), so a reasoning run its budget capped could not be told from a
//! complete one in those formats.
//!
//! Covered: the ledger route (SPARQL, its dataset lane and its
//! identity-scoped lane, and JSON-LD), the connection route (JSON-LD), the
//! SPARQL protocol `GET`, and the Graph Store `GET`, which runs its queries
//! through the ledger route with the caller's headers.

use axum::body::Body;
use fluree_db_server::{routes::build_router, AppState, ServerConfig, TelemetryConfig};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const LEDGER: &str = "tracked-text:main";
const GRAPH: &str = "http://example.org/g";

/// Four people, three of whom earn enough for the stored rule to derive
/// `ex:HighEarner` (so a budget of one fact caps the run), and a named graph
/// for the Graph Store.
const DATA: &str = r#"
@prefix ex: <http://example.org/> .
@prefix f: <https://ns.flur.ee/db#> .
ex:p0 ex:name "P0" ; ex:salary 150000 .
ex:p1 ex:name "P1" ; ex:salary 250000 .
ex:p2 ex:name "P2" ; ex:salary 300000 .
ex:p3 ex:name "P3, \"quoted\"" ; ex:salary 400000 .
ex:highEarnerRule f:rule """PREFIX ex: <http://example.org/>
    CONSTRUCT { ?p a ex:HighEarner } WHERE { ?p ex:salary ?s FILTER(?s > 200000) }"""^^f:sparql .
GRAPH <http://example.org/g> { ex:g1 ex:name "in g" . }
"#;

const PREFIX: &str = "PREFIX ex: <http://example.org/>\n";
const TRACK: (&str, &str) = ("fluree-track-meta", "true");

const CSV: &str = "text/csv";
const TSV: &str = "text/tab-separated-values";
const XML: &str = "application/sparql-results+xml";
const SPARQL: &str = "application/sparql-query";
const JSON: &str = "application/json";

async fn app() -> (TempDir, axum::Router) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ServerConfig {
        cors_enabled: false,
        indexing_enabled: false,
        storage_path: Some(tmp.path().to_path_buf()),
        ..Default::default()
    };
    let telemetry = TelemetryConfig::with_server_config(&cfg);
    let state = Arc::new(AppState::new(cfg, telemetry).await.expect("AppState::new"));
    let app = build_router(state);
    let (status, _, body) = post(
        &app,
        "/v1/fluree/create",
        JSON,
        &[],
        json!({ "ledger": LEDGER }).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{}", text(&body));
    let (status, _, body) = post(
        &app,
        &format!("/v1/fluree/upsert/{LEDGER}"),
        "application/trig",
        &[],
        DATA.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", text(&body));
    (tmp, app)
}

async fn send(app: &axum::Router, req: http::request::Builder, body: Body) -> Reply {
    let resp = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, headers, body)
}

type Reply = (StatusCode, HeaderMap, Vec<u8>);

async fn post(
    app: &axum::Router,
    uri: &str,
    content_type: &str,
    headers: &[(&str, &str)],
    body: String,
) -> Reply {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", content_type);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    send(app, req, Body::from(body)).await
}

async fn get(app: &axum::Router, uri: &str, headers: &[(&str, &str)]) -> Reply {
    let mut req = Request::builder().method("GET").uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    send(app, req, Body::empty()).await
}

fn text(body: &[u8]) -> String {
    String::from_utf8_lossy(body).into_owned()
}

fn ledger_uri() -> String {
    format!("/v1/fluree/query/{LEDGER}")
}

/// The `x-fdb-reasoning` header, parsed.
fn reasoning_header(headers: &HeaderMap) -> JsonValue {
    let value = headers
        .get("x-fdb-reasoning")
        .unwrap_or_else(|| panic!("x-fdb-reasoning in {headers:?}"))
        .to_str()
        .expect("ascii");
    serde_json::from_str(value).expect("json")
}

/// The tracked reply is the untracked one with the tally in the headers:
/// same status, same `Content-Type`, same body bytes, and `x-fdb-time` and
/// `x-fdb-fuel`, which the untracked reply does not carry.
fn assert_tracked_twin(untracked: &Reply, tracked: &Reply, what: &str) {
    assert_eq!(
        untracked.0,
        StatusCode::OK,
        "{what}: {}",
        text(&untracked.2)
    );
    assert_eq!(tracked.0, StatusCode::OK, "{what}: {}", text(&tracked.2));
    assert_eq!(
        tracked.1.get("content-type"),
        untracked.1.get("content-type"),
        "{what}"
    );
    assert_eq!(
        text(&tracked.2),
        text(&untracked.2),
        "{what}: the body is the untracked body"
    );
    assert!(!untracked.2.is_empty(), "{what}");
    for header in ["x-fdb-time", "x-fdb-fuel"] {
        assert!(tracked.1.contains_key(header), "{what}: {header}");
        assert!(
            !untracked.1.contains_key(header),
            "{what}: untracked {header}"
        );
    }
}

fn select() -> String {
    format!("{PREFIX}SELECT ?s ?n ?y WHERE {{ ?s ex:name ?n ; ex:salary ?y }} ORDER BY ?n")
}

fn construct() -> String {
    format!("{PREFIX}CONSTRUCT {{ ?s ex:earns ?y }} WHERE {{ ?s ex:salary ?y }}")
}

fn from_ledger(sparql: &str) -> String {
    sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1)
}

fn jsonld_select(opts: JsonValue) -> JsonValue {
    json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?s", "?n", "?y"],
        "where": {"@id": "?s", "ex:name": "?n", "ex:salary": "?y"},
        "orderBy": "?n",
        "opts": opts
    })
}

/// Every text format on every buffered query route that serves it untracked.
#[tokio::test]
async fn tracked_text_formats_answer_with_the_tally_in_headers() {
    let (_tmp, app) = app().await;

    // SPARQL on the ledger route: the plain lane, and the dataset lane a
    // `FROM` clause takes.
    let sparql_cases = [
        ("csv", select(), CSV),
        ("tsv", select(), TSV),
        ("sparql-xml", select(), XML),
        ("turtle", construct(), "text/turtle"),
        ("n-triples", construct(), "application/n-triples"),
        ("rdf-xml", construct(), "application/rdf+xml"),
        ("trig", construct(), "application/trig"),
        ("n-quads", construct(), "application/n-quads"),
        ("dataset sparql-xml", from_ledger(&select()), XML),
        ("dataset turtle", from_ledger(&construct()), "text/turtle"),
        (
            "dataset n-triples",
            from_ledger(&construct()),
            "application/n-triples",
        ),
    ];
    for (what, sparql, accept) in sparql_cases {
        let untracked = post(
            &app,
            &ledger_uri(),
            SPARQL,
            &[("accept", accept)],
            sparql.clone(),
        )
        .await;
        let tracked = post(
            &app,
            &ledger_uri(),
            SPARQL,
            &[("accept", accept), TRACK],
            sparql,
        )
        .await;
        assert_tracked_twin(&untracked, &tracked, &format!("ledger sparql {what}"));
    }

    // JSON-LD on the ledger and connection routes, tracked by a header or by
    // the query's own `opts.meta`.
    for accept in [CSV, TSV] {
        let untracked = post(
            &app,
            &ledger_uri(),
            JSON,
            &[("accept", accept)],
            jsonld_select(json!({})).to_string(),
        )
        .await;
        let by_header = post(
            &app,
            &ledger_uri(),
            JSON,
            &[("accept", accept), TRACK],
            jsonld_select(json!({})).to_string(),
        )
        .await;
        assert_tracked_twin(&untracked, &by_header, &format!("ledger jsonld {accept}"));
        let by_opts = post(
            &app,
            &ledger_uri(),
            JSON,
            &[("accept", accept)],
            jsonld_select(json!({"meta": true})).to_string(),
        )
        .await;
        assert_tracked_twin(
            &untracked,
            &by_opts,
            &format!("ledger jsonld opts {accept}"),
        );

        let mut connection = jsonld_select(json!({}));
        connection["from"] = json!(LEDGER);
        let untracked = post(
            &app,
            "/v1/fluree/query",
            JSON,
            &[("accept", accept)],
            connection.to_string(),
        )
        .await;
        let tracked = post(
            &app,
            "/v1/fluree/query",
            JSON,
            &[("accept", accept), TRACK],
            connection.to_string(),
        )
        .await;
        assert_tracked_twin(&untracked, &tracked, &format!("connection jsonld {accept}"));
    }
}

/// The SPARQL protocol `GET` and the Graph Store `GET` answer a tracked
/// request for a text format the same way. The Graph Store probes a named
/// graph with an `ASK` that carries the caller's headers, and read the
/// tracked response it got back as a missing boolean (a `500`).
#[tokio::test]
async fn protocol_and_graph_store_gets_answer_tracked_text() {
    let (_tmp, app) = app().await;

    let uri = format!("{}?query={}", ledger_uri(), urlencoding::encode(&select()));
    let untracked = get(&app, &uri, &[("accept", CSV)]).await;
    let tracked = get(&app, &uri, &[("accept", CSV), TRACK]).await;
    assert_tracked_twin(&untracked, &tracked, "protocol GET csv");

    for (what, uri) in [
        ("default graph", format!("/v1/fluree/data/{LEDGER}?default")),
        (
            "named graph",
            format!(
                "/v1/fluree/data/{LEDGER}?graph={}",
                urlencoding::encode(GRAPH)
            ),
        ),
    ] {
        for accept in ["text/turtle", "application/n-triples"] {
            let untracked = get(&app, &uri, &[("accept", accept)]).await;
            let tracked = get(&app, &uri, &[("accept", accept), TRACK]).await;
            assert_tracked_twin(
                &untracked,
                &tracked,
                &format!("graph store {what} {accept}"),
            );
        }
    }
}

/// A reasoning run its budget capped says `"capped": true` in the
/// `x-fdb-reasoning` header of a text answer, in both languages and on both
/// routes; the run without the budget says `false`. This is the case the
/// issue is about: a capped answer looked complete.
#[tokio::test]
async fn a_capped_run_says_so_in_the_header_of_a_text_answer() {
    let (_tmp, app) = app().await;
    let capped = |reply: &Reply, what: &str| -> bool {
        assert_eq!(reply.0, StatusCode::OK, "{what}: {}", text(&reply.2));
        reasoning_header(&reply.1)["capped"]
            .as_bool()
            .unwrap_or_else(|| panic!("{what}: capped"))
    };

    for budget in [true, false] {
        let pragma = if budget {
            "# PRAGMA reasoning: datalog\n# PRAGMA reasoning-max-facts: 1\n"
        } else {
            "# PRAGMA reasoning: datalog\n"
        };
        let select =
            format!("{pragma}{PREFIX}SELECT ?n WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}");
        let construct = format!(
            "{pragma}{PREFIX}CONSTRUCT {{ ?p a ex:HighEarner }} WHERE {{ ?p a ex:HighEarner }}"
        );
        for (what, sparql, accept) in [
            ("csv", select.clone(), CSV),
            ("tsv", select.clone(), TSV),
            ("sparql-xml", select.clone(), XML),
            ("turtle", construct.clone(), "text/turtle"),
            ("n-triples", construct.clone(), "application/n-triples"),
            ("dataset sparql-xml", from_ledger(&select), XML),
            ("dataset turtle", from_ledger(&construct), "text/turtle"),
        ] {
            let reply = post(
                &app,
                &ledger_uri(),
                SPARQL,
                &[("accept", accept), TRACK],
                sparql,
            )
            .await;
            assert_eq!(capped(&reply, what), budget, "sparql {what}");
        }

        let mut query = json!({
            "@context": {"ex": "http://example.org/"},
            "select": ["?n"],
            "where": {"@id": "?p", "@type": "ex:HighEarner", "ex:name": "?n"},
            "reasoning": "datalog",
            "opts": {"meta": true}
        });
        if budget {
            query["reasoningBudget"] = json!({"maxFacts": 1});
        }
        for accept in [CSV, TSV] {
            let reply = post(
                &app,
                &ledger_uri(),
                JSON,
                &[("accept", accept)],
                query.to_string(),
            )
            .await;
            assert_eq!(capped(&reply, accept), budget, "ledger jsonld {accept}");
            let mut connection = query.clone();
            connection["from"] = json!(LEDGER);
            let reply = post(
                &app,
                "/v1/fluree/query",
                JSON,
                &[("accept", accept)],
                connection.to_string(),
            )
            .await;
            assert_eq!(capped(&reply, accept), budget, "connection jsonld {accept}");
        }
    }
}

/// A caller under a non-root view policy gets the `x-fdb-reasoning` header
/// #2466 defines for it beside a text answer: whether the run was capped,
/// its time, the rule set's digest and the data it read, and nothing that
/// names the rules or counts the closure. The unrestricted caller's header
/// carries the counts, so the trimming is what removes them.
#[tokio::test]
async fn a_restricted_callers_reasoning_header_is_trimmed() {
    let (_tmp, app) = app().await;
    let policy = json!([{
        "@id": "ex:readNames",
        "f:onProperty": [{"@id": "http://example.org/name"}],
        "f:action": "f:view",
        "f:allow": true
    }])
    .to_string();
    let restricted = [
        ("fluree-policy", policy.as_str()),
        ("fluree-default-allow", "false"),
        TRACK,
    ];
    let select = format!(
        "# PRAGMA reasoning: datalog\n{PREFIX}SELECT ?n WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}"
    );
    let construct = format!(
        "# PRAGMA reasoning: datalog\n{PREFIX}CONSTRUCT {{ ?p ex:name ?n }} \
         WHERE {{ ?p a ex:HighEarner ; ex:name ?n }}"
    );
    // The identity-scoped lane (no dataset clause) serves graph formats; the
    // dataset lane SPARQL Results XML and graph formats.
    for (what, sparql, accept) in [
        ("turtle", construct.clone(), "text/turtle"),
        ("n-triples", construct.clone(), "application/n-triples"),
        ("dataset sparql-xml", from_ledger(&select), XML),
        ("dataset turtle", from_ledger(&construct), "text/turtle"),
    ] {
        let unrestricted = post(
            &app,
            &ledger_uri(),
            SPARQL,
            &[("accept", accept), TRACK],
            sparql.clone(),
        )
        .await;
        assert_eq!(
            unrestricted.0,
            StatusCode::OK,
            "{what}: {}",
            text(&unrestricted.2)
        );
        let root = reasoning_header(&unrestricted.1);
        assert!(root.get("derived_facts").is_some(), "{what}: {root}");

        let mut headers = vec![("accept", accept)];
        headers.extend(restricted);
        let reply = post(&app, &ledger_uri(), SPARQL, &headers, sparql).await;
        assert_eq!(reply.0, StatusCode::OK, "{what}: {}", text(&reply.2));
        let shown = reasoning_header(&reply.1);
        let mut keys: Vec<&str> = shown
            .as_object()
            .expect("an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["capped", "data", "duration_ms", "rule_set"],
            "{what}: nothing else is shown: {shown}"
        );
        assert_eq!(shown["rule_set"], root["rule_set"], "{what}");
        assert_eq!(shown["capped"], false, "{what}");
    }
}

/// The identity-scoped SPARQL lane of the ledger route answered a tracked
/// request untracked: no tally in the body or the headers. It answers with
/// the tracked response, as the other lanes do.
#[tokio::test]
async fn tracked_identity_scoped_sparql_reports_its_tally() {
    let (_tmp, app) = app().await;
    let policy = json!([{
        "@id": "ex:readNames",
        "f:onProperty": [{"@id": "http://example.org/name"}],
        "f:action": "f:view",
        "f:allow": true
    }])
    .to_string();
    let sparql = format!("{PREFIX}SELECT ?n WHERE {{ ?p ex:name ?n }} ORDER BY ?n");
    let (status, headers, body) = post(
        &app,
        &ledger_uri(),
        SPARQL,
        &[
            ("fluree-policy", policy.as_str()),
            ("fluree-default-allow", "false"),
            TRACK,
        ],
        sparql,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", text(&body));
    let body: JsonValue = serde_json::from_slice(&body).expect("json");
    assert_eq!(body["status"], 200, "{body}");
    assert!(body["fuel"].as_f64().is_some_and(|f| f >= 1.0), "{body}");
    assert_eq!(
        body["result"]["results"]["bindings"]
            .as_array()
            .map(Vec::len),
        Some(4),
        "{body}"
    );
    assert!(headers.contains_key("x-fdb-fuel"), "{headers:?}");
    assert!(
        headers.contains_key("x-fdb-policy-enforcement"),
        "{headers:?}"
    );
}

/// Tracking adds the tally; it does not change the JSON form `Accept` chose.
/// On every SPARQL lane that answers JSON, the tracked response's `result` is
/// the untracked body: SPARQL-results JSON by default, JSON-LD for
/// `Accept: application/ld+json`.
#[tokio::test]
async fn tracking_keeps_the_negotiated_json_form() {
    let (_tmp, app) = app().await;
    // A view policy that hides nothing the query reads, so the
    // identity-scoped lane answers what the others do.
    let policy = json!([{
        "@id": "ex:hideSecrets",
        "f:onProperty": [{"@id": "http://example.org/secret"}],
        "f:action": "f:view",
        "f:allow": false
    }])
    .to_string();
    let policy_headers = [
        ("fluree-policy", policy.as_str()),
        ("fluree-default-allow", "true"),
    ];
    let connection = "/v1/fluree/query".to_string();
    let lanes = [
        ("ledger", ledger_uri(), select(), Vec::new()),
        (
            "ledger dataset",
            ledger_uri(),
            from_ledger(&select()),
            Vec::new(),
        ),
        (
            "ledger identity-scoped",
            ledger_uri(),
            select(),
            policy_headers.to_vec(),
        ),
        ("connection", connection, from_ledger(&select()), Vec::new()),
    ];
    for (lane, uri, sparql, extra) in lanes {
        let mut forms = Vec::new();
        for accept in [None, Some("application/ld+json")] {
            let mut headers = extra.clone();
            headers.extend(accept.map(|a| ("accept", a)));
            let untracked = post(&app, &uri, SPARQL, &headers, sparql.clone()).await;
            assert_eq!(
                untracked.0,
                StatusCode::OK,
                "{lane}: {}",
                text(&untracked.2)
            );
            headers.push(TRACK);
            let tracked = post(&app, &uri, SPARQL, &headers, sparql.clone()).await;
            assert_eq!(tracked.0, StatusCode::OK, "{lane}: {}", text(&tracked.2));
            let untracked: JsonValue = serde_json::from_slice(&untracked.2).expect("json");
            let tracked: JsonValue = serde_json::from_slice(&tracked.2).expect("json");
            assert_eq!(
                tracked["result"], untracked,
                "{lane}, accept {accept:?}: {tracked}"
            );
            forms.push(untracked);
        }
        assert_ne!(forms[0], forms[1], "{lane}: the two forms differ");
    }
}

/// A table the formatter cannot fill (a JSON-LD graph crawl, a SPARQL `ASK`)
/// is the caller's error, tracked or not: `400`, with the formatter's reason.
/// Untracked it answered `500`. (A tracked error reports by its status, so its
/// `@type` is the generic one; the reason is the same.)
#[tokio::test]
async fn a_table_the_formatter_refuses_is_the_callers_error_tracked_or_not() {
    let (_tmp, app) = app().await;
    let crawl = |opts: JsonValue| {
        json!({
            "@context": {"ex": "http://example.org/"},
            "select": {"?s": ["*"]},
            "where": {"@id": "?s", "ex:name": "?n"},
            "opts": opts
        })
        .to_string()
    };
    let ask = format!("{PREFIX}ASK {{ ?s ex:name ?n }}");
    for (what, content_type, untracked, tracked, track_header) in [
        (
            "jsonld crawl",
            JSON,
            crawl(json!({})),
            crawl(json!({"meta": true})),
            None,
        ),
        ("sparql ask", SPARQL, ask.clone(), ask, Some(TRACK)),
    ] {
        for (accept, name) in [(CSV, "CSV"), (TSV, "TSV")] {
            let reason = format!("{name} format not supported for");
            let untracked = post(
                &app,
                &ledger_uri(),
                content_type,
                &[("accept", accept)],
                untracked.clone(),
            )
            .await;
            let mut headers = vec![("accept", accept)];
            headers.extend(track_header);
            let tracked = post(&app, &ledger_uri(), content_type, &headers, tracked.clone()).await;
            assert_eq!(
                untracked.0,
                StatusCode::BAD_REQUEST,
                "{what} {accept}: {}",
                text(&untracked.2)
            );
            assert_eq!(
                tracked.0,
                StatusCode::BAD_REQUEST,
                "{what} {accept}: {}",
                text(&tracked.2)
            );
            for (side, reply) in [("untracked", &untracked), ("tracked", &tracked)] {
                assert!(
                    text(&reply.2).contains(&reason),
                    "{what} {accept} {side}: {}",
                    text(&reply.2)
                );
            }
        }
    }
}

/// A solution-table format asked of a CONSTRUCT is still refused before the
/// query runs, tracked or not, with the same message; and the dataset lane,
/// which serves no CSV/TSV, still refuses it tracked or not.
#[tokio::test]
async fn refusals_are_the_same_tracked_or_not() {
    let (_tmp, app) = app().await;
    for (what, sparql, accept) in [
        ("construct csv", construct(), CSV),
        ("construct sparql-xml", construct(), XML),
        (
            "dataset construct sparql-xml",
            from_ledger(&construct()),
            XML,
        ),
        ("dataset csv", from_ledger(&select()), CSV),
    ] {
        let untracked = post(
            &app,
            &ledger_uri(),
            SPARQL,
            &[("accept", accept)],
            sparql.clone(),
        )
        .await;
        let tracked = post(
            &app,
            &ledger_uri(),
            SPARQL,
            &[("accept", accept), TRACK],
            sparql,
        )
        .await;
        assert_eq!(untracked.0, StatusCode::NOT_ACCEPTABLE, "{what}");
        assert_eq!(tracked.0, StatusCode::NOT_ACCEPTABLE, "{what}");
        assert_eq!(text(&tracked.2), text(&untracked.2), "{what}");
    }
}
