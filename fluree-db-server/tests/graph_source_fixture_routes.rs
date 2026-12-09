//! Request paths that read a graph source, against the five-row local Iceberg
//! fixture, so "reads it" means its five rows rather than some answer other
//! than a not-found. Each path here once answered a graph source with no rows
//! and a 200, or with a 404.
#![cfg(feature = "iceberg")]

use axum::body::Body;
use fluree_db_api::R2rmlCreateConfig;
use fluree_db_server::routes::build_router;
use fluree_db_server::{AppState, ServerConfig, TelemetryConfig};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

const GS: &str = "fixture-people:main";
const NATIVE: &str = "fixture-crm:main";

const PEOPLE_R2RML: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .
    <http://example.org/mapping#PeopleMapping> a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "silver.people" ] ;
        rr:subjectMap [ rr:template "http://example.org/person/{id}" ; rr:class ex:Person ] ;
        rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
"#;

const SPARQL: &str = "SELECT ?name WHERE { ?s <http://example.org/name> ?name }";
const SQ: (&str, &str) = ("content-type", "application/sparql-query");
const SRJ: (&str, &str) = ("accept", "application/sparql-results+json");
const JL: (&str, &str) = ("content-type", "application/json");
const POLICY_CLASS: (&str, &str) = (
    "fluree-policy-class",
    "http://www.w3.org/2000/01/rdf-schema#Class",
);
const DEFAULT_ALLOW: (&str, &str) = ("fluree-default-allow", "true");

fn fixtures() -> String {
    format!(
        "{}/../fluree-db-api/tests/fixtures/iceberg",
        env!("CARGO_MANIFEST_DIR")
    )
}

/// A server holding the fixture's graph source and a native ledger beside it.
async fn server() -> (TempDir, Arc<AppState>) {
    // SAFETY: set before any Iceberg storage is built in this binary; no other
    // test in it reads a local table, so every reader sees this one value.
    std::env::set_var("FLUREE_ICEBERG_LOCAL_ROOTS", fixtures());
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
            R2rmlCreateConfig::new_direct(
                "fixture-people",
                format!("file://{}/silver/people", fixtures()),
                PEOPLE_R2RML,
            )
            .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect("register graph source");
    let ledger = state.fluree.create_ledger(NATIVE).await.expect("ledger");
    state
        .fluree
        .insert(
            ledger,
            &json!({"@id": "http://example.org/crm/1", "http://example.org/name": "zed"}),
        )
        .await
        .expect("insert");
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

/// The rows of a SPARQL results document or a JSON-LD result array.
fn rows(body: &str) -> Option<usize> {
    let v: Value = serde_json::from_str(body).ok()?;
    v.pointer("/results/bindings")
        .and_then(Value::as_array)
        .or_else(|| v.as_array())
        .map(Vec::len)
}

/// The row events of an NDJSON query stream.
fn streamed_rows(body: &str) -> usize {
    body.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v.get("type").and_then(Value::as_str) == Some("row"))
        .count()
}

fn name_jsonld() -> Value {
    json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?name"],
        "where": {"@id": "?s", "ex:name": "?name"},
    })
}

/// A query on a graph source's own route that names the source in its dataset
/// runs on the dataset lane, which read it without the R2RML provider and
/// answered no rows. JSON-LD's `from` is the twin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_query_on_a_graph_sources_route_reads_its_rows() {
    let (_tmp, state) = server().await;
    let route = format!("/v1/fluree/query/{GS}");
    let from = format!("SELECT ?name FROM <{GS}> WHERE {{ ?s <http://example.org/name> ?name }}");
    let mut wrong = Vec::new();
    for (label, headers) in [
        ("SPARQL FROM", vec![SQ, SRJ]),
        (
            "SPARQL FROM + policy",
            vec![SQ, SRJ, POLICY_CLASS, DEFAULT_ALLOW],
        ),
    ] {
        let (status, body) = post(&state, &route, &headers, from.clone()).await;
        if status != StatusCode::OK || rows(&body) != Some(5) {
            wrong.push(format!("{label}: {status} {body}"));
        }
    }
    let mut jsonld = name_jsonld();
    jsonld["from"] = json!(GS);
    let (status, body) = post(&state, &route, &[JL], jsonld.to_string()).await;
    if status != StatusCode::OK || rows(&body) != Some(5) {
        wrong.push(format!("JSON-LD from: {status} {body}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A graph scope naming a graph source inside a query on a native ledger's
/// route ran without the R2RML provider, so the source read as an empty graph:
/// no rows and a 200. A source outside the query's dataset is not read through
/// a graph scope; the request is refused with the remedy, with policy or
/// without, on SPARQL and JSON-LD alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_scope_naming_a_graph_source_on_a_ledger_route_is_refused() {
    let (_tmp, state) = server().await;
    let route = format!("/v1/fluree/query/{NATIVE}");
    let remedy = format!("Name it in from-named (SPARQL: FROM NAMED <{GS}>)");
    let graph =
        format!("SELECT ?name WHERE {{ GRAPH <{GS}> {{ ?s <http://example.org/name> ?name }} }}");
    let count = format!(
        "SELECT (COUNT(*) AS ?n) WHERE {{ GRAPH <{GS}> {{ ?s <http://example.org/name> ?name }} }}"
    );
    let jsonld = json!({
        "@context": {"ex": "http://example.org/"},
        "select": ["?name"],
        "where": [["graph", GS, {"@id": "?s", "ex:name": "?name"}]],
    });
    let mut governed = jsonld.clone();
    governed["opts"] = json!({
        "default-allow": true,
        "policy-class": ["http://www.w3.org/2000/01/rdf-schema#Class"],
    });
    let cases = [
        ("SPARQL GRAPH", vec![SQ, SRJ], graph.clone()),
        (
            "SPARQL GRAPH + policy",
            vec![SQ, SRJ, POLICY_CLASS, DEFAULT_ALLOW],
            graph,
        ),
        ("SPARQL COUNT in GRAPH", vec![SQ, SRJ], count),
        ("JSON-LD graph", vec![JL], jsonld.to_string()),
        (
            "JSON-LD graph + opts policy",
            vec![JL],
            governed.to_string(),
        ),
    ];
    let mut wrong = Vec::new();
    for (label, headers, body) in cases {
        let (status, answer) = post(&state, &route, &headers, body).await;
        if status != StatusCode::BAD_REQUEST || !answer.contains(&remedy) {
            wrong.push(format!("{label}: {status} {answer}"));
        }
    }
    // The ledger's own data still answers on the same route.
    let (status, answer) = post(&state, &route, &[SQ, SRJ], SPARQL.into()).await;
    if status != StatusCode::OK || rows(&answer) != Some(1) {
        wrong.push(format!("own data: {status} {answer}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The ledger streaming route resolved its id as a ledger only, so a graph
/// source answered 404 where `/query/<id>` answers its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ledger_stream_route_reads_a_graph_source() {
    let (_tmp, state) = server().await;
    let route = format!("/v1/fluree/stream/query/{GS}");
    let mut governed = name_jsonld();
    governed["opts"] = json!({
        "default-allow": true,
        "policy-class": ["http://www.w3.org/2000/01/rdf-schema#Class"],
    });
    let from = format!("SELECT ?name FROM <{GS}> WHERE {{ ?s <http://example.org/name> ?name }}");
    let mut jsonld_from = name_jsonld();
    jsonld_from["from"] = json!(GS);
    let cases = [
        ("SPARQL", vec![SQ], SPARQL.to_string()),
        (
            "SPARQL + policy",
            vec![SQ, POLICY_CLASS, DEFAULT_ALLOW],
            SPARQL.to_string(),
        ),
        ("SPARQL FROM", vec![SQ], from),
        ("JSON-LD", vec![JL], name_jsonld().to_string()),
        ("JSON-LD from", vec![JL], jsonld_from.to_string()),
        ("JSON-LD + opts policy", vec![JL], governed.to_string()),
    ];
    let mut wrong = Vec::new();
    for (label, headers, body) in cases {
        let (status, answer) = post(&state, &route, &headers, body).await;
        if status != StatusCode::OK || streamed_rows(&answer) != 5 {
            wrong.push(format!("{label}: {status} {answer}"));
        }
    }
    // A name that is neither a ledger nor a graph source keeps its not-found.
    let (status, answer) = post(
        &state,
        "/v1/fluree/stream/query/nope:main",
        &[SQ],
        SPARQL.into(),
    )
    .await;
    if status != StatusCode::NOT_FOUND {
        wrong.push(format!("missing: {status} {answer}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
