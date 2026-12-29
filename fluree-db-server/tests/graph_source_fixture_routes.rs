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

/// A graph source has no transactions, so its answers carry no `t`: a client
/// that pinned its next read to one would be refused. A stream over the source
/// ended with `"t": 0`. A ledger's stream still ends with its `t`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_over_a_graph_source_ends_without_a_t() {
    let (_tmp, state) = server().await;
    let end = |body: &str| {
        body.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .find(|v| v.get("type").and_then(Value::as_str) == Some("end"))
    };
    for (id, count, t) in [(GS, 5, Value::Null), (NATIVE, 1, json!(1))] {
        let from =
            format!("SELECT ?name FROM <{id}> WHERE {{ ?s <http://example.org/name> ?name }}");
        for (uri, headers, query) in [
            (
                format!("/v1/fluree/stream/query/{id}"),
                SQ,
                SPARQL.to_string(),
            ),
            (
                format!("/v1/fluree/stream/query/{id}"),
                JL,
                name_jsonld().to_string(),
            ),
            ("/v1/fluree/stream/query".to_string(), SQ, from),
        ] {
            let (status, body) = post(&state, &uri, &[headers], query).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert_eq!(streamed_rows(&body), count, "{uri}: {body}");
            let end = end(&body).unwrap_or_else(|| panic!("{uri}: no end record: {body}"));
            assert_eq!(end["t"], t, "{uri}: {end}");
        }
    }
}

/// The MCP SPARQL tool reads a graph source whose query names it in a dataset
/// clause, as its plain query does. The tool runs the query on the source's
/// view, whose dataset held the source only as its default graph, so a
/// query naming it answered `rowCount: 0` with no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_mcp_sparql_tool_reads_a_graph_source_its_query_names() {
    use fluree_db_server::mcp::tools::FlureeToolService;
    let (_tmp, state) = server().await;
    let tools = FlureeToolService::new(state.clone());
    let body = "?s <http://example.org/name> ?name";
    let queries = [
        ("plain", "rows", format!("SELECT ?name WHERE {{ {body} }}")),
        (
            "FROM",
            "rows",
            format!("SELECT ?name FROM <{GS}> WHERE {{ {body} }}"),
        ),
        (
            "FROM, urn",
            "rows",
            format!("SELECT ?name FROM <urn:fluree:{GS}> WHERE {{ {body} }}"),
        ),
        (
            "FROM + GRAPH ?g",
            "rows",
            format!("SELECT ?name FROM <{GS}> WHERE {{ GRAPH ?g {{ {body} }} }}"),
        ),
        (
            "COUNT FROM",
            "count",
            format!("SELECT (COUNT(?s) AS ?c) FROM <{GS}> WHERE {{ {body} }}"),
        ),
    ];
    let mut wrong = Vec::new();
    for (label, shape, query) in queries {
        match tools
            .execute_sparql_agent_json(GS, &query, None, None, 1 << 20)
            .await
        {
            Ok(v) if shown(shape, &v) == Some(5) => {}
            Ok(v) => wrong.push(format!("{label}: {v}")),
            Err(e) => wrong.push(format!("{label}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A dataset that names a graph source by its `urn:fluree:` address reads it
/// on the connection route, in SPARQL and JSON-LD, by that name or by the
/// source's id. The member was read by re-reading its name as a source id,
/// which that spelling is not, and the route answered a 500.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_naming_a_source_by_its_urn_reads_it() {
    let (_tmp, state) = server().await;
    let urn = format!("urn:fluree:{GS}");
    let body = "?s <http://example.org/name> ?name";
    let mut wrong = Vec::new();
    for scope in [urn.as_str(), GS] {
        let sparql =
            format!("SELECT ?name FROM NAMED <{urn}> WHERE {{ GRAPH <{scope}> {{ {body} }} }}");
        let (status, answer) = post(&state, "/v1/fluree/query", &[SQ, SRJ], sparql).await;
        if status != StatusCode::OK || rows(&answer) != Some(5) {
            wrong.push(format!("SPARQL GRAPH <{scope}>: {status} {answer}"));
        }
        let jsonld = json!({
            "@context": {"ex": "http://example.org/"},
            "from-named": [urn],
            "select": ["?name"],
            "where": [["graph", scope, {"@id": "?s", "ex:name": "?name"}]],
        });
        let (status, answer) = post(&state, "/v1/fluree/query", &[JL], jsonld.to_string()).await;
        if status != StatusCode::OK || rows(&answer) != Some(5) {
            wrong.push(format!("JSON-LD graph {scope}: {status} {answer}"));
        }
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

/// A request's label, its policy headers, and the identity the MCP tool
/// takes for them.
type RequestHeaders<'a> = (&'a str, Vec<(&'a str, &'a str)>, Option<&'a str>);

/// How much a response body shows for `shape`: rows, or the counts in its
/// rows (a SPARQL results document, a JSON-LD array, or the MCP tool's
/// `rows`) added up. `None` when the body is not a result.
fn shown(shape: &str, body: &Value) -> Option<u64> {
    let rows = body
        .pointer("/results/bindings")
        .or_else(|| body.get("rows"))
        .or(Some(body))
        .and_then(Value::as_array)?;
    if shape == "rows" {
        return Some(rows.len() as u64);
    }
    let number = |v: &Value| match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        Value::Object(o) => o.get("value").and_then(Value::as_str)?.parse().ok(),
        _ => None,
    };
    Some(
        rows.iter()
            .filter_map(|row| match row {
                Value::Object(cells) => cells
                    .get("c")
                    .or_else(|| cells.values().next_back())
                    .and_then(number),
                Value::Array(cells) => cells.last().and_then(number),
                other => number(other),
            })
            .sum(),
    )
}

/// The server's reads in the policy-source test: `?s ex:name ?n` as rows or a
/// count, in SPARQL and JSON-LD, inside `GRAPH <scope>` when given.
fn route_queries(shape: &str, scope: Option<&str>) -> (String, Value) {
    let body = "?s <http://example.org/name> ?n";
    let pattern = json!({ "@id": "?s", "ex:name": "?n" });
    let (body, pattern) = match scope {
        Some(scope) => (
            format!("GRAPH <{scope}> {{ {body} }}"),
            json!([["graph", scope, pattern]]),
        ),
        None => (body.to_string(), pattern),
    };
    let (select, jsonld_select) = match shape {
        "rows" => ("?s ?n", json!(["?s", "?n"])),
        _ => ("(COUNT(?s) AS ?c)", json!(["(count ?s)"])),
    };
    (
        format!("SELECT {select} WHERE {{ {body} }}"),
        json!({
            "@context": {"ex": "http://example.org/"},
            "select": jsonld_select,
            "where": pattern,
        }),
    )
}

/// A view's policy source names what the view reads, on every route. A
/// governed source read from a view of any other graph never shows more than
/// the source's own read under the same request: the connection route in
/// SPARQL and JSON-LD, the ledger and stream routes with request policy
/// headers, and the MCP SPARQL tool, as rows and as a count. The source's own
/// reads keep answering.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_views_policy_source_names_what_the_view_reads_on_every_route() {
    use fluree_db_server::mcp::tools::FlureeToolService;
    const IDENTITY: (&str, &str) = ("fluree-identity", "did:key:z6MkExample");
    let (_tmp, state) = server().await;
    let model = state
        .fluree
        .create_ledger("route-model:main")
        .await
        .expect("model");
    state
        .fluree
        .insert(
            model,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#",
                              "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
                "@graph": [
                    {"@id": "ex:Person", "@type": "rdfs:Class"},
                    {"@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                     "f:action": {"@id": "f:view"},
                     "f:onClass": [{"@id": "ex:Person"}], "f:allow": false}
                ]
            }),
        )
        .await
        .expect("seed model");
    // A model whose override control permits no request option.
    let locked = state
        .fluree
        .create_ledger("route-locked-model:main")
        .await
        .expect("locked model");
    let locked = state
        .fluree
        .insert(
            locked,
            &json!({
                "@context": {"ex": "http://example.org/", "f": "https://ns.flur.ee/db#",
                              "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
                "@graph": [
                    {"@id": "ex:Person", "@type": "rdfs:Class"},
                    {"@id": "ex:hidePeople", "@type": "f:AccessPolicy",
                     "f:action": {"@id": "f:view"},
                     "f:onClass": [{"@id": "ex:Person"}], "f:allow": false}
                ]
            }),
        )
        .await
        .expect("seed locked model");
    state
        .fluree
        .stage_owned(locked.ledger)
        .upsert_turtle(
            r"@prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:route-locked-model:main#config> {
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:overrideControl f:OverrideNone .
            }",
        )
        .execute()
        .await
        .expect("locked model config");
    let table = format!("file://{}/silver/people", fixtures());
    for config in [
        R2rmlCreateConfig::new_direct("locked-people", table.clone(), PEOPLE_R2RML)
            .with_mapping_media_type("text/turtle")
            .with_model("route-locked-model:main"),
        R2rmlCreateConfig::new_direct("governed-people", table.clone(), PEOPLE_R2RML)
            .with_mapping_media_type("text/turtle")
            .with_model("route-model:main"),
        R2rmlCreateConfig::new_direct("deny-people", table, PEOPLE_R2RML)
            .with_mapping_media_type("text/turtle")
            .with_default_allow(false),
    ] {
        state
            .fluree
            .create_r2rml_graph_source(config)
            .await
            .expect("register source");
    }
    let tools = FlureeToolService::new(state.clone());
    let headers: [RequestHeaders<'_>; 5] = [
        ("none", vec![], None),
        ("identity", vec![IDENTITY], Some(IDENTITY.1)),
        (
            "identity + default-allow",
            vec![IDENTITY, DEFAULT_ALLOW],
            None,
        ),
        (
            "policy class + default-allow",
            vec![POLICY_CLASS, DEFAULT_ALLOW],
            None,
        ),
        ("policy class", vec![POLICY_CLASS], None),
    ];
    let mut wrong = Vec::new();
    // Two governed sources, and an ungoverned one, which a policy class with
    // no default-allow denies everything.
    for source in [
        "governed-people:main",
        "deny-people:main",
        "locked-people:main",
        GS,
    ] {
        for shape in ["rows", "count"] {
            for (label, extra, identity) in &headers {
                let (sparql, jsonld) = route_queries(shape, None);
                let mut sparql_headers = vec![SQ, SRJ];
                sparql_headers.extend(extra.iter().copied());
                let mut jsonld_headers = vec![JL];
                jsonld_headers.extend(extra.iter().copied());
                // The source's own reads, under the same request.
                let mut own = Vec::new();
                let (status, body) = post(
                    &state,
                    &format!("/v1/fluree/query/{source}"),
                    &sparql_headers,
                    sparql.clone(),
                )
                .await;
                own.push(("ledger route SPARQL", status, body));
                let mut from = jsonld.clone();
                from["from"] = json!(source);
                let (status, body) = post(
                    &state,
                    "/v1/fluree/query",
                    &jsonld_headers,
                    from.to_string(),
                )
                .await;
                own.push(("connection route JSON-LD", status, body));
                let shows = |body: &str| {
                    serde_json::from_str::<Value>(body)
                        .ok()
                        .and_then(|v| shown(shape, &v))
                };
                let limit = own
                    .iter()
                    .filter(|(_, status, _)| status.is_success())
                    .filter_map(|(_, _, body)| shows(body))
                    .max()
                    .unwrap_or(0);
                if *label == "none" && own.iter().any(|(_, status, _)| !status.is_success()) {
                    wrong.push(format!("{source} {shape}: its own read failed: {own:?}"));
                }

                let (scoped_sparql, scoped_jsonld) = route_queries(shape, Some(source));
                for graph in ["txn-meta", "config"] {
                    let view = format!("{source}#{graph}");
                    let encoded = format!("{source}%23{graph}");
                    let mut via: Vec<(String, StatusCode, String)> = Vec::new();
                    for route in ["query", "stream/query"] {
                        let (status, body) = post(
                            &state,
                            &format!("/v1/fluree/{route}/{encoded}"),
                            &sparql_headers,
                            scoped_sparql.clone(),
                        )
                        .await;
                        via.push((format!("{route} route SPARQL"), status, body));
                        let (status, body) = post(
                            &state,
                            &format!("/v1/fluree/{route}/{encoded}"),
                            &jsonld_headers,
                            scoped_jsonld.to_string(),
                        )
                        .await;
                        via.push((format!("{route} route JSON-LD"), status, body));
                    }
                    let mut from = scoped_jsonld.clone();
                    from["from"] = json!(view);
                    let (status, body) = post(
                        &state,
                        "/v1/fluree/query",
                        &jsonld_headers,
                        from.to_string(),
                    )
                    .await;
                    via.push(("connection route JSON-LD".into(), status, body));
                    let (status, body) = post(
                        &state,
                        "/v1/fluree/stream/query",
                        &jsonld_headers,
                        from.to_string(),
                    )
                    .await;
                    via.push(("stream connection route JSON-LD".into(), status, body));
                    let (status, body) = post(
                        &state,
                        &format!("/v1/fluree/query/{source}"),
                        &jsonld_headers,
                        from.to_string(),
                    )
                    .await;
                    via.push(("the source's route, JSON-LD from".into(), status, body));
                    let from_clause =
                        scoped_sparql.replacen(" WHERE ", &format!(" FROM <{view}> WHERE "), 1);
                    let (status, body) =
                        post(&state, "/v1/fluree/query", &sparql_headers, from_clause).await;
                    via.push(("connection route SPARQL".into(), status, body));
                    if *label == "none" || *label == "identity" {
                        let r = tools
                            .execute_sparql_agent_json(
                                &view,
                                &scoped_sparql,
                                *identity,
                                None,
                                1 << 20,
                            )
                            .await;
                        let (status, body) = match r {
                            Ok(v) => (StatusCode::OK, v.to_string()),
                            Err(e) => (
                                StatusCode::from_u16(e.status_code())
                                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                                e.to_string(),
                            ),
                        };
                        via.push(("MCP SPARQL tool".into(), status, body));
                    }
                    for (entry, status, body) in via {
                        if !status.is_success() {
                            continue;
                        }
                        let shown = if entry.contains("stream") {
                            let rows: Vec<Value> = body
                                .lines()
                                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                                .filter(|v| v.get("type").and_then(Value::as_str) == Some("row"))
                                .filter_map(|v| v.get("row").cloned())
                                .collect();
                            shown(shape, &Value::Array(rows))
                        } else {
                            shows(&body)
                        };
                        if shown.is_none_or(|n| n > limit) {
                            wrong.push(format!(
                                "{source} [{label}] {shape} from {view} {entry}: {status} {}, \
                                 its own read shows {limit}",
                                body.chars().take(240).collect::<String>()
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
