//! The response-size limit (`QueryExecutionOptions::with_max_response_bytes`)
//! on every terminal that writes an answer: an answer that fits is written
//! as it would be without the limit, and one that does not is refused with
//! `FormatError::ResponseTooLarge` (HTTP 400, `err:db/ResponseTooLarge`),
//! whichever writer it reaches: the string formatters, a tree serialized by
//! `serde_json`, TSV, SPARQL Results XML, a tracked response, a multi-query
//! envelope.

use crate::support;
use fluree_db_api::query::multi::response::ResponseAssemblyError;
use fluree_db_api::query::multi::{MultiQueryBounds, MultiQueryError, MultiQueryRequest};
use fluree_db_api::{
    ApiError, FlureeBuilder, FormatError, FormatterConfig, GraphDb, QueryExecutionOptions,
};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;

const LEDGER: &str = "it/response-size-limit:main";

/// 200 subjects, each with a name and a number.
fn data() -> String {
    let mut ttl = String::from("@prefix ex: <http://example.org/ns/> .\n");
    for i in 0..200 {
        ttl.push_str(&format!(
            "ex:s{i} a ex:Thing ; ex:name \"name number {i}\" ; ex:int {i} .\n"
        ));
    }
    ttl
}

const SPARQL: &str = "PREFIX ex: <http://example.org/ns/> \
                      SELECT ?s ?n ?i WHERE { ?s ex:name ?n ; ex:int ?i } ORDER BY ?i";

fn jsonld() -> JsonValue {
    json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": ["?s", "?n"],
        "where": {"@id": "?s", "ex:name": "?n"},
        "orderBy": "?n"
    })
}

fn limited(max: usize) -> QueryExecutionOptions {
    QueryExecutionOptions::new().with_max_response_bytes(max)
}

/// `err` is the response-size error for `max`, and reports as one.
fn assert_too_large(err: &ApiError, max: usize, what: &str) {
    assert!(
        matches!(err, ApiError::Format(FormatError::ResponseTooLarge { limit }) if *limit == max),
        "{what}: expected ResponseTooLarge({max}), got {err:?}"
    );
    assert_eq!(err.status_code(), 400, "{what}");
    assert_eq!(err.error_type(), "err:db/ResponseTooLarge", "{what}");
    assert!(
        err.to_string().contains("LIMIT and OFFSET"),
        "{what}: the message names the remedy: {err}"
    );
}

async fn setup() -> (Arc<fluree_db_api::Fluree>, GraphDb) {
    let fluree = Arc::new(FlureeBuilder::memory().build_memory());
    fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .graph(LEDGER)
        .transact()
        .insert_turtle(&data())
        .commit()
        .await
        .expect("insert");
    let graph = support::graphdb_from_ledger(&fluree.ledger(LEDGER).await.unwrap());
    (fluree, graph)
}

#[tokio::test]
async fn json_bytes_fit_at_the_limit_and_are_refused_past_it() {
    let (fluree, graph) = setup().await;
    let full = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execute_formatted_json_bytes()
        .await
        .unwrap();
    assert!(full.len() > 10_000, "a large enough answer: {}", full.len());

    // Exactly the answer's size: written, unchanged.
    let at = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execution_options(limited(full.len()))
        .execute_formatted_json_bytes()
        .await
        .unwrap();
    assert_eq!(at, full);

    // One byte less: refused.
    let err = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execution_options(limited(full.len() - 1))
        .execute_formatted_json_bytes()
        .await
        .unwrap_err();
    assert_too_large(&err, full.len() - 1, "view sparql json");

    // JSON-LD on the FROM builder, through the string formatter.
    let mut q = jsonld();
    q["from"] = json!(LEDGER);
    let full = fluree
        .query_from()
        .jsonld(&q)
        .execute_formatted_json_bytes()
        .await
        .unwrap();
    let err = fluree
        .query_from()
        .jsonld(&q)
        .execution_options(limited(full.len() / 2))
        .execute_formatted_json_bytes()
        .await
        .unwrap_err();
    assert_too_large(&err, full.len() / 2, "from jsonld");

    // A tree serialized by serde_json (hydration), refused as it is written.
    let crawl = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "from": LEDGER,
        "select": {"?s": ["*"]},
        "where": {"@id": "?s", "@type": "ex:Thing"}
    });
    let full = fluree
        .query_from()
        .jsonld(&crawl)
        .execute_formatted_json_bytes()
        .await
        .unwrap();
    let err = fluree
        .query_from()
        .jsonld(&crawl)
        .execution_options(limited(full.len() - 1))
        .execute_formatted_json_bytes()
        .await
        .unwrap_err();
    assert_too_large(&err, full.len() - 1, "hydration tree");

    // The tree terminal writes no bytes and is not limited.
    graph
        .query(&fluree)
        .sparql(SPARQL)
        .execution_options(limited(10))
        .execute_formatted()
        .await
        .expect("a value is not limited");
}

#[tokio::test]
async fn string_terminal_holds_every_format_to_the_limit() {
    let (fluree, graph) = setup().await;
    for config in [
        FormatterConfig::sparql_json(),
        FormatterConfig::sparql_json().with_pretty(),
        FormatterConfig::tsv(),
        FormatterConfig::csv(),
        FormatterConfig::sparql_xml(),
        FormatterConfig::jsonld(),
    ] {
        let what = format!("{:?} pretty={}", config.format, config.pretty);
        let full = graph
            .query(&fluree)
            .sparql(SPARQL)
            .format(config.clone())
            .execute_formatted_string()
            .await
            .expect(&what);
        let at = graph
            .query(&fluree)
            .sparql(SPARQL)
            .format(config.clone())
            .execution_options(limited(full.len()))
            .execute_formatted_string()
            .await
            .expect(&what);
        assert_eq!(at, full, "{what}");
        let err = graph
            .query(&fluree)
            .sparql(SPARQL)
            .format(config.clone())
            .execution_options(limited(full.len() / 3))
            .execute_formatted_string()
            .await
            .unwrap_err();
        assert_too_large(&err, full.len() / 3, &what);
    }

    // A graph text format is checked once written.
    let construct = "PREFIX ex: <http://example.org/ns/> \
                     CONSTRUCT { ?s ex:label ?n } WHERE { ?s ex:name ?n }";
    let full = graph
        .query(&fluree)
        .sparql(construct)
        .format(FormatterConfig::turtle())
        .execute_formatted_string()
        .await
        .unwrap();
    let err = graph
        .query(&fluree)
        .sparql(construct)
        .format(FormatterConfig::turtle())
        .execution_options(limited(full.len() - 1))
        .execute_formatted_string()
        .await
        .unwrap_err();
    assert_too_large(&err, full.len() - 1, "turtle");
}

#[tokio::test]
async fn tracked_json_holds_the_response_to_the_limit() {
    let (fluree, graph) = setup().await;
    let answer = graph
        .query(&fluree)
        .sparql(SPARQL)
        .track_all()
        .execute_tracked_json()
        .await
        .unwrap();
    let result_len = answer.result().len();
    let response_len = answer.into_response_parts().unwrap().len();
    assert!(response_len > result_len);

    // The result alone passes the limit while it is written: refused with
    // its own type, not flattened to a bare status.
    let err = graph
        .query(&fluree)
        .sparql(SPARQL)
        .track_all()
        .execution_options(limited(result_len / 2))
        .execute_tracked_json()
        .await
        .unwrap_err();
    assert_too_large(&err, result_len / 2, "tracked result");

    // The result fits, the response around it does not.
    let fits_result = graph
        .query(&fluree)
        .sparql(SPARQL)
        .track_all()
        .execution_options(limited(result_len))
        .execute_tracked_json()
        .await
        .unwrap();
    let err = fits_result.into_response_parts().unwrap_err();
    assert_too_large(&err, result_len, "tracked response");

    // The tree terminal is not limited.
    graph
        .query(&fluree)
        .sparql(SPARQL)
        .track_all()
        .execution_options(limited(10))
        .execute_tracked()
        .await
        .expect("a value is not limited");
}

fn envelope(aliases: &[(&str, &str)]) -> MultiQueryRequest {
    let mut queries = serde_json::Map::new();
    for (alias, sparql) in aliases {
        let from = sparql.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
        queries.insert(
            (*alias).to_string(),
            json!({"language": "sparql", "query": from}),
        );
    }
    serde_json::from_value(json!({ "queries": queries })).unwrap()
}

#[tokio::test]
async fn multi_query_holds_each_result_and_the_envelope_to_the_limit() {
    let (fluree, graph) = setup().await;
    let one = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execute_formatted_json_bytes()
        .await
        .unwrap()
        .len();
    let small = "PREFIX ex: <http://example.org/ns/> SELECT ?n WHERE { ex:s1 ex:name ?n }";
    let bounds = |max| MultiQueryBounds {
        max_response_size_bytes: max,
        ..MultiQueryBounds::DEFAULT
    };

    // A result past the limit on its own is reported in `errors`; the rest
    // of the envelope is answered.
    let response = fluree
        .multi_query()
        .envelope(envelope(&[("big", SPARQL), ("small", small)]))
        .bounds(bounds(one - 1))
        .execute_json()
        .await
        .unwrap();
    let body: JsonValue = serde_json::from_slice(&response.body.concat()).unwrap();
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(
        body["errors"]["big"]["code"], "response_too_large",
        "{body}"
    );
    assert!(body["results"].get("small").is_some(), "{body}");

    // Two results that each fit but not together: the envelope is refused.
    let err = fluree
        .multi_query()
        .envelope(envelope(&[("a", SPARQL), ("b", SPARQL)]))
        .bounds(bounds(one + one / 2))
        .execute_json()
        .await
        .unwrap_err();
    assert!(
        matches!(err, MultiQueryError::ResponseAssembly(_)),
        "expected an envelope size error, got {err:?}"
    );
    // The value form holds the envelope to the same limit.
    let err = fluree
        .multi_query()
        .envelope(envelope(&[("a", SPARQL), ("b", SPARQL)]))
        .bounds(bounds(one + one / 2))
        .execute()
        .await
        .unwrap_err();
    assert!(matches!(err, MultiQueryError::ResponseAssembly(_)));

    // The execution options' limit applies when it is the tighter.
    let response = fluree
        .multi_query()
        .envelope(envelope(&[("big", SPARQL)]))
        .execution_options(limited(one - 1))
        .execute_json()
        .await
        .unwrap();
    let body: JsonValue = serde_json::from_slice(&response.body.concat()).unwrap();
    assert_eq!(
        body["errors"]["big"]["code"], "response_too_large",
        "{body}"
    );

    // Room for both: answered.
    let response = fluree
        .multi_query()
        .envelope(envelope(&[("a", SPARQL), ("b", SPARQL)]))
        .bounds(bounds(3 * one))
        .execute_json()
        .await
        .unwrap();
    let body: JsonValue = serde_json::from_slice(&response.body.concat()).unwrap();
    assert_eq!(body["status"], "ok", "{body}");
}

/// Every builder hands its options' limit to the writer of its answer.
#[tokio::test]
async fn every_builder_holds_its_answer_to_the_limit() {
    let (fluree, graph) = setup().await;
    let dataset = fluree_db_api::DataSetDb::new().with_default(graph.clone());
    let from = SPARQL.replacen(" WHERE", &format!(" FROM <{LEDGER}> WHERE"), 1);
    let max = 1_000;

    let refused = |r: fluree_db_api::Result<()>, what: &str| {
        let err = r.expect_err(what);
        assert_too_large(&err, max, what);
    };
    let json = |r: fluree_db_api::Result<Vec<u8>>| r.map(drop);
    let text = |r: fluree_db_api::Result<String>| r.map(drop);
    let tracked = |r: fluree_db_api::Result<fluree_db_api::TrackedJson>| r.map(drop);

    let b = || {
        dataset
            .query(&fluree)
            .sparql(SPARQL)
            .execution_options(limited(max))
    };
    refused(
        json(b().execute_formatted_json_bytes().await),
        "dataset bytes",
    );
    refused(text(b().execute_formatted_string().await), "dataset text");
    refused(
        tracked(b().track_all().execute_tracked_json().await),
        "dataset tracked",
    );

    let b = || {
        fluree
            .query_from()
            .sparql(&from)
            .execution_options(limited(max))
    };
    refused(json(b().execute_formatted_json_bytes().await), "from bytes");
    refused(text(b().execute_formatted_string().await), "from text");
    refused(
        tracked(b().track_all().execute_tracked_json().await),
        "from tracked",
    );

    // A JSON-LD `from` of two members formats against the dataset.
    let mut two = jsonld();
    two["from"] = json!([LEDGER, {"@id": LEDGER, "t": 1}]);
    let b = || {
        fluree
            .query_from()
            .jsonld(&two)
            .execution_options(limited(max))
    };
    refused(json(b().execute_formatted_json_bytes().await), "two bytes");
    refused(text(b().execute_formatted_string().await), "two text");
    refused(tracked(b().execute_tracked_json().await), "two tracked");

    let handle = fluree.graph(LEDGER);
    let bytes = handle
        .query()
        .sparql(SPARQL)
        .execution_options(limited(max))
        .execute_formatted_json_bytes()
        .await;
    refused(json(bytes), "graph builder bytes");

    // An answer that is only built as a value is held to it when written.
    let value = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execute_formatted()
        .await
        .unwrap();
    refused(text(limited(max).json_text(&value)), "json_text");
    assert_eq!(
        QueryExecutionOptions::new().json_text(&value).unwrap(),
        serde_json::to_string(&value).unwrap()
    );
}

/// A limit of 0 is no limit, as the server's `--max-response-bytes 0` and
/// `--multi-query-max-response-bytes 0` are: it does not refuse every answer.
#[tokio::test]
async fn a_limit_of_zero_is_no_limit() {
    let (fluree, graph) = setup().await;
    let full = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execute_formatted_json_bytes()
        .await
        .unwrap();

    let zero = QueryExecutionOptions::new().with_max_response_bytes(0);
    assert_eq!(zero.max_response_bytes(), None);
    let answer = graph
        .query(&fluree)
        .sparql(SPARQL)
        .execution_options(zero.clone())
        .execute_formatted_json_bytes()
        .await
        .expect("a limit of 0 refuses nothing");
    assert_eq!(answer, full);
    let tracked = graph
        .query(&fluree)
        .sparql(SPARQL)
        .track_all()
        .execution_options(zero.clone())
        .execute_tracked_json()
        .await
        .expect("tracked, under a limit of 0");
    tracked.into_response_parts().expect("its envelope too");

    // The multi-query bound, and the execution options' limit beside it.
    let zero_bound = MultiQueryBounds {
        max_response_size_bytes: 0,
        ..MultiQueryBounds::DEFAULT
    };
    let response = fluree
        .multi_query()
        .envelope(envelope(&[("a", SPARQL), ("b", SPARQL)]))
        .bounds(zero_bound)
        .execution_options(zero)
        .execute_json()
        .await
        .expect("a multi-query bound of 0 refuses nothing");
    let body: JsonValue = serde_json::from_slice(&response.body.concat()).unwrap();
    assert_eq!(body["status"], "ok", "{body}");
}

/// With its sub-queries running in parallel, an envelope past its limit names
/// the alias whose result took the results held past it: never one that was
/// skipped because the limit had already been passed, which the dispatcher
/// can hear from first.
///
/// Two sub-queries hold results of the limit's size, so the second of them
/// to finish passes it; between and after them, sub-queries that fail fast
/// (holding nothing) keep taking the other permit, so some get it just as
/// the limit is passed and are skipped. On several threads, so the order the
/// dispatcher hears of them varies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parallel_envelope_names_the_alias_that_passed_the_limit() {
    let (fluree, _graph) = setup().await;
    let big = format!(
        "PREFIX ex: <http://example.org/ns/> SELECT ?s ?n FROM <{LEDGER}> \
         WHERE {{ ?s ex:name ?n }} ORDER BY ?n"
    );
    let mut queries = serde_json::Map::new();
    for (alias, sparql) in std::iter::once(("big1".to_string(), big.as_str()))
        .chain((0..20).map(|i| (format!("fails{i:02}"), "SELECT nothing")))
        .chain(std::iter::once(("big2".to_string(), big.as_str())))
        .chain((20..60).map(|i| (format!("fails{i:02}"), "SELECT nothing")))
    {
        queries.insert(alias, json!({"language": "sparql", "query": sparql}));
    }
    let envelope = || -> MultiQueryRequest {
        serde_json::from_value(json!({"opts": {"maxConcurrency": 2}, "queries": queries})).unwrap()
    };

    // The big result's size, measured with no limit in the way.
    let whole = fluree
        .multi_query()
        .envelope(envelope())
        .execute()
        .await
        .unwrap();
    let size = serde_json::to_string(&whole.results["big1"]).unwrap().len();
    assert_eq!(
        size,
        serde_json::to_string(&whole.results["big2"]).unwrap().len()
    );
    assert!(whole.errors.contains_key("fails00"), "{whole:?}");

    for round in 0..50 {
        let err = fluree
            .multi_query()
            .envelope(envelope())
            .bounds(MultiQueryBounds {
                max_response_size_bytes: size,
                ..MultiQueryBounds::DEFAULT
            })
            .execute_json()
            .await
            .expect_err("two results of the limit's size cannot be held");
        let MultiQueryError::ResponseAssembly(ResponseAssemblyError::ResponseSizeExceeded {
            alias,
            actual,
            limit,
        }) = err
        else {
            panic!("round {round}: expected a size error, got {err:?}");
        };
        assert!(
            (alias == "big1" || alias == "big2") && actual == 2 * size && limit == size,
            "round {round}: named '{alias}' at {actual} of {limit}; \
             the second big result passes it at {}",
            2 * size
        );
    }
}
