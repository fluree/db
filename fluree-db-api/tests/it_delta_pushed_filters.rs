//! A FILTER on a decimal or a floating-point column of a Delta source is
//! applied by the reader, where the mapping's datatype lets the cells stand
//! for their terms. Agreement with a native ledger (`it_delta_differential`)
//! cannot show that: a scan of the whole table agrees too. What a query read
//! is taken from the process-wide count of decoded rows, which is why this is
//! its own test binary, with one test. The aggregate that folds the rows left
//! then compares cells too, in place of building a term for each, which its
//! routing stamp shows.
//!
//! Run with:
//!   cargo test -p fluree-db-api --features delta --test it_delta_pushed_filters

#![cfg(all(feature = "delta", feature = "native"))]

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{DeltaCreateConfig, FlureeBuilder};
use fluree_db_delta::rows_decoded;
use fluree_db_query::r2rml::FUSED_CELL_FILTER_SITE;

/// How the aggregate evaluated its FILTER on the rows the reader passed on.
const CELLS: &str = "proceed";
const TERMS: &str = "fallback:gate_declined";

/// `numbers`: 2000 rows in two files, in row groups of 166. Row `id` holds
/// `amount` `id * 0.37`, `wide` `(id - 1000) * 12345.6789`, and up to id 1989
/// `weight` `id % 1000 / 10`, `ratio` `id / 8` and `count` `id`.
const MAPPING: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix f: <https://ns.flur.ee/db#> .
    @prefix ex: <http://example.org/> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

    <http://example.org/mapping#Number>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "numbers" ; f:key ( "id" ) ] ;
        rr:subjectMap [ rr:template "http://example.org/number/{id}" ; rr:class ex:Number ] ;
        rr:predicateObjectMap [ rr:predicate ex:id ; rr:objectMap [ rr:column "id" ; rr:datatype xsd:long ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:charge ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:decimal ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:chargeAsDouble ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:double ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:wide ; rr:objectMap [ rr:column "wide" ; rr:datatype xsd:decimal ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:weight ; rr:objectMap [ rr:column "weight" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:weightAsDouble ; rr:objectMap [ rr:column "weight" ; rr:datatype xsd:double ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:ratio ; rr:objectMap [ rr:column "ratio" ; rr:datatype xsd:double ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:ratioAsFloat ; rr:objectMap [ rr:column "ratio" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:tallyAsFloat ; rr:objectMap [ rr:column "count" ; rr:datatype xsd:float ] ] .
"#;

#[tokio::test]
async fn a_decimal_or_float_filter_is_applied_by_the_reader() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-delta/tests/fixtures")
        .canonicalize()
        .expect("fixtures dir");
    std::env::set_var("FLUREE_ICEBERG_LOCAL_ROOTS", &root);
    let fluree = FlureeBuilder::memory().build_memory();
    let mut config = DeltaCreateConfig::new("delta-numbers", root.to_str().unwrap(), MAPPING);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree
        .create_delta_graph_source(config)
        .await
        .expect("create delta graph source");

    let (store, _tracing) = span_capture::init_test_tracing();

    // How many subjects pass a filter, how many rows were decoded to find
    // them, and what the aggregate compared.
    let run = |pattern: &'static str| {
        let fluree = fluree.clone();
        let store = store.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/> SELECT (COUNT(?s) AS ?n) \
                 FROM <delta-numbers:main> WHERE {{ ?s {pattern} }}"
            );
            let before = rows_decoded();
            let stamps_before = store.find_events("fast-path outcome").len();
            let result = fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{sparql}: {e}"));
            let count: u64 = result["results"]["bindings"][0]["n"]["value"]
                .as_str()
                .unwrap_or_else(|| panic!("{sparql}: {result}"))
                .parse()
                .unwrap();
            let compared = cell_filter_stamps(&store, stamps_before);
            let [compared] = compared.as_slice() else {
                panic!("{sparql}: one stamp for its FILTER, got {compared:?}");
            };
            let compared = if compared == CELLS { CELLS } else { TERMS };
            (count, rows_decoded() - before, compared)
        }
    };

    // One row group of the first file holds every amount under 10.
    assert_eq!(run("ex:charge ?v FILTER(?v < 10)").await, (28, 166, CELLS));
    assert_eq!(
        run("ex:charge ?v FILTER(?v <= 9.99)").await,
        (28, 166, CELLS)
    );
    assert_eq!(run("ex:charge ?v FILTER(?v = 370)").await, (1, 166, CELLS));
    // The last four rows are a row group of their own.
    assert_eq!(
        run("ex:wide ?v FILTER(?v > 12300000.00005)").await,
        (3, 4, CELLS)
    );
    // The first row group of each file (rows 0 to 4, 1000 to 1004) and the
    // last two of the second, which hold 0, -0, -INF, 7e-26 and 0.1.
    assert_eq!(
        run("ex:weight ?v FILTER(?v < 0.45)").await,
        (15, 502, CELLS)
    );
    assert_eq!(
        run("ex:weightAsDouble ?v FILTER(?v < 0.45)").await,
        (15, 502, CELLS)
    );
    assert_eq!(
        run("ex:ratio ?v FILTER(?v > 0 && ?v < 1)").await,
        (10, 336, CELLS)
    );

    // Under a datatype that rounds the cells (a decimal as a double, a double
    // as a float) the reader is given a bound a little past the value and
    // the engine compares the terms of the rows it passes on.
    assert_eq!(
        run("ex:chargeAsDouble ?v FILTER(?v < 10)").await,
        (28, 166, TERMS)
    );
    assert_eq!(
        run("ex:ratioAsFloat ?v FILTER(?v < 1)").await,
        (14, 336, TERMS)
    );
    // An integer past 2^24 as a float is left to the engine whole (16777217
    // is 16777216 there, and under the bound).
    assert_eq!(
        run("ex:tallyAsFloat ?v FILTER(?v < 16777217)").await,
        (1995, 2000, TERMS)
    );
    assert_eq!(
        run("ex:tallyAsFloat ?v FILTER(?v < 28)").await,
        (31, 170, CELLS)
    );

    // The same from JSON-LD.
    let decoded = rows_decoded();
    let stamps = store.find_events("fast-path outcome").len();
    let result = fluree
        .query_from()
        .jsonld(&serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "from": "delta-numbers:main",
            "select": ["(count ?s)"],
            "where": [{"@id": "?s", "ex:charge": "?v"}, ["filter", "(< ?v 10)"]],
        }))
        .execute_formatted()
        .await
        .expect("JSON-LD count");
    assert_eq!(result, serde_json::json!([[28]]));
    assert_eq!(rows_decoded() - decoded, 166);
    assert_eq!(cell_filter_stamps(&store, stamps), [CELLS]);

    // A sum adds the values the terms have. Row 1's weight is a float, 0.1;
    // as a double its term is the double 0.1 (`1.0E-1`), which the float
    // widened is not.
    for (weight, sum) in [("ex:weightAsDouble", "1.0E-1"), ("ex:weight", "1.0E-1")] {
        let stamps = store.find_events("fast-path outcome").len();
        let sparql = format!(
            "PREFIX ex: <http://example.org/> SELECT (SUM(?w) AS ?sum) (AVG(?w) AS ?avg) \
             FROM <delta-numbers:main> WHERE {{ ?s ex:id ?id ; {weight} ?w FILTER(?id = 1) }}"
        );
        let result = fluree
            .query_from()
            .sparql(&sparql)
            .execute_formatted()
            .await
            .unwrap_or_else(|e| panic!("{sparql}: {e}"));
        let row = &result["results"]["bindings"][0];
        assert_eq!(
            (row["sum"]["value"].as_str(), row["avg"]["value"].as_str()),
            (Some(sum), Some(sum)),
            "{sparql}: {result}"
        );
        assert_eq!(
            stamps_of(&store, stamps, "fused_r2rml_aggregate"),
            ["proceed"]
        );
    }
    let stamps = store.find_events("fast-path outcome").len();
    let result = fluree
        .query_from()
        .jsonld(&serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "from": "delta-numbers:main",
            "select": ["(sum ?w)", "(avg ?w)"],
            "where": [
                {"@id": "?s", "ex:id": "?id", "ex:weightAsDouble": "?w"},
                ["filter", "(= ?id 1)"],
            ],
        }))
        .execute_formatted()
        .await
        .expect("JSON-LD sum");
    assert_eq!(result, serde_json::json!([[0.1, 0.1]]));
    assert_eq!(
        stamps_of(&store, stamps, "fused_r2rml_aggregate"),
        ["proceed"]
    );
}

/// What an aggregate's FILTER stamped since event `from`.
fn cell_filter_stamps(store: &span_capture::SpanStore, from: usize) -> Vec<String> {
    stamps_of(store, from, FUSED_CELL_FILTER_SITE)
}

/// What `site` stamped since event `from`.
fn stamps_of(store: &span_capture::SpanStore, from: usize, site: &str) -> Vec<String> {
    store.find_events("fast-path outcome")[from..]
        .iter()
        .filter(|e| e.fields.get("site").map(String::as_str) == Some(site))
        .filter_map(|e| e.fields.get("outcome").cloned())
        .collect()
}
