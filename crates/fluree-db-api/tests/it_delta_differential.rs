//! A Delta graph source must answer every query exactly as a native ledger
//! holding the same triples does.
//!
//! The Delta scan skips files by partition value and statistics, filters rows
//! by the comparisons it can state exactly and leaves the rest to the engine,
//! and answers bare counts from the log. A row dropped that the engine would
//! keep, or kept where the engine assumed it filtered, is a difference here.
//! The native twin is restated from the fixture generators' inputs, not read
//! back through the reader.
//!
//! Run with:
//!   cargo test -p fluree-db-api --features delta --test it_delta_differential

#![cfg(all(feature = "delta", feature = "native"))]

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{DeltaCreateConfig, Fluree, FlureeBuilder};
use serde_json::{json, Value};

const DELTA: &str = "delta-twin:main";
const NATIVE: &str = "native-twin:main";

const MAPPING: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

    <http://example.org/mapping#Sale>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "partitioned" ] ;
        rr:subjectMap [ rr:template "http://example.org/sale/{id}" ; rr:class ex:Sale ] ;
        rr:predicateObjectMap [ rr:predicate ex:saleId ; rr:objectMap [ rr:column "id" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:amount ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:region ; rr:objectMap [ rr:column "region" ] ] .

    <http://example.org/mapping#Store>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "dim_store" ] ;
        rr:subjectMap [ rr:template "http://example.org/store/{store_id}" ; rr:class ex:Store ] ;
        rr:predicateObjectMap [ rr:predicate ex:storeName ; rr:objectMap [ rr:column "name" ] ] .

    <http://example.org/mapping#Order>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "fact_order" ] ;
        rr:subjectMap [ rr:template "http://example.org/order/{order_id}" ; rr:class ex:Order ] ;
        rr:predicateObjectMap [ rr:predicate ex:total ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:orderRegion ; rr:objectMap [ rr:column "region" ] ] ;
        rr:predicateObjectMap [
            rr:predicate ex:store ;
            rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Store> ;
                rr:joinCondition [ rr:child "store_id" ; rr:parent "store_id" ]
            ]
        ] .

    <http://example.org/mapping#Flag>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "flags" ] ;
        rr:subjectMap [ rr:template "http://example.org/flag/{id}" ; rr:class ex:Flag ] ;
        rr:predicateObjectMap [ rr:predicate ex:shipped ; rr:objectMap [ rr:column "shipped" ; rr:datatype xsd:boolean ] ] .

    <http://example.org/mapping#Number>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "numbers" ] ;
        rr:subjectMap [ rr:template "http://example.org/number/{id}" ; rr:class ex:Number ] ;
        rr:predicateObjectMap [ rr:predicate ex:numId ; rr:objectMap [ rr:column "id" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:cents ; rr:objectMap [ rr:column "cents" ; rr:datatype xsd:decimal ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:charge ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:decimal ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:wide ; rr:objectMap [ rr:column "wide" ; rr:datatype xsd:decimal ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:weight ; rr:objectMap [ rr:column "weight" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:weightAsDouble ; rr:objectMap [ rr:column "weight" ; rr:datatype xsd:double ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:ratio ; rr:objectMap [ rr:column "ratio" ; rr:datatype xsd:double ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:ratioAsFloat ; rr:objectMap [ rr:column "ratio" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:tally ; rr:objectMap [ rr:column "count" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:tallyAsFloat ; rr:objectMap [ rr:column "count" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:tallyAsDouble ; rr:objectMap [ rr:column "count" ; rr:datatype xsd:double ] ] .
"#;

/// The last ten rows of `numbers`: its `weight` (a float), `ratio` (a
/// double) and `count`, on the edges of what a float and a double hold.
const NUMBER_EDGES: [(Option<f32>, Option<f64>, Option<i64>); 10] = [
    (Some(16_777_216.0), Some(0.1), Some(16_777_216)),
    (
        Some(16_777_218.0),
        Some(0.300_000_000_000_000_04),
        Some(16_777_217),
    ),
    (Some(0.0), Some(0.0), Some(16_777_218)),
    (Some(-0.0), Some(-0.0), Some(9_007_199_254_740_992)),
    (Some(f32::NAN), Some(f64::NAN), Some(9_007_199_254_740_993)),
    (
        Some(f32::INFINITY),
        Some(f64::INFINITY),
        Some(9_007_199_254_740_994),
    ),
    (
        Some(f32::NEG_INFINITY),
        Some(f64::NEG_INFINITY),
        Some(-16_777_217),
    ),
    // The float nearest the double nearest 7.038531e-26, which is not the
    // float nearest 7.038531e-26.
    (
        Some(7.038_531e-26_f64 as f32),
        Some(9_007_199_254_740_992.0),
        Some(-9_007_199_254_740_993),
    ),
    (None, None, None),
    (Some(0.1), Some(1e-300), Some(0)),
];

/// The triples the `Number` map yields: a cell's text, as the datatype its
/// object map names. `numbers` is 2000 rows in two files; row `i` holds
/// `cents` -5.00 to 4.99 in no order, and `amount`, `wide`, `weight` and
/// `ratio` rising with `i`, until the last ten.
fn number_rows(graph: &mut Vec<Value>) {
    fn decimal(unscaled: i64, places: usize) -> String {
        let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = places + 1);
        let (whole, fraction) = digits.split_at(digits.len() - places);
        format!("{}{whole}.{fraction}", if unscaled < 0 { "-" } else { "" })
    }
    fn float<F: std::fmt::Display + Into<f64> + Copy>(cell: F) -> String {
        match cell.into() {
            v if v.is_nan() => "NaN".into(),
            f64::INFINITY => "INF".into(),
            f64::NEG_INFINITY => "-INF".into(),
            _ => cell.to_string(),
        }
    }
    let typed = |text: String, datatype: &str| json!({"@value": text, "@type": datatype});
    for i in 0..2000i64 {
        let (weight, ratio, count) = match usize::try_from(i - 1990) {
            Ok(edge) => NUMBER_EDGES[edge],
            Err(_) => (
                Some(((i % 1000) as f64 / 10.0) as f32),
                Some(i as f64 / 8.0),
                Some(i),
            ),
        };
        let mut row = json!({
            "@id": format!("ex:number/{i}"), "@type": "ex:Number", "ex:numId": i,
            "ex:cents": typed(decimal(i * 7 % 1000 - 500, 2), "xsd:decimal"),
            "ex:charge": typed(decimal(i * 37, 2), "xsd:decimal"),
            "ex:wide": typed(decimal((i - 1000) * 123_456_789, 4), "xsd:decimal"),
        });
        if let Some(weight) = weight {
            row["ex:weight"] = typed(float(weight), "xsd:float");
            row["ex:weightAsDouble"] = typed(float(weight), "xsd:double");
        }
        if let Some(ratio) = ratio {
            row["ex:ratio"] = typed(float(ratio), "xsd:double");
            row["ex:ratioAsFloat"] = typed(float(ratio), "xsd:float");
        }
        if let Some(count) = count {
            row["ex:tally"] = json!(count);
            row["ex:tallyAsFloat"] = typed(count.to_string(), "xsd:float");
            row["ex:tallyAsDouble"] = typed(count.to_string(), "xsd:double");
        }
        graph.push(row);
    }
}

/// The triples `MAPPING` yields, from the generators' inputs: `partitioned` is
/// six files of four rows; `fact_order` at its latest version is orders 2–7
/// with a null amount (3) and a null region (4); `flags` has a null flag (5).
fn native_rows() -> Value {
    let mut graph = Vec::new();
    for wave in 0..2 {
        for (r, region) in ["east", "north", "west"].iter().enumerate() {
            for i in 0..4 {
                let id = (wave * 3 + r as i64) * 100 + i;
                graph.push(json!({
                    "@id": format!("ex:sale/{id}"), "@type": "ex:Sale",
                    "ex:saleId": id, "ex:amount": id * 10, "ex:region": region,
                }));
            }
        }
    }
    for (id, name) in [(1, "East shop"), (2, "West shop"), (3, "Unassigned shop")] {
        graph.push(
            json!({"@id": format!("ex:store/{id}"), "@type": "ex:Store", "ex:storeName": name}),
        );
    }
    let orders: [(i64, i64, Option<i64>, Option<&str>); 6] = [
        (2, 2, Some(250), Some("west")),
        (3, 1, None, Some("east")),
        (4, 3, Some(400), None),
        (5, 2, Some(500), Some("west")),
        (6, 1, Some(600), Some("east")),
        (7, 1, Some(700), Some("east")),
    ];
    for (id, store, total, region) in orders {
        let mut order = json!({
            "@id": format!("ex:order/{id}"), "@type": "ex:Order",
            "ex:store": {"@id": format!("ex:store/{store}")},
        });
        if let Some(total) = total {
            order["ex:total"] = json!(total);
        }
        if let Some(region) = region {
            order["ex:orderRegion"] = json!(region);
        }
        graph.push(order);
    }
    for (id, shipped) in [
        (1, Some(true)),
        (2, Some(true)),
        (3, Some(false)),
        (4, Some(true)),
        (5, None),
        (6, Some(false)),
    ] {
        let mut flag = json!({"@id": format!("ex:flag/{id}"), "@type": "ex:Flag"});
        if let Some(shipped) = shipped {
            flag["ex:shipped"] = json!(shipped);
        }
        graph.push(flag);
    }
    number_rows(&mut graph);
    json!({
        "@context": {"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
        "@graph": graph,
    })
}

/// The fixtures directory. Every test must install the same allowlist: the
/// guard reads it once per process.
fn fixtures() -> std::path::PathBuf {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-delta/tests/fixtures")
        .canonicalize()
        .expect("fixtures dir");
    let temp = std::env::temp_dir().canonicalize().expect("temp dir");
    std::env::set_var(
        "FLUREE_ICEBERG_LOCAL_ROOTS",
        format!("{}:{}", root.display(), temp.display()),
    );
    root
}

async fn twins() -> Fluree {
    let root = fixtures();
    let fluree = FlureeBuilder::memory().build_memory();

    let mut config = DeltaCreateConfig::new("delta-twin", root.to_str().unwrap(), MAPPING);
    config.mapping_media_type = Some("text/turtle".to_string());
    let created = fluree
        .create_delta_graph_source(config)
        .await
        .expect("delta twin");
    assert_eq!(created.table_warnings, Vec::<String>::new());

    let ledger = fluree.create_ledger(NATIVE).await.expect("native twin");
    fluree
        .insert(ledger, &native_rows())
        .await
        .expect("seed native twin");
    fluree
}

/// Solutions as an order-insensitive multiset of rendered rows.
async fn solutions(fluree: &Fluree, source: &str, body: &str) -> Vec<String> {
    let sparql = format!(
        "PREFIX ex: <http://example.org/>\n{}",
        body.replace("$FROM", &format!("FROM <{source}>"))
    );
    let result = fluree
        .query_from()
        .sparql(&sparql)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{source}: {sparql}\n{e}"));
    let mut rows: Vec<String> = result["results"]["bindings"]
        .as_array()
        .unwrap_or_else(|| panic!("bindings of {sparql}: {result}"))
        .iter()
        .map(|row| {
            let mut vars: Vec<(&String, &Value)> = row.as_object().expect("row").iter().collect();
            vars.sort_by_key(|(name, _)| name.as_str());
            vars.iter()
                .map(|(name, term)| format!("{name}={}^^{}", term["value"], term["datatype"]))
                .collect::<Vec<_>>()
                .join(" | ")
        })
        .collect();
    rows.sort();
    rows
}

/// Query bodies with `$FROM` where the dataset clause goes. Each is annotated
/// with the engine path it is here to exercise.
const CORPUS: &[&str] = &[
    // Whole-table counts: the log-only row count, with and without a null.
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s a ex:Sale }",
    "SELECT (COUNT(*) AS ?n) $FROM WHERE { ?s ex:amount ?a }",
    "SELECT (COUNT(?t) AS ?n) $FROM WHERE { ?o a ex:Order ; ex:total ?t }",
    "SELECT (COUNT(?o) AS ?n) $FROM WHERE { ?o a ex:Order }",
    "SELECT (COUNT(?b) AS ?n) $FROM WHERE { ?f ex:shipped ?b }",
    "SELECT (COUNT(*) AS ?n) $FROM WHERE { ?o ex:total ?t }",
    "SELECT (COUNT(*) AS ?n) $FROM WHERE { ?f ex:shipped ?b }",
    "SELECT (COUNT(?o) AS ?n) $FROM WHERE { ?o ex:orderRegion ?r }",
    // Every comparison, on a statistics column and on the partition column.
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id = 203) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id = 250) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id != 203) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id < 102) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id <= 102) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id > 401) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id >= 401) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id > 101 && ?id < 302) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id < 2 || ?id > 502) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id IN (1, 250, 402)) }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id NOT IN (1, 250, 402)) }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(?r = \"north\") }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(?r != \"north\") }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(?r > \"f\") }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(?r IN (\"east\", \"south\")) }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r ; ex:amount ?a FILTER(?r = \"west\" && ?a > 3000) }",
    "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(STRSTARTS(?r, \"n\")) }",
    "SELECT ?s ?a $FROM WHERE { VALUES ?id { 0 203 999 } ?s ex:saleId ?id ; ex:amount ?a }",
    // Constant objects and subjects, plain and under each aggregate lane.
    "SELECT ?s $FROM WHERE { ?s ex:region \"north\" }",
    "SELECT ?s $FROM WHERE { ?s ex:saleId 203 }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region \"north\" }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:saleId 203 }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s a ex:Sale ; ex:region \"north\" }",
    "SELECT (SUM(?a) AS ?t) (MIN(?a) AS ?lo) (MAX(?a) AS ?hi) (AVG(?a) AS ?mean) $FROM WHERE { ?s ex:region \"west\" ; ex:amount ?a }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:shipped true }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:shipped ?b FILTER(?b = false) }",
    "SELECT ?a ?r $FROM WHERE { <http://example.org/sale/203> ex:amount ?a ; ex:region ?r }",
    "SELECT ?a $FROM WHERE { <http://example.org/sale/250> ex:amount ?a }",
    // Filtered and grouped aggregates.
    "SELECT (COUNT(?s) AS ?n) (SUM(?a) AS ?t) $FROM WHERE { ?s ex:saleId ?id ; ex:amount ?a FILTER(?id >= 300) }",
    "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:saleId ?id FILTER(?id = 250) }",
    "SELECT (SUM(?a) AS ?t) $FROM WHERE { ?s ex:saleId ?id ; ex:amount ?a FILTER(?id = 250) }",
    "SELECT ?r (COUNT(?s) AS ?n) (SUM(?a) AS ?t) (MIN(?a) AS ?lo) (MAX(?a) AS ?hi) $FROM WHERE { ?s ex:region ?r ; ex:amount ?a } GROUP BY ?r",
    "SELECT ?r (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region ?r ; ex:saleId ?id FILTER(?id > 250) } GROUP BY ?r",
    "SELECT ?r (SUM(?a) AS ?t) $FROM WHERE { ?s ex:region ?r ; ex:amount ?a } GROUP BY ?r HAVING(SUM(?a) > 10000)",
    "SELECT (COUNT(DISTINCT ?r) AS ?n) $FROM WHERE { ?s ex:region ?r }",
    "SELECT DISTINCT ?r $FROM WHERE { ?s ex:region ?r ; ex:saleId ?id FILTER(?id < 300) }",
    "SELECT ?r (COUNT(?o) AS ?n) $FROM WHERE { ?o a ex:Order ; ex:orderRegion ?r } GROUP BY ?r",
    // Top-k: the scan ignores the directive, the sort above must not care.
    "SELECT ?a $FROM WHERE { ?s ex:amount ?a } ORDER BY ?a",
    "SELECT ?t $FROM WHERE { ?o ex:total ?t } ORDER BY DESC(?t)",
    "SELECT ?s ?a $FROM WHERE { ?s ex:amount ?a } ORDER BY DESC(?a) LIMIT 3",
    "SELECT ?s ?a $FROM WHERE { ?s ex:amount ?a } ORDER BY ?a LIMIT 3 OFFSET 2",
    "SELECT ?s ?a $FROM WHERE { ?s ex:amount ?a ; ex:saleId ?id FILTER(?id < 300) } ORDER BY DESC(?a) LIMIT 2",
    "SELECT ?s ?a $FROM WHERE { ?s ex:amount ?a ; ex:region \"north\" } ORDER BY DESC(?a) LIMIT 2",
    "SELECT ?o ?t $FROM WHERE { ?o ex:total ?t } ORDER BY ?t LIMIT 2",
    // Nulls: absent triples, OPTIONAL, negation.
    "SELECT ?o ?t $FROM WHERE { ?o a ex:Order OPTIONAL { ?o ex:total ?t } }",
    "SELECT ?o $FROM WHERE { ?o a ex:Order OPTIONAL { ?o ex:total ?t } FILTER(!BOUND(?t)) }",
    "SELECT ?o $FROM WHERE { ?o a ex:Order FILTER NOT EXISTS { ?o ex:orderRegion ?r } }",
    "SELECT ?o $FROM WHERE { ?o a ex:Order MINUS { ?o ex:orderRegion \"east\" } }",
    "SELECT ?f $FROM WHERE { ?f a ex:Flag FILTER NOT EXISTS { ?f ex:shipped ?b } }",
    // Joins across tables, with the restriction on either side.
    "SELECT ?o ?name $FROM WHERE { ?o ex:store ?st . ?st ex:storeName ?name }",
    "SELECT ?o $FROM WHERE { ?o ex:store ?st . ?st ex:storeName \"East shop\" }",
    "SELECT (COUNT(?o) AS ?n) $FROM WHERE { ?o ex:store ?st . ?st ex:storeName \"East shop\" }",
    "SELECT ?name (COUNT(?o) AS ?n) (SUM(?t) AS ?sum) $FROM WHERE { ?o ex:store ?st ; ex:total ?t . ?st ex:storeName ?name } GROUP BY ?name",
    "SELECT ?name (SUM(?t) AS ?sum) $FROM WHERE { ?o ex:store ?st ; ex:total ?t . ?st ex:storeName ?name FILTER(?t > 300) } GROUP BY ?name",
    "SELECT ?o $FROM WHERE { ?o ex:store <http://example.org/store/2> }",
    "SELECT ?name $FROM WHERE { ?st ex:storeName ?name FILTER NOT EXISTS { ?o ex:store ?st ; ex:total ?t FILTER(?t > 450) } }",
    "SELECT ?x $FROM WHERE { { ?x ex:region \"north\" ; ex:saleId ?id FILTER(?id > 400) } UNION { ?x ex:orderRegion \"west\" } }",
    "SELECT ?s ?o $FROM WHERE { ?s ex:saleId ?id . ?o ex:total ?t FILTER(?id = 500 && ?t = ?id) }",
];

#[tokio::test]
async fn a_delta_source_answers_as_its_native_twin_does() {
    let fluree = twins().await;
    let mut differences = Vec::new();
    let mut non_empty = 0;
    for body in CORPUS {
        let native = solutions(&fluree, NATIVE, body).await;
        let delta = solutions(&fluree, DELTA, body).await;
        non_empty += usize::from(!native.is_empty());
        if native != delta {
            differences.push(format!("{body}\n  native: {native:?}\n  delta:  {delta:?}"));
        }
    }
    assert!(
        differences.is_empty(),
        "{} of {} queries differ:\n{}",
        differences.len(),
        CORPUS.len(),
        differences.join("\n")
    );
    // Guard against the corpus agreeing because both sides returned nothing.
    assert!(
        non_empty >= CORPUS.len() - 8,
        "only {non_empty} queries returned rows"
    );
}

/// What each numeric predicate of the `Number` map is compared with: values
/// its column holds, values between two cells, values a float or a double
/// rounds, and values past every cell, each as an integer, a decimal and a
/// double where the three differ.
const NUMBER_FILTERS: &[(&str, &[&str])] = &[
    (
        "ex:cents",
        &["0", "4.99", "4.995", "-5", "-5.001", "5", "1.5e0", "0.07"],
    ),
    (
        "ex:charge",
        &[
            "100", "99.9", "0.37", "0.375", "369.63", "370", "739.63", "1000", "-1", "3.7e2",
        ],
    ),
    (
        "ex:wide",
        &[
            "0",
            "0.00005",
            "-12345.6789",
            "12345.67891",
            "-12345678.9",
            "12333333.2211",
            "99999999999999999999",
            "1.0e3",
        ],
    ),
    (
        "ex:weight",
        &[
            "99",
            "99.1",
            "99.1e0",
            "\"99.1\"^^xsd:float",
            "99.0999984741211",
            "99.9",
            "0",
            "0.0",
            "-0.0e0",
            "0.1",
            "0.1e0",
            "0.10000000149011612",
            "16777216",
            "16777217",
            "16777216.5",
            "7.038531e-26",
            "1e39",
            "-1e39",
            "\"INF\"^^xsd:double",
            "50.05",
        ],
    ),
    (
        "ex:weightAsDouble",
        &[
            "99",
            "99.1",
            "99.1e0",
            "99.0999984741211",
            "0",
            "0.1",
            "0.1e0",
            "16777217",
            "7.038531e-26",
            "7.038530999999999e-26",
            "1e39",
        ],
    ),
    (
        "ex:ratio",
        &[
            "0",
            "0.0e0",
            "0.1",
            "0.1e0",
            "0.3",
            "0.30000000000000004e0",
            "0.3e0",
            "124.875",
            "125",
            "9007199254740992",
            "9007199254740993",
            "1e-300",
            "1e-301",
            "\"-INF\"^^xsd:double",
            "62.4375e0",
        ],
    ),
    (
        "ex:ratioAsFloat",
        &[
            "0.1",
            "0.1e0",
            "0.3",
            "0.3e0",
            "124.875",
            "9007199254740992",
        ],
    ),
    (
        "ex:tally",
        &["0", "999", "16777217", "9007199254740993", "999.5", "1.0e3"],
    ),
    (
        "ex:tallyAsFloat",
        &[
            "5",
            "999",
            "16777216",
            "16777217",
            "16777218",
            "-16777217",
            "9007199254740993",
            "1.6777217e7",
        ],
    ),
    (
        "ex:tallyAsDouble",
        &[
            "999",
            "16777217",
            "9007199254740992",
            "9007199254740993",
            "9007199254740994",
            "-9007199254740993",
        ],
    ),
];

/// A filter the reader applies must keep every row the engine would: the
/// engine compares the terms a mapping makes of the cells, and a float or a
/// decimal cell is not always the value its term is.
#[tokio::test]
async fn a_numeric_filter_keeps_the_rows_whose_terms_pass() {
    let fluree = twins().await;
    let mut bodies = Vec::new();
    for (predicate, values) in NUMBER_FILTERS {
        for value in *values {
            for op in ["=", "!=", "<", "<=", ">", ">="] {
                bodies.push(format!(
                    "SELECT ?id $FROM WHERE {{ ?s ex:numId ?id ; {predicate} ?v FILTER(?v {op} {value}) }}"
                ));
                bodies.push(format!(
                    "SELECT (COUNT(?s) AS ?n) $FROM WHERE {{ ?s {predicate} ?v FILTER(?v {op} {value}) }}"
                ));
            }
            // A constant object is matched by a cell's text, which is not
            // how a float's or a double's term compares, nor a rounded
            // integer's: asked only where the two are one comparison.
            let by_text = predicate.contains("As")
                || (matches!(*predicate, "ex:weight" | "ex:ratio")
                    && value.parse::<i64>().is_err());
            if !by_text {
                bodies.push(format!(
                    "SELECT ?id $FROM WHERE {{ ?s ex:numId ?id ; {predicate} {value} }}"
                ));
            }
        }
        for pair in values.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            bodies.push(format!(
                "SELECT ?id $FROM WHERE {{ ?s ex:numId ?id ; {predicate} ?v FILTER(?v IN ({a}, {b})) }}"
            ));
            bodies.push(format!(
                "SELECT ?id $FROM WHERE {{ ?s ex:numId ?id ; {predicate} ?v FILTER(?v >= {a} && ?v <= {b}) }}"
            ));
        }
    }
    let mut differences = Vec::new();
    let (mut listings, mut some_rows) = (0, 0);
    for body in &bodies {
        let body = format!("PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n{body}");
        let native = solutions(&fluree, NATIVE, &body).await;
        let delta = solutions(&fluree, DELTA, &body).await;
        if body.contains("?id $FROM") {
            listings += 1;
            some_rows += usize::from(!native.is_empty() && native.len() < 1990);
        }
        if native != delta {
            let only = |these: &[String], those: &[String]| -> Vec<String> {
                let missing = these.iter().filter(|row| !those.contains(row));
                missing.take(6).cloned().collect()
            };
            differences.push(format!(
                "{body}\n  only native, of {}: {:?}\n  only delta, of {}: {:?}",
                native.len(),
                only(&native, &delta),
                delta.len(),
                only(&delta, &native)
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} of {} queries differ:\n{}",
        differences.len(),
        bodies.len(),
        differences.join("\n")
    );
    // Most filters keep some rows and drop others, so agreement is not two
    // empty answers or two whole tables.
    assert!(
        some_rows * 2 > listings,
        "only {some_rows} of {listings} filters split the table"
    );
}

fn copy_dir_all(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let to = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

/// Routing stamps. Agreement with the native twin cannot show that a filter
/// skipped files or that a count came from the log — a full scan agrees too.
/// Here the `north` partition's data files are gone: a query succeeds only if
/// it never opens them.
#[tokio::test]
async fn a_filter_skips_files_and_a_bare_count_reads_none() {
    let root = fixtures();
    let lake = tempfile::tempdir().unwrap();
    let lake_root = lake.path().canonicalize().unwrap();
    copy_dir_all(&root.join("partitioned"), &lake_root.join("partitioned"));
    std::fs::remove_dir_all(lake_root.join("partitioned/region=north")).unwrap();

    let fluree = FlureeBuilder::memory().build_memory();
    // `holed` declares the table's key, so a count of its rows is a count of
    // its subjects; `holed-bag` declares none, so its rows may repeat a triple.
    let mapping = |key: &str| {
        format!(
            r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix f: <https://ns.flur.ee/db#> .
        <http://example.org/mapping#Sale> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "partitioned" {key}] ;
            rr:subjectMap [ rr:template "http://example.org/sale/{{id}}" ; rr:class ex:Sale ] ;
            rr:predicateObjectMap [ rr:predicate ex:saleId ; rr:objectMap [ rr:column "id" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:region ; rr:objectMap [ rr:column "region" ] ] .
    "#
        )
    };
    for (alias, key) in [("holed", r#"; f:key ( "id" ) "#), ("holed-bag", "")] {
        let mut config = DeltaCreateConfig::new(alias, lake_root.to_str().unwrap(), mapping(key));
        config.mapping_media_type = Some("text/turtle".to_string());
        fluree
            .create_delta_graph_source(config)
            .await
            .expect("registration reads the log, not the data");
    }

    let run = |body: &'static str| {
        let fluree = fluree.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/>\n{}",
                body.replace("$FROM", "FROM <holed:main>")
            );
            fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .map(|v| v["results"]["bindings"].as_array().expect("bindings").len())
        }
    };

    // Partition value, statistics, a constant object, a bound subject: each
    // keeps the scan out of `region=north`.
    for (body, rows) in [
        (
            "SELECT ?s $FROM WHERE { ?s ex:region ?r FILTER(?r = \"west\") }",
            8,
        ),
        (
            "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id < 100) }",
            4,
        ),
        (
            "SELECT ?s $FROM WHERE { ?s ex:saleId ?id FILTER(?id IN (1, 502)) }",
            2,
        ),
        ("SELECT ?s $FROM WHERE { ?s ex:region \"east\" }", 8),
        (
            "SELECT ?r $FROM WHERE { <http://example.org/sale/203> ex:region ?r }",
            1,
        ),
    ] {
        match run(body).await {
            Ok(n) => assert_eq!(n, rows, "{body}"),
            Err(e) => panic!("{body} opened a file its filter excludes: {e}"),
        }
    }

    // Folded aggregates push the filter of their fact scan too.
    let folded = |body: &'static str, var: &'static str| {
        let fluree = fluree.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/>\n{}",
                body.replace("$FROM", "FROM <holed:main>")
            );
            fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .map(|v| {
                    v["results"]["bindings"][0][var]["value"]
                        .as_str()
                        .map(String::from)
                })
                .unwrap_or_else(|e| panic!("{body} opened a file its filter excludes: {e}"))
        }
    };
    assert_eq!(
        folded(
            "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region \"east\" }",
            "n"
        )
        .await
        .as_deref(),
        Some("8")
    );
    assert_eq!(
        folded(
            "SELECT (SUM(?id) AS ?t) $FROM WHERE { ?s ex:saleId ?id FILTER(?id < 100) }",
            "t"
        )
        .await
        .as_deref(),
        Some("6")
    );
    assert_eq!(
        folded(
            "SELECT ?r (MAX(?id) AS ?top) $FROM WHERE { ?s ex:region ?r ; ex:saleId ?id FILTER(?r = \"west\") } GROUP BY ?r",
            "top"
        )
        .await
        .as_deref(),
        Some("503")
    );

    // The same table without a usable filter does need those files.
    let err = run("SELECT ?s $FROM WHERE { ?s ex:region ?r }")
        .await
        .expect_err("a full scan reads every file");
    assert!(err.to_string().contains("can no longer be read"), "{err}");

    // A bare count is answered by the log: all 24 rows, no file opened.
    let count = fluree
        .query_from()
        .sparql(
            "PREFIX ex: <http://example.org/> \
             SELECT (COUNT(?s) AS ?n) FROM <holed:main> WHERE { ?s a ex:Sale }",
        )
        .execute_formatted()
        .await
        .expect("count from the log");
    assert_eq!(
        count["results"]["bindings"][0]["n"]["value"], "24",
        "{count}"
    );

    // So is a count of the partition whose files are gone, with a column that
    // must hold a value in each row counted.
    assert_eq!(
        folded(
            "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region \"north\" ; ex:saleId ?id }",
            "n"
        )
        .await
        .as_deref(),
        Some("8")
    );

    // Without a key the log counts rows, not triples: the count reads them.
    for body in [
        "SELECT (COUNT(?s) AS ?n) FROM <holed-bag:main> WHERE { ?s a ex:Sale }",
        "SELECT (COUNT(?s) AS ?n) FROM <holed-bag:main> WHERE { ?s ex:region \"north\" }",
    ] {
        let err = fluree
            .query_from()
            .sparql(&format!("PREFIX ex: <http://example.org/> {body}"))
            .execute_formatted()
            .await
            .expect_err("a keyless count reads every row");
        assert!(err.to_string().contains("can no longer be read"), "{err}");
    }

    // A count by a column that is no partition's reads the rows too.
    let err = run("SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:saleId 401 }")
        .await
        .expect_err("a count by a data column reads its files");
    assert!(err.to_string().contains("can no longer be read"), "{err}");
}

/// A count of a table whose files carry deletion vectors is the log's: each
/// file's rows less the rows its vector is recorded as removing, for the
/// whole table or for the files of one partition. With the data files and
/// the vectors gone, only the log can answer.
#[tokio::test]
async fn a_count_over_deletion_vectors_reads_no_file() {
    const COUNT_WHERE: &str = "fused_aggregate_count_where";
    let lake = tempfile::tempdir().unwrap();
    let lake_root = lake.path().canonicalize().unwrap();
    let table = lake_root.join("deletion_vectors");
    copy_dir_all(&fixtures().join("deletion_vectors"), &table);
    let whole = tempfile::tempdir().unwrap();
    let whole_root = whole.path().canonicalize().unwrap();
    copy_dir_all(
        &fixtures().join("deletion_vectors"),
        &whole_root.join("deletion_vectors"),
    );
    for entry in std::fs::read_dir(&table).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() == "_delta_log" {
            continue;
        }
        if entry.file_type().unwrap().is_dir() {
            std::fs::remove_dir_all(entry.path()).unwrap();
        } else {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }

    let fluree = FlureeBuilder::memory().build_memory();
    let mapping = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix f: <https://ns.flur.ee/db#> .
        <http://example.org/mapping#Reading> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "deletion_vectors" ; f:key ( "id" ) ] ;
            rr:subjectMap [ rr:template "http://example.org/reading/{id}" ; rr:class ex:Reading ] ;
            rr:predicateObjectMap [ rr:predicate ex:region ; rr:objectMap [ rr:column "region" ] ] .
    "#;
    for (alias, root) in [("vectored", &lake_root), ("vectored-whole", &whole_root)] {
        let mut config = DeltaCreateConfig::new(alias, root.to_str().unwrap(), mapping);
        config.mapping_media_type = Some("text/turtle".to_string());
        fluree
            .create_delta_graph_source(config)
            .await
            .expect("registration reads the log, not the data");
    }

    // 4096 rows written, 9 deleted in place.
    let count = fluree
        .query_from()
        .sparql(
            "PREFIX ex: <http://example.org/> \
             SELECT (COUNT(?s) AS ?n) FROM <vectored:main> WHERE { ?s a ex:Reading }",
        )
        .execute_formatted()
        .await
        .expect("count from the log");
    assert_eq!(
        count["results"]["bindings"][0]["n"]["value"], "4087",
        "{count}"
    );
    let count = fluree
        .query_from()
        .jsonld(&json!({
            "@context": {"ex": "http://example.org/"},
            "from": "vectored:main",
            "select": ["(count ?s)"],
            "where": {"@id": "?s", "@type": "ex:Reading"},
        }))
        .execute_formatted()
        .await
        .expect("count from the log, from JSON-LD");
    assert_eq!(count, json!([[4087]]));

    // One partition's rows, as a constant object and as a FILTER: what a scan
    // of the table's files returns, counted here without them.
    let (store, _tracing) = span_capture::init_test_tracing();
    let counted_since = |from: usize| {
        store.find_events("fast-path outcome")[from..]
            .iter()
            .filter(|e| e.fields.get("site").map(String::as_str) == Some(COUNT_WHERE))
            .filter_map(|e| e.fields.get("outcome").cloned())
            .collect::<Vec<_>>()
    };
    let sparql = |source: &str, body: &str| {
        let fluree = fluree.clone();
        let query = format!(
            "PREFIX ex: <http://example.org/> {}",
            body.replace("$FROM", &format!("FROM <{source}:main>"))
        );
        async move { fluree.query_from().sparql(&query).execute_formatted().await }
    };
    let mut of_the_table = 0;
    for region in ["0", "1"] {
        let listed = sparql(
            "vectored-whole",
            &format!("SELECT ?s $FROM WHERE {{ ?s ex:region \"{region}\" }}"),
        )
        .await
        .expect("the partition's rows, read");
        let scanned = listed["results"]["bindings"].as_array().unwrap().len();
        assert!(scanned > 0 && scanned < 2048, "{region}: {scanned}");
        of_the_table += scanned;
        for body in [
            format!("SELECT (COUNT(?s) AS ?n) $FROM WHERE {{ ?s ex:region \"{region}\" }}"),
            format!(
                "SELECT (COUNT(?s) AS ?n) $FROM WHERE {{ ?s a ex:Reading ; ex:region \"{region}\" }}"
            ),
            format!(
                "SELECT (COUNT(?s) AS ?n) $FROM WHERE {{ ?s ex:region ?r FILTER(?r = \"{region}\") }}"
            ),
        ] {
            let stamps = store.find_events("fast-path outcome").len();
            let count = sparql("vectored", &body)
                .await
                .unwrap_or_else(|e| panic!("{body} read a file: {e}"));
            assert_eq!(
                count["results"]["bindings"][0]["n"]["value"],
                scanned.to_string(),
                "{body}"
            );
            assert_eq!(counted_since(stamps), ["proceed"], "{body}");
        }
        let stamps = store.find_events("fast-path outcome").len();
        let count = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": "vectored:main",
                "select": ["(count ?s)"],
                "where": {"@id": "?s", "ex:region": region},
            }))
            .execute_formatted()
            .await
            .expect("a partition's count from the log, from JSON-LD");
        assert_eq!(count, json!([[scanned]]));
        assert_eq!(counted_since(stamps), ["proceed"]);
    }
    assert_eq!(of_the_table, 4087);

    // No row holds a value no partition does.
    let none = sparql(
        "vectored",
        "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region \"2\" }",
    )
    .await
    .expect("no partition, no file");
    assert_eq!(none["results"]["bindings"][0]["n"]["value"], "0", "{none}");

    // A count of rows the log does not tell apart does need the files.
    for body in [
        "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region ?r FILTER(?r > \"0\") }",
        "SELECT (COUNT(?s) AS ?n) $FROM WHERE { ?s ex:region ?r FILTER(?r = \"0\" || ?r = \"1\") }",
    ] {
        let err = sparql("vectored", body)
            .await
            .expect_err("a count of some rows reads them");
        assert!(err.to_string().contains("can no longer be read"), "{err}");
    }
}

/// A count is the log's only where the mapped term passes the condition
/// exactly when the partition's value does. An integer or a date mapped with
/// no datatype is a string term, which no number or date equals, though a
/// constant object still matches it by its text; an integer past its declared
/// width is no number either. Every count here is the number of rows the same
/// condition lists.
#[tokio::test]
async fn a_partition_count_is_the_logs_only_where_the_mapped_term_passes() {
    const COUNT_WHERE: &str = "fused_aggregate_count_where";
    let lake = tempfile::tempdir().unwrap();
    let lake_root = lake.path().canonicalize().unwrap();
    let table = lake_root.join("partitioned");
    copy_dir_all(&fixtures().join("partitioned"), &table);
    // The fixture's files under two other partition columns: an integer and a
    // date. East holds 7 on the first day, north 300 on the first, west 300
    // on the second.
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "amount", "type": "long", "nullable": true, "metadata": {}},
        {"name": "n", "type": "integer", "nullable": true, "metadata": {}},
        {"name": "day", "type": "date", "nullable": true, "metadata": {}},
    ]});
    for entry in std::fs::read_dir(table.join("_delta_log")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            std::fs::remove_file(&path).unwrap();
            continue;
        }
        let rewritten: Vec<String> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| {
                let mut action: Value = serde_json::from_str(line).unwrap();
                if let Some(meta) = action.get_mut("metaData") {
                    meta["schemaString"] = schema.to_string().into();
                    meta["partitionColumns"] = json!(["n", "day"]);
                }
                if let Some(add) = action.get_mut("add") {
                    let (n, day) = match add["partitionValues"]["region"].as_str().unwrap() {
                        "east" => ("7", "2025-03-01"),
                        "north" => ("300", "2025-03-01"),
                        _ => ("300", "2025-03-02"),
                    };
                    add["partitionValues"] = json!({"n": n, "day": day});
                }
                action.to_string()
            })
            .collect();
        std::fs::write(&path, rewritten.join("\n")).unwrap();
    }

    let fluree = FlureeBuilder::memory().build_memory();
    let mapping = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix f: <https://ns.flur.ee/db#> .
        <http://example.org/mapping#Sale> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "partitioned" ; f:key ( "id" ) ] ;
            rr:subjectMap [ rr:template "http://example.org/sale/{id}" ; rr:class ex:Sale ] ;
            rr:predicateObjectMap [ rr:predicate ex:nPlain ; rr:objectMap [ rr:column "n" ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:nInteger ; rr:objectMap [ rr:column "n" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:nInt ; rr:objectMap [ rr:column "n" ; rr:datatype xsd:int ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:nByte ; rr:objectMap [ rr:column "n" ; rr:datatype xsd:byte ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:dayPlain ; rr:objectMap [ rr:column "day" ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:dayDate ; rr:objectMap [ rr:column "day" ; rr:datatype xsd:date ] ] .
    "#;
    let mut config = DeltaCreateConfig::new("typed", lake_root.to_str().unwrap(), mapping);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree.create_delta_graph_source(config).await.unwrap();

    let (store, _tracing) = span_capture::init_test_tracing();
    let counted_since = |from: usize| {
        store.find_events("fast-path outcome")[from..]
            .iter()
            .filter(|e| e.fields.get("site").map(String::as_str) == Some(COUNT_WHERE))
            .filter_map(|e| e.fields.get("outcome").cloned())
            .collect::<Vec<_>>()
    };
    let sparql = |select: &str, condition: &str| {
        let fluree = fluree.clone();
        let query = format!(
            "PREFIX ex: <http://example.org/> PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> \
             SELECT {select} FROM <typed:main> WHERE {{ {condition} }}"
        );
        async move {
            fluree
                .query_from()
                .sparql(&query)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"))
        }
    };
    const DAY: &str = "\"2025-03-01\"^^xsd:date";
    // (condition, rows it lists, whether the log may count them)
    let cases: Vec<(String, usize, bool)> = vec![
        // A number equals a term of a type wide enough to hold it.
        ("?s ex:nInteger ?n FILTER(?n = 7)".into(), 8, true),
        ("?s ex:nInteger ?n FILTER(?n = 300)".into(), 16, true),
        ("?s ex:nInt ?n FILTER(?n = 300)".into(), 16, true),
        ("?s ex:nByte ?n FILTER(?n = 7)".into(), 8, true),
        ("?s ex:nByte ?n FILTER(?n = 300)".into(), 0, false),
        // With no datatype the term is a string, which equals no number.
        ("?s ex:nPlain ?n FILTER(?n = 7)".into(), 0, false),
        ("?s ex:nPlain ?n FILTER(?n = \"7\")".into(), 8, false),
        ("?s ex:nInteger ?n FILTER(?n = \"7\")".into(), 0, false),
        // A constant object is matched by the term's text.
        ("?s ex:nPlain 7".into(), 8, true),
        ("?s ex:nInteger 7".into(), 8, true),
        ("?s ex:nInteger \"7\"".into(), 8, true),
        ("?s ex:nInt 300".into(), 16, true),
        ("?s ex:nByte 7".into(), 8, true),
        ("?s ex:nByte 300".into(), 16, true),
        // A date equals a date term, and matches a date's text.
        (format!("?s ex:dayDate ?d FILTER(?d = {DAY})"), 16, true),
        (format!("?s ex:dayPlain ?d FILTER(?d = {DAY})"), 0, false),
        (
            "?s ex:dayPlain ?d FILTER(?d = \"2025-03-01\")".into(),
            16,
            false,
        ),
        (format!("?s ex:dayDate {DAY}"), 16, true),
        (format!("?s ex:dayPlain {DAY}"), 16, true),
        // Two columns at once.
        (
            format!("?s ex:nInteger 300 ; ex:dayDate ?d FILTER(?d = {DAY})"),
            8,
            true,
        ),
    ];
    let mut wrong = Vec::new();
    for (condition, rows, from_the_log) in &cases {
        let listed = sparql("?s", condition).await;
        let listed = listed["results"]["bindings"].as_array().unwrap().len();
        let stamps = store.find_events("fast-path outcome").len();
        let count = sparql("(COUNT(?s) AS ?c)", condition).await;
        let count = count["results"]["bindings"][0]["c"]["value"]
            .as_str()
            .unwrap()
            .to_string();
        let counted = counted_since(stamps) == ["proceed"];
        if listed != *rows || count != rows.to_string() || counted != *from_the_log {
            wrong.push(format!(
                "{condition}: lists {listed}, counts {count}, from the log: {counted}; \
                 expected {rows}, from the log: {from_the_log}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // The same from JSON-LD: a typed term counted from the log, an untyped
    // one a number does not equal.
    for (predicate, rows, from_the_log) in [("ex:nInteger", 8, true), ("ex:nPlain", 0, false)] {
        let stamps = store.find_events("fast-path outcome").len();
        let count = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": "typed:main",
                "select": ["(count ?s)"],
                "where": [{"@id": "?s", predicate: "?n"}, ["filter", "(= ?n 7)"]],
            }))
            .execute_formatted()
            .await
            .expect("a count from JSON-LD");
        assert_eq!(count, json!([[rows]]), "{predicate}");
        assert_eq!(
            counted_since(stamps) == ["proceed"],
            from_the_log,
            "{predicate}"
        );
    }
}

/// An aggregate folded over a join pushes the filter on the table it
/// aggregates: with the `west` partition's files gone, a query for the east
/// succeeds only if the scan of the orders never opens them.
#[tokio::test]
async fn a_joined_aggregate_pushes_the_filter_on_its_fact_table() {
    const FOLD: &str = "fused_r2rml_aggregate";
    let lake = tempfile::tempdir().unwrap();
    let lake_root = lake.path().canonicalize().unwrap();
    for table in ["fact_order", "dim_store"] {
        copy_dir_all(&fixtures().join(table), &lake_root.join(table));
    }
    std::fs::remove_dir_all(lake_root.join("fact_order/region=west")).unwrap();

    let fluree = FlureeBuilder::memory().build_memory();
    let mapping = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix f: <https://ns.flur.ee/db#> .
        <http://example.org/mapping#Store> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "dim_store" ; f:key ( "store_id" ) ] ;
            rr:subjectMap [ rr:template "http://example.org/store/{store_id}" ; rr:class ex:Store ] ;
            rr:predicateObjectMap [ rr:predicate ex:storeName ; rr:objectMap [ rr:column "name" ] ] .
        <http://example.org/mapping#Order> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "fact_order" ; f:key ( "order_id" ) ] ;
            rr:subjectMap [ rr:template "http://example.org/order/{order_id}" ; rr:class ex:Order ] ;
            rr:predicateObjectMap [ rr:predicate ex:total ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:region ; rr:objectMap [ rr:column "region" ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:store ; rr:objectMap [
                rr:parentTriplesMap <http://example.org/mapping#Store> ;
                rr:joinCondition [ rr:child "store_id" ; rr:parent "store_id" ] ] ] .
    "#;
    let mut config = DeltaCreateConfig::new("joined", lake_root.to_str().unwrap(), mapping);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree
        .create_delta_graph_source(config)
        .await
        .expect("registration reads the log, not the data");

    let (store, _tracing) = span_capture::init_test_tracing();
    let folded_since = |from: usize| {
        store.find_events("fast-path outcome")[from..]
            .iter()
            .filter(|e| e.fields.get("site").map(String::as_str) == Some(FOLD))
            .filter_map(|e| e.fields.get("outcome").cloned())
            .collect::<Vec<_>>()
    };
    // The one group a query answers with, having been folded.
    let run = |body: &'static str| {
        let fluree = fluree.clone();
        let folded_since = &folded_since;
        let store = store.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/>\n{}",
                body.replace("$FROM", "FROM <joined:main>")
            );
            let stamps = store.find_events("fast-path outcome").len();
            let result = fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .map_err(|e| e.to_string())?;
            assert_eq!(folded_since(stamps), ["proceed"], "{body}");
            let rows = result["results"]["bindings"].as_array().expect("bindings");
            assert_eq!(rows.len(), 1, "{body}: {result}");
            Ok::<_, String>((
                rows[0]["name"]["value"].as_str().unwrap().to_string(),
                rows[0]["n"]["value"].as_str().unwrap().to_string(),
            ))
        }
    };
    let east = |n: &str| Ok(("East shop".to_string(), n.to_string()));

    // Orders 3, 6 and 7 are the east's; 3 has no amount.
    assert_eq!(
        run(
            "SELECT ?name (COUNT(?o) AS ?n) $FROM WHERE { ?o ex:region ?r ; ex:store ?s . \
             ?s ex:storeName ?name FILTER(?r = \"east\") } GROUP BY ?name"
        )
        .await,
        east("3")
    );
    assert_eq!(
        run(
            "SELECT ?name (SUM(?t) AS ?n) $FROM WHERE { ?o ex:region \"east\" ; ex:total ?t ; \
             ex:store ?s . ?s ex:storeName ?name } GROUP BY ?name"
        )
        .await,
        east("1300")
    );

    // The same from JSON-LD.
    let stamps = store.find_events("fast-path outcome").len();
    let result = fluree
        .query_from()
        .jsonld(&json!({
            "@context": {"ex": "http://example.org/"},
            "from": "joined:main",
            "select": ["?name", "(count ?o)"],
            "where": [
                {"@id": "?o", "ex:region": "?r", "ex:store": {"ex:storeName": "?name"}},
                ["filter", "(= ?r \"east\")"],
            ],
            "groupBy": ["?name"],
        }))
        .execute_formatted()
        .await
        .expect("the east's orders, from JSON-LD");
    assert_eq!(result, json!([["East shop", 3]]));
    assert_eq!(folded_since(stamps), ["proceed"]);

    // A filter on the store is none on the orders: every file is read.
    let err = run(
        "SELECT ?name (COUNT(?o) AS ?n) $FROM WHERE { ?o ex:store ?s . \
                   ?s ex:storeName ?name FILTER(?name = \"East shop\") } GROUP BY ?name",
    )
    .await
    .expect_err("a scan of every order reads every file");
    assert!(err.contains("can no longer be read"), "{err}");
}

/// Queries share one handle per table, which remembers the last version it
/// read. With the older commits removed a log replay cannot succeed, so the
/// second query's answer shows both halves of the contract: what was read is
/// not read again, and a commit landing between two queries is still seen.
#[tokio::test]
async fn a_commit_between_two_queries_is_seen_without_replaying_the_log() {
    let lake = tempfile::tempdir().unwrap();
    let lake_root = lake.path().canonicalize().unwrap();
    copy_dir_all(
        &fixtures().join("partitioned"),
        &lake_root.join("partitioned"),
    );
    let log = lake_root.join("partitioned/_delta_log");
    let held = lake_root.join("held");
    std::fs::create_dir_all(&held).unwrap();
    let version_of = |name: &str| name.get(..20).and_then(|v| v.parse::<u64>().ok());
    for entry in std::fs::read_dir(&log).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if version_of(&name).is_some_and(|v| v >= 3) {
            std::fs::rename(entry.path(), held.join(&name)).unwrap();
        }
    }

    let fluree = FlureeBuilder::memory().build_memory();
    let mapping = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        <http://example.org/mapping#Sale> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "partitioned" ] ;
            rr:subjectMap [ rr:template "http://example.org/sale/{id}" ; rr:class ex:Sale ] ;
            rr:predicateObjectMap [ rr:predicate ex:saleId ; rr:objectMap [ rr:column "id" ; rr:datatype xsd:integer ] ] .
    "#;
    let mut config = DeltaCreateConfig::new("growing", lake_root.to_str().unwrap(), mapping);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree.create_delta_graph_source(config).await.unwrap();

    let ask = |body: &'static str| {
        let fluree = fluree.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/>\n{}",
                body.replace("$FROM", "FROM <growing:main>")
            );
            let answer = fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{body}: {e}"));
            let mut values: Vec<i64> = answer["results"]["bindings"]
                .as_array()
                .expect("bindings")
                .iter()
                .map(|b| b["v"]["value"].as_str().unwrap().parse().unwrap())
                .collect();
            values.sort_unstable();
            values
        }
    };
    const COUNT: &str = "SELECT (COUNT(?s) AS ?v) $FROM WHERE { ?s a ex:Sale }";
    const NEWEST: &str = "SELECT ?v $FROM WHERE { ?s ex:saleId ?v FILTER(?v >= 200) }";

    assert_eq!(ask(COUNT).await, [12]);
    assert_eq!(ask(NEWEST).await, [200, 201, 202, 203]);

    for entry in std::fs::read_dir(&log).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if version_of(&name).is_some_and(|v| v < 2) {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    assert_eq!(ask(COUNT).await, [12]);

    for entry in std::fs::read_dir(&held).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if version_of(&name) == Some(3) {
            std::fs::rename(held.join(&name), log.join(&name)).unwrap();
        }
    }
    assert_eq!(ask(COUNT).await, [16]);
    assert_eq!(ask(NEWEST).await, [200, 201, 202, 203, 300, 301, 302, 303]);
}

/// A cell that is no number as its mapped term sums as the generic pipeline
/// sums the term: a boolean or a date under a numeric datatype leaves the
/// aggregate unbound, where a fold reading the cells alone would answer 0.
#[tokio::test]
async fn an_aggregate_of_cells_that_are_no_numbers_is_the_terms() {
    let fluree = FlureeBuilder::memory().build_memory();
    let mapping = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix f: <https://ns.flur.ee/db#> .
        <http://example.org/mapping#Typed> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "types" ; f:key ( "id" ) ] ;
            rr:subjectMap [ rr:template "http://example.org/typed/{id}" ; rr:class ex:Typed ] ;
            rr:predicateObjectMap [ rr:predicate ex:flagAsDouble ; rr:objectMap [ rr:column "flag" ; rr:datatype xsd:double ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:flagAsInteger ; rr:objectMap [ rr:column "flag" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:dayAsDouble ; rr:objectMap [ rr:column "day" ; rr:datatype xsd:double ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:dayAsInteger ; rr:objectMap [ rr:column "day" ; rr:datatype xsd:integer ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:num ; rr:objectMap [ rr:column "num" ; rr:datatype xsd:integer ] ] .
    "#;
    let mut config = DeltaCreateConfig::new("untermed", fixtures().to_str().unwrap(), mapping);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree.create_delta_graph_source(config).await.unwrap();

    // The fold does answer where the cells are numbers.
    let summed = fluree
        .query_from()
        .sparql(
            "PREFIX ex: <http://example.org/> SELECT (COUNT(?v) AS ?n) (SUM(?v) AS ?t) \
             FROM <untermed:main> WHERE { ?s ex:num ?v }",
        )
        .execute_formatted()
        .await
        .unwrap();
    let row = &summed["results"]["bindings"][0];
    assert!(
        row["n"]["value"] != "0" && row.get("t").is_some(),
        "{summed}"
    );

    for predicate in [
        "flagAsDouble",
        "flagAsInteger",
        "dayAsDouble",
        "dayAsInteger",
    ] {
        let listed = fluree
            .query_from()
            .sparql(&format!(
                "PREFIX ex: <http://example.org/> SELECT ?v FROM <untermed:main> \
                 WHERE {{ ?s ex:{predicate} ?v }}"
            ))
            .execute_formatted()
            .await
            .unwrap();
        assert!(
            !listed["results"]["bindings"].as_array().unwrap().is_empty(),
            "{predicate} holds values"
        );
        let result = fluree
            .query_from()
            .sparql(&format!(
                "PREFIX ex: <http://example.org/> SELECT (SUM(?v) AS ?t) (AVG(?v) AS ?a) \
                 FROM <untermed:main> WHERE {{ ?s ex:{predicate} ?v }}"
            ))
            .execute_formatted()
            .await
            .unwrap();
        let rows = result["results"]["bindings"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "{predicate}: {result}");
        assert!(
            rows[0].get("t").is_none() && rows[0].get("a").is_none(),
            "{predicate}: {result}"
        );
        let result = fluree
            .query_from()
            .jsonld(&json!({
                "@context": {"ex": "http://example.org/"},
                "from": "untermed:main",
                "select": ["(sum ?v)", "(avg ?v)"],
                "where": {"@id": "?s", format!("ex:{predicate}"): "?v"},
            }))
            .execute_formatted()
            .await
            .unwrap();
        assert_eq!(result, json!([[null, null]]), "{predicate}");
    }
}
