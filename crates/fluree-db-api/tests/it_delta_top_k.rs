//! `ORDER BY … LIMIT` over a Delta source reads only the row groups that can
//! hold the answer. What a query read is taken from the process-wide count of
//! decoded rows, which is why this is its own test binary, with one test.
//!
//! Run with:
//!   cargo test -p fluree-db-api --features delta --test it_delta_top_k

#![cfg(all(feature = "delta", feature = "native"))]

use fluree_db_api::{DeltaCreateConfig, FlureeBuilder};
use fluree_db_delta::rows_decoded;

/// `deletion_vectors`: 4096 rows, `amount = id * 10`, in two files of five
/// row groups each, with ids 0, 1, 1023, 1024, 2047, 2048, 3071, 4094 and
/// 4095 deleted.
const MAPPING: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix f: <https://ns.flur.ee/db#> .
    @prefix ex: <http://example.org/> .
    @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

    <http://example.org/mapping#Reading>
        a rr:TriplesMap ;
        rr:logicalTable [ rr:tableName "deletion_vectors" ; f:key ( "id" ) ] ;
        rr:subjectMap [ rr:template "http://example.org/reading/{id}" ; rr:class ex:Reading ] ;
        rr:predicateObjectMap [ rr:predicate ex:value ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:integer ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:raw ; rr:objectMap [ rr:column "amount" ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:rounded ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:float ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:tiny ; rr:objectMap [ rr:column "amount" ; rr:datatype xsd:byte ] ] ;
        rr:predicateObjectMap [ rr:predicate ex:region ; rr:objectMap [ rr:column "region" ] ] .
"#;

#[tokio::test]
async fn order_by_limit_reads_only_the_row_groups_that_can_hold_the_answer() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../fluree-db-delta/tests/fixtures")
        .canonicalize()
        .expect("fixtures dir");
    std::env::set_var("FLUREE_ICEBERG_LOCAL_ROOTS", &root);
    let fluree = FlureeBuilder::memory().build_memory();
    let mut config = DeltaCreateConfig::new("delta-top", root.to_str().unwrap(), MAPPING);
    config.mapping_media_type = Some("text/turtle".to_string());
    fluree
        .create_delta_graph_source(config)
        .await
        .expect("create delta graph source");

    // The values a query returns, in its order, and how many rows it decoded.
    let run = |tail: &'static str| {
        let fluree = fluree.clone();
        async move {
            let sparql = format!(
                "PREFIX ex: <http://example.org/> SELECT ?v FROM <delta-top:main> \
                 WHERE {{ ?r a ex:Reading ; ex:value ?v {tail}"
            );
            let before = rows_decoded();
            let result = fluree
                .query_from()
                .sparql(&sparql)
                .execute_formatted()
                .await
                .unwrap_or_else(|e| panic!("{sparql}: {e}"));
            let values: Vec<i64> = result["results"]["bindings"]
                .as_array()
                .expect("bindings")
                .iter()
                .map(|row| row["v"]["value"].as_str().unwrap().parse().unwrap())
                .collect();
            (values, rows_decoded() - before)
        }
    };

    let (values, decoded) = run("} ORDER BY DESC(?v) LIMIT 3").await;
    assert_eq!(values, [40930, 40920, 40910]);
    assert!(decoded < 4096 / 4, "decoded {decoded} rows");

    let (values, decoded) = run("} ORDER BY ?v LIMIT 3 OFFSET 1").await;
    assert_eq!(values, [30, 40, 50]);
    assert!(decoded < 4096 / 4, "decoded {decoded} rows");

    // A filter drops rows after the reader has counted them, so the table
    // is read: every row but the nine its deletion vectors remove.
    let (values, decoded) = run("FILTER(?v != 40930) } ORDER BY DESC(?v) LIMIT 2").await;
    assert_eq!((values, decoded), (vec![40920, 40910], 4096 - 9));
    // The region is a partition column: the file of the greater one is
    // read, whole, since its rows tie. Five of its rows are deleted.
    let (values, decoded) = run("; ex:region ?g } ORDER BY DESC(?g) DESC(?v) LIMIT 2").await;
    assert_eq!((values, decoded), (vec![40930, 40910], 2048 - 5));
    // With no datatype the amounts are ordered as text, which the column's
    // statistics are not.
    let (values, decoded) = run("; ex:raw ?w } ORDER BY DESC(?w) LIMIT 2").await;
    assert_eq!((values, decoded), (vec![9990, 9980], 4096 - 9));
    // As `xsd:float`, two amounts the column tells apart can be one term,
    // which the query's next sort key then orders: the reader, comparing
    // amounts, would leave out the one that is behind.
    let (values, decoded) = run("; ex:rounded ?w } ORDER BY DESC(?w) ?v LIMIT 2").await;
    assert_eq!((values, decoded), (vec![40930, 40920], 4096 - 9));
    // Half the rows tie on the region. Which of the others the reader had
    // passed on before it knew they were behind differs from run to run, and
    // must not change which of the tied rows a page holds.
    let two_pages = run("; ex:region ?g } ORDER BY DESC(?g) LIMIT 100").await.0;
    for _ in 0..12 {
        let first = run("; ex:region ?g } ORDER BY DESC(?g) LIMIT 50").await.0;
        let second = run("; ex:region ?g } ORDER BY DESC(?g) LIMIT 50 OFFSET 50")
            .await
            .0;
        assert_eq!([first, second].concat(), two_pages);
    }
    // As `xsd:byte`, an amount past 127 is not a number to the engine, and
    // those sort as text.
    let (values, decoded) = run("; ex:tiny ?w } ORDER BY DESC(?w) ?v LIMIT 1").await;
    assert_eq!((values, decoded), (vec![9990], 4096 - 9));
}
