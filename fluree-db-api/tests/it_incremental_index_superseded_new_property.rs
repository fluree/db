//! An incremental build keeps the replaced values of a property that is new
//! since the last index.
//!
//! The base index holds one property. A window then gives a second property a
//! value and replaces it. The replaced value sorts before the live one, so the
//! build filed it under the leaflet of the property before it, and readers,
//! which skip a leaflet by its property, found nothing at the earlier `t`.

use fluree_db_api::{FlureeBuilder, TimeSpec, TriggerIndexOptions};
use serde_json::json;

const LEDGER: &str = "it/incremental-superseded-new-property:main";

async fn bindings(fluree: &fluree_db_api::Fluree, t: i64, sparql: &str) -> usize {
    let result = fluree
        .graph_at(LEDGER, TimeSpec::AtT(t))
        .query()
        .sparql(sparql)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("{sparql}: {e}"));
    result["results"]["bindings"]
        .as_array()
        .unwrap_or_else(|| panic!("no bindings in {result}"))
        .len()
}

/// Insert, index, give a new property a value at t=2, replace it at t=3, and
/// index again: the value at t=2 is still found by its property, by its value,
/// and by its value alone.
#[tokio::test]
async fn replaced_value_of_a_new_property_is_found_at_its_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .with_indexing_thresholds(1 << 30, 1 << 31)
        .build_async()
        .await
        .expect("file fluree");
    let ledger = fluree.create_ledger(LEDGER).await.expect("create");
    fluree
        .insert_turtle(ledger, r#"<urn:x:other> <urn:x:kind> "other" ."#)
        .await
        .expect("insert");
    fluree
        .trigger_index(LEDGER, TriggerIndexOptions::default())
        .await
        .expect("first index");
    for value in ["first", "second"] {
        let data = json!({"@id": "urn:x:item", "urn:x:name": value});
        fluree
            .upsert(fluree.ledger(LEDGER).await.expect("load"), &data)
            .await
            .expect("upsert");
    }
    fluree
        .trigger_index(LEDGER, TriggerIndexOptions::default())
        .await
        .expect("second index");

    for (what, query, at, expected) in [
        (
            "by property",
            "SELECT ?n WHERE { ?i <urn:x:name> ?n }",
            2,
            1,
        ),
        (
            "by subject",
            "SELECT ?n WHERE { <urn:x:item> <urn:x:name> ?n }",
            2,
            1,
        ),
        (
            "by value",
            "SELECT ?i WHERE { ?i <urn:x:name> \"first\" }",
            2,
            1,
        ),
        (
            "by value alone",
            "SELECT ?p WHERE { ?i ?p \"first\" }",
            2,
            1,
        ),
        (
            "replaced, now",
            "SELECT ?i WHERE { ?i <urn:x:name> \"first\" }",
            3,
            0,
        ),
        (
            "current",
            "SELECT ?i WHERE { ?i <urn:x:name> \"second\" }",
            3,
            1,
        ),
    ] {
        assert_eq!(
            bindings(&fluree, at, query).await,
            expected,
            "{what} at t={at}"
        );
    }
}
