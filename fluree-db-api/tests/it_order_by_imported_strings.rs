//! `ORDER BY` on a string over a bulk-imported ledger.
//!
//! An import assigns string ids in the order of the strings, and a sort
//! compares two of those by id. A string written since has an id past them:
//! it is ordered by its text, against the imported ones too, in novelty and
//! once an incremental build has indexed it.
#![cfg(feature = "native")]

use crate::support;
use fluree_db_api::{Fluree, FlureeBuilder, GraphDb};
use serde_json::{json, Value as JsonValue};
use tempfile::TempDir;

const EX: &str = "http://example.org/ns/";
const LEDGER: &str = "it/order-imported-strings:main";

/// `ex:s0..` named in `names`, all of kind `ex:K`.
async fn import(db_dir: &TempDir, names: &[&str]) -> Fluree {
    let src = TempDir::new().expect("source dir");
    let mut ttl = String::new();
    for (i, name) in names.iter().enumerate() {
        ttl.push_str(&format!(
            "<{EX}s{i}> <{EX}name> {name} ; <{EX}kind> <{EX}K> .\n"
        ));
    }
    std::fs::write(src.path().join("names.ttl"), ttl).expect("write ttl");
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .expect("build");
    fluree
        .create(LEDGER)
        .import(src.path())
        .threads(2)
        .memory_budget_mb(256)
        .execute()
        .await
        .expect("import");
    fluree
}

/// Write `ex:{subject}` named `name`, of kind `ex:K`.
async fn write(fluree: &Fluree, subject: &str, name: &str) {
    fluree
        .graph(LEDGER)
        .transact()
        .sparql_update(&format!(
            "INSERT DATA {{ <{EX}{subject}> <{EX}name> {name} ; <{EX}kind> <{EX}K> }}"
        ))
        .commit()
        .await
        .expect("write");
}

async fn names(fluree: &Fluree, db: &GraphDb, query: impl Into<JsonValue>) -> Vec<String> {
    let query: JsonValue = query.into();
    let result = match &query {
        JsonValue::String(sparql) => fluree.query(db, sparql.as_str()).await,
        jsonld => fluree.query(db, jsonld).await,
    }
    .expect("query");
    let rows = result
        .to_jsonld_async(db.as_graph_db_ref())
        .await
        .expect("format");
    rows.as_array()
        .expect("rows")
        .iter()
        .map(|row| match row {
            JsonValue::Array(cells) => cells[0].clone(),
            cell => cell.clone(),
        })
        .map(|cell| match cell {
            JsonValue::String(s) => s,
            JsonValue::Object(o) => o["@value"].as_str().expect("@value").to_string(),
            other => panic!("unexpected cell {other}"),
        })
        .collect()
}

/// The ledger's names in order, the first three, and the last four from the
/// end, in SPARQL and in JSON-LD. The join keeps the names encoded up to the
/// sort.
async fn check(fluree: &Fluree, expected: &[&str], state: &str) {
    let db = fluree.db(LEDGER).await.expect("db");
    let pattern = format!("?s <{EX}kind> <{EX}K> . ?s <{EX}name> ?n");
    let where_ = json!({ "@id": "?s", "ex:kind": { "@id": "ex:K" }, "ex:name": "?n" });
    let jsonld = |order: &str, limit: Option<usize>| {
        let mut query = json!({
            "@context": { "ex": EX },
            "select": ["?n"],
            "where": where_,
            "orderBy": order
        });
        if let Some(limit) = limit {
            query["limit"] = json!(limit);
        }
        query
    };
    let descending: Vec<&str> = expected.iter().rev().take(4).copied().collect();
    for (what, sparql, jsonld, want) in [
        (
            "all",
            format!("SELECT ?n WHERE {{ {pattern} }} ORDER BY ?n"),
            jsonld("?n", None),
            expected,
        ),
        (
            "first three",
            format!("SELECT ?n WHERE {{ {pattern} }} ORDER BY ?n LIMIT 3"),
            jsonld("?n", Some(3)),
            &expected[..3],
        ),
        (
            "last four",
            format!("SELECT ?n WHERE {{ {pattern} }} ORDER BY DESC(?n) LIMIT 4"),
            jsonld("(desc ?n)", Some(4)),
            &descending[..],
        ),
    ] {
        assert_eq!(
            names(fluree, &db, sparql).await,
            want,
            "{state}: {what}, SPARQL"
        );
        assert_eq!(
            names(fluree, &db, jsonld).await,
            want,
            "{state}: {what}, JSON-LD"
        );
    }
}

#[tokio::test]
async fn strings_written_since_an_import_order_by_their_text() {
    let db_dir = TempDir::new().expect("db dir");
    let fluree = import(&db_dir, &["\"b\"", "\"d\"", "\"f\"", "\"g\"@en", "\"h\""]).await;
    let imported = fluree.db(LEDGER).await.expect("db");
    let store = imported.binary_store().expect("store");
    assert!(store.lex_sorted_string_ids());
    let ordered = store.ordered_string_ids();
    assert!(ordered >= 5, "the import's strings: {ordered}");
    check(&fluree, &["b", "d", "f", "g", "h"], "imported").await;

    // Novelty over the import's index.
    for (subject, name) in [
        ("n1", "\"a\""),
        ("n2", "\"e\""),
        ("n3", "\"z\""),
        ("n4", "\"c\""),
    ] {
        write(&fluree, subject, name).await;
    }
    let with_novelty = ["a", "b", "c", "d", "e", "f", "g", "h", "z"];
    check(&fluree, &with_novelty, "novelty over the import").await;

    // Indexed by an incremental build: the import's ids are still the
    // ordered ones, and the root says how many there are.
    support::build_incrementally_and_publish_index(&fluree, LEDGER).await;
    fluree.disconnect_ledger(LEDGER).await;
    let built = fluree.db(LEDGER).await.expect("db");
    let store = built.binary_store().expect("store");
    assert!(!store.lex_sorted_string_ids());
    assert_eq!(store.ordered_string_ids(), ordered);
    check(&fluree, &with_novelty, "incrementally indexed").await;

    for (subject, name) in [("n5", "\"bb\""), ("n6", "\"0\""), ("n7", "\"i\"@fr")] {
        write(&fluree, subject, name).await;
    }
    let all = ["0", "a", "b", "bb", "c", "d", "e", "f", "g", "h", "i", "z"];
    check(&fluree, &all, "novelty over the incremental build").await;

    // A second build carries the count on, and a cold open reads it.
    support::build_incrementally_and_publish_index(&fluree, LEDGER).await;
    drop(fluree);
    let fluree = FlureeBuilder::file(db_dir.path().to_string_lossy().to_string())
        .without_indexing()
        .without_storage_lock()
        .build()
        .expect("cold open");
    let reopened = fluree.db(LEDGER).await.expect("db");
    assert_eq!(
        reopened.binary_store().expect("store").ordered_string_ids(),
        ordered
    );
    check(&fluree, &all, "two builds, cold open").await;
}
