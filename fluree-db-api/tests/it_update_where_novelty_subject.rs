//! An update whose WHERE binds a subject minted since the last index: the
//! binding arrives as the id the dictionary novelty gave the subject, and
//! the templates need the subject it names.

#![cfg(feature = "native")]

use crate::support::normalize_rows;
use fluree_db_api::{FlureeBuilder, GraphDb, QueryInput, ReindexOptions};
use serde_json::json;

#[tokio::test]
async fn an_update_reads_novelty_only_subjects_from_its_where() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/update-where-novelty-subject:main";
    let context = json!({"ex": "http://example.org/"});
    fluree.create_ledger(ledger_id).await.expect("create");
    let handle = fluree.ledger_cached(ledger_id).await.expect("cache");
    fluree
        .stage(&handle)
        .insert(&json!({
            "@context": context,
            "@id": "ex:a", "ex:p": {"@id": "ex:b"}, "ex:label": "a"
        }))
        .execute()
        .await
        .expect("seed");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("index");
    fluree.disconnect_ledger(ledger_id).await;
    let handle = fluree.ledger_cached(ledger_id).await.expect("reload");

    // `ex:n1`, `ex:n2` and "n1" exist only in novelty.
    fluree
        .stage(&handle)
        .insert(&json!({
            "@context": context,
            "@id": "ex:n1", "ex:p": {"@id": "ex:n2"}, "ex:label": "n1"
        }))
        .execute()
        .await
        .expect("novelty");

    fluree
        .stage(&handle)
        .update(&json!({
            "@context": context,
            "where": {"@id": "?s", "ex:p": "?o", "ex:label": "?l"},
            "delete": {"@id": "?s", "ex:p": "?o"},
            "insert": {"@id": "?o", "ex:back": {"@id": "?s"}, "ex:from": "?l"}
        }))
        .execute()
        .await
        .expect("update");

    let view = GraphDb::from_ledger_state(&handle.snapshot().await.to_ledger_state());
    let rows = |query: serde_json::Value| {
        let (fluree, view) = (&fluree, &view);
        async move {
            let result = fluree
                .query(view, QueryInput::JsonLd(&query))
                .await
                .expect("query");
            normalize_rows(&result.to_jsonld(&view.snapshot).expect("to_jsonld"))
        }
    };
    assert_eq!(
        rows(json!({
            "@context": context,
            "select": ["?o", "?s", "?l"],
            "where": {"@id": "?o", "ex:back": "?s", "ex:from": "?l"}
        }))
        .await,
        normalize_rows(&json!([["ex:b", "ex:a", "a"], ["ex:n2", "ex:n1", "n1"]]))
    );
    assert!(rows(json!({
        "@context": context,
        "select": ["?s", "?o"],
        "where": {"@id": "?s", "ex:p": "?o"}
    }))
    .await
    .is_empty());
}
