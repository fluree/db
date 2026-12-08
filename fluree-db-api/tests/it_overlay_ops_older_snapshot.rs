//! A view taken before a commit keeps reading its own state after queries on
//! the newer state: a value the newer dictionary can name and the older one
//! cannot is translated for each.

#![cfg(feature = "native")]

use fluree_db_api::{Fluree, FlureeBuilder, GraphDb, LedgerHandle, QueryInput, ReindexOptions};
use serde_json::{json, Value};

const LEDGER: &str = "overlay-ops-older-snapshot:main";

fn ctx() -> Value {
    json!({
        "ex": "http://example.org/",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    })
}

fn duration(days: usize) -> Value {
    json!({"@value": format!("P{days}D"), "@type": "xsd:duration"})
}

async fn view(handle: &LedgerHandle) -> GraphDb {
    GraphDb::from_ledger_state(&handle.snapshot().await.to_ledger_state())
}

/// The join that probes `ex:lasts` per subject.
async fn join(fluree: &Fluree, view: &GraphDb) -> fluree_db_api::Result<Vec<String>> {
    let q = json!({
        "@context": ctx(),
        "select": ["?s", "?d"],
        "where": {"@id": "?s", "ex:tag": "shared", "ex:lasts": "?d"}
    });
    let out = fluree.query(view, QueryInput::JsonLd(&q)).await?;
    let rows = out.to_jsonld(&view.snapshot).expect("jsonld");
    let mut rows: Vec<String> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|r| format!("{}={}", r[0].as_str().expect("iri"), r[1]))
        .collect();
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn an_older_view_is_not_served_a_newer_dictionarys_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .expect("build");
    let ledger = fluree.create_ledger(LEDGER).await.expect("create");
    let seed: Vec<Value> = (0..25)
        .map(|i| {
            json!({
                "@id": format!("ex:item{i}"),
                "ex:tag": "shared",
                "ex:lasts": duration(i + 1)
            })
        })
        .collect();
    fluree
        .insert(ledger, &json!({"@context": ctx(), "@graph": seed}))
        .await
        .expect("seed");
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");
    let handle = fluree.ledger_cached(LEDGER).await.expect("handle");

    // A duration the index has no text for: no dictionary names it yet.
    fluree
        .stage(&handle)
        .insert(&json!({
            "@context": ctx(),
            "@id": "ex:item99",
            "ex:tag": "shared",
            "ex:lasts": duration(99)
        }))
        .execute()
        .await
        .expect("novel duration");
    // Taken now and first read after the next commit.
    let older = view(&handle).await;

    // The next commit writes that text as a string, so its dictionary does.
    fluree
        .stage(&handle)
        .insert(&json!({"@context": ctx(), "@id": "ex:note", "ex:text": "P99D"}))
        .execute()
        .await
        .expect("same text as a string");
    // The newer state translates the duration through that string. Its own
    // answer is not this test's subject.
    let _ = join(&fluree, &view(&handle).await).await;

    let rows = join(&fluree, &older).await.expect("the older view");
    assert_eq!(rows.len(), 26, "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.starts_with("ex:item99=") && row.contains("P99D")),
        "{rows:?}"
    );
}
