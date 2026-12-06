//! Reproduction: new namespace introduced after binary index is attached.
//!
//! This demonstrates a subtle mismatch between:
//! - The in-memory `LedgerSnapshot.namespace_codes` (updated by commit deltas), and
//! - The already-attached `BinaryIndexStore` namespace table / prefix trie (built from the index root)
//!
//! When a new namespace is introduced *after* indexing and the binary store stays attached,
//! queries that bind IRIs in the new namespace can incorrectly return empty results because
//! the binary scan path normalizes bound SIDs through the store's namespace table.
//!
//! Run with:
//!   cargo test -p fluree-db-api --test grp_import it_namespace_new_after_index --features native

#![cfg(feature = "native")]

use crate::support;
use fluree_db_api::{FlureeBuilder, ReindexOptions};
use fluree_db_ledger::TypeErasedStore;
use serde_json::json;

#[tokio::test]
async fn query_bound_iri_in_new_namespace_after_index_returns_row() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index:main";

    // Commit t=1: introduce namespace A and some data.
    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [
            { "@id": "a:thing1", "a:val": "seed" }
        ]
    });
    let r1 = fluree.insert(ledger0, &tx1).await.unwrap();
    assert_eq!(r1.receipt.t, 1);

    // Build the binary index at t=1 (binary store contains ns A in its prefix trie).
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");

    // Load a fresh LedgerState with an attached binary store + range provider.
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let ledger_indexed = handle.snapshot().await.to_ledger_state();
    assert!(
        ledger_indexed.snapshot.range_provider.is_some(),
        "expected binary range_provider after reindex"
    );
    assert!(
        ledger_indexed.binary_store.is_some(),
        "expected binary_store after reindex"
    );

    // Commit t=2: introduce a NEW namespace B and data that uses it.
    // IMPORTANT: we keep using the same loaded ledger state (binary store stays attached).
    let tx2 = json!({
        "@context": { "b": "http://example.org/b/" },
        "@graph": [
            { "@id": "b:thing2", "b:name": "Thing 2" }
        ]
    });
    let r2 = fluree.insert(ledger_indexed, &tx2).await.unwrap();
    assert_eq!(r2.receipt.t, 2);
    let ledger2 = r2.ledger;

    // Sanity: snapshot namespace codes now include the new prefix.
    let b_prefix = "http://example.org/b/";
    let Some((&b_code, _)) = ledger2
        .snapshot
        .namespaces()
        .iter()
        .find(|(_, p)| p.as_str() == b_prefix)
    else {
        panic!("expected snapshot to contain namespace prefix {b_prefix}");
    };

    // Sanity: the attached binary store is still based on the index root and does NOT know code B.
    let store = extract_binary_store_ref(&ledger2.binary_store).expect("downcast binary store");
    assert!(
        !store.namespace_codes().contains_key(&b_code),
        "expected binary store to be missing newly introduced namespace code; code={b_code}"
    );

    // Regression: a query with bound IRIs in namespace B should return 1 row.
    let sparql = r"
        PREFIX b: <http://example.org/b/>
        SELECT ?name WHERE {
          b:thing2 b:name ?name .
        }
    ";
    let rows = support::query_sparql(&fluree, &ledger2, sparql)
        .await
        .unwrap()
        .to_jsonld_async(ledger2.as_graph_db_ref(0))
        .await
        .unwrap();

    assert_eq!(
        rows.as_array().map(std::vec::Vec::len).unwrap_or(0),
        1,
        "expected 1 row for ns B data"
    );
}

#[tokio::test]
async fn query_predicate_var_in_new_namespace_after_index_preserves_prefix() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index-pvar:main";

    // Commit t=1: introduce namespace A and some data.
    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [
            { "@id": "a:thing1", "a:val": "seed" }
        ]
    });
    let _r1 = fluree.insert(ledger0, &tx1).await.unwrap();

    // Build the binary index at t=1.
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");

    // Load a fresh LedgerState with an attached binary store.
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let ledger_indexed = handle.snapshot().await.to_ledger_state();
    assert!(
        ledger_indexed.binary_store.is_some(),
        "expected binary_store"
    );

    // Commit t=2: introduce NEW namespace B with a novel predicate.
    let tx2 = json!({
        "@context": { "b": "http://example.org/b/" },
        "@graph": [
            { "@id": "b:thing2", "b:name": "Thing 2" }
        ]
    });
    let ledger2 = fluree.insert(ledger_indexed, &tx2).await.unwrap().ledger;

    // Query with predicate variable, but FILTER by subject constant.
    // This exercises binary-scan cursor + overlay ops translation, not overlay-only fallback.
    let sparql = r"
        PREFIX b: <http://example.org/b/>
        SELECT ?p ?o WHERE {
          ?s ?p ?o .
          FILTER(?s = b:thing2)
        }
    ";
    let result = support::query_sparql(&fluree, &ledger2, sparql)
        .await
        .unwrap();
    let jsonld = result.to_jsonld(&ledger2.snapshot).expect("to_jsonld");

    assert_eq!(jsonld, json!([["b:name", "Thing 2"]]));
}

#[tokio::test]
async fn query_subject_and_predicate_vars_in_new_namespace_after_index_preserves_prefixes() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index-spvar:main";

    // Commit t=1: namespace A and one fact, then index.
    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [
            { "@id": "a:thing1", "a:val": "seed" }
        ]
    });
    let _ = fluree.insert(ledger0, &tx1).await.unwrap();
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");

    // Load indexed ledger state, then commit t=2 with new namespace B.
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let ledger_indexed = handle.snapshot().await.to_ledger_state();
    let tx2 = json!({
        "@context": { "b": "http://example.org/b/" },
        "@graph": [
            { "@id": "b:thing2", "b:name": "Thing 2" }
        ]
    });
    let ledger2 = fluree.insert(ledger_indexed, &tx2).await.unwrap().ledger;

    // Fully-variable pattern + filter by literal to select the novelty row.
    let sparql = r#"
        PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
        SELECT ?s ?p WHERE {
          ?s ?p ?o .
          FILTER(?o = "Thing 2")
        }
    "#;
    let result = support::query_sparql(&fluree, &ledger2, sparql)
        .await
        .unwrap();
    let jsonld = result.to_jsonld(&ledger2.snapshot).expect("to_jsonld");

    assert_eq!(
        jsonld,
        json!([["http://example.org/b/thing2", "http://example.org/b/name"]])
    );
}

/// Regression test for fluree/db-r#145:
/// After reindex + new namespace commit, a fresh load from the commit chain
/// must resolve post-index namespace codes correctly in JSON-LD output.
///
/// This is the RELOAD variant of the tests above — it uses `fluree.ledger()`
/// (fresh nameservice + commit chain load) rather than the in-memory cached
/// handle. The bug was that `RuntimeSmallDicts` were created un-seeded during
/// `load_with_store()` and passed to `BinaryRangeProvider` before being
/// reseeded, causing novelty predicate IDs to collide with persisted p_ids.
#[tokio::test]
async fn reload_after_new_namespace_commit_resolves_correctly() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index-reload:main";

    // t=1: insert with namespace A
    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [{ "@id": "a:thing1", "a:name": "hello" }]
    });
    let _r1 = fluree.insert(ledger0, &tx1).await.unwrap();

    // Reindex — namespace A is now in the binary index
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let l_indexed = handle.snapshot().await.to_ledger_state();

    // t=2: insert with NEW namespace B (not in binary index)
    let tx2 = json!({
        "@context": { "a": "http://example.org/a/", "b": "http://example.org/b/" },
        "@graph": [{ "@id": "a:thing1", "b:color": "blue" }]
    });
    let _r2 = fluree.insert(l_indexed, &tx2).await.unwrap();

    // Reload fresh from nameservice (bypasses cache — simulates cold start)
    let reloaded = fluree
        .ledger(ledger_id)
        .await
        .expect("reload from commit chain");

    let query = json!({
        "@context": { "a": "http://example.org/a/", "b": "http://example.org/b/" },
        "select": { "a:thing1": ["*"] }
    });
    let result = support::query_jsonld(&fluree, &reloaded, &query)
        .await
        .unwrap()
        .to_jsonld_async(reloaded.as_graph_db_ref(0))
        .await
        .unwrap();

    let thing = &result[0];
    assert_eq!(
        thing["b:color"], "blue",
        "Post-index namespace data should resolve correctly after reload. Got: {thing}"
    );
    assert_eq!(thing["a:name"], "hello");
}

/// FileStorage variant of the reload test above.
/// Drops the entire Fluree instance and creates a fresh one from the same
/// directory — a true cold-start that goes through the full file-backed
/// nameservice lookup → commit chain walk → binary index load path.
#[tokio::test]
async fn reload_file_storage_after_new_namespace_commit_resolves_correctly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("build file-backed Fluree");

    let ledger_id = "it/ns-new-after-index-file-reload:main";
    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();

    // t=1: insert with namespace A
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [{ "@id": "a:thing1", "a:name": "hello" }]
    });
    let _r1 = fluree.insert(ledger0, &tx1).await.unwrap();

    // Reindex — namespace A is now in the binary index on disk
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let l_indexed = handle.snapshot().await.to_ledger_state();

    // t=2: insert with NEW namespace B (not in binary index)
    let tx2 = json!({
        "@context": { "a": "http://example.org/a/", "b": "http://example.org/b/" },
        "@graph": [{ "@id": "a:thing1", "b:color": "blue" }]
    });
    let _r2 = fluree.insert(l_indexed, &tx2).await.unwrap();

    // Drop everything — true cold start
    drop(handle);
    drop(fluree);

    // Fresh Fluree instance from the same directory
    let fluree2 = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .build()
        .expect("rebuild file-backed Fluree");
    let reloaded = fluree2
        .ledger(ledger_id)
        .await
        .expect("reload from file storage");

    let query = json!({
        "@context": { "a": "http://example.org/a/", "b": "http://example.org/b/" },
        "select": { "a:thing1": ["*"] }
    });
    let result = support::query_jsonld(&fluree2, &reloaded, &query)
        .await
        .unwrap()
        .to_jsonld_async(reloaded.as_graph_db_ref(0))
        .await
        .unwrap();

    let thing = &result[0];
    assert_eq!(
        thing["b:color"], "blue",
        "Post-index namespace data should resolve correctly after file storage reload. Got: {thing}"
    );
    assert_eq!(thing["a:name"], "hello");
}

fn extract_binary_store_ref(
    binary_store: &Option<TypeErasedStore>,
) -> Option<&fluree_db_binary_index::BinaryIndexStore> {
    let te = binary_store.as_ref()?;
    // `TypeErasedStore` stores the *inner* `BinaryIndexStore` as an `Arc<dyn Any>`.
    // We only need a shared reference for inspection.
    te.0.downcast_ref::<fluree_db_binary_index::BinaryIndexStore>()
}

#[tokio::test]
async fn cached_handle_query_after_new_namespace_commit_still_works() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index-cached:main";

    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [
            { "@id": "a:thing1", "a:val": "seed" }
        ]
    });
    let _ = fluree.insert(ledger0, &tx1).await.unwrap();

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");

    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let before = handle.snapshot().await.to_ledger_state();
    let before_store =
        extract_binary_store_ref(&before.binary_store).expect("binary store before namespace tx");
    let before_store_id = before_store.store_id();

    let tx2 = json!({
        "@context": { "b": "http://example.org/b/" },
        "@graph": [
            { "@id": "b:thing2", "b:name": "Thing 2" }
        ]
    });
    let _out = fluree.stage(&handle).insert(&tx2).execute().await.unwrap();

    // Re-read through the cached handle. This is the path that can retain a
    // stale binary store after commit-time namespace changes.
    let cached = handle.snapshot().await.to_ledger_state();
    let store = extract_binary_store_ref(&cached.binary_store).expect("cached binary store");
    assert!(
        store
            .namespace_codes()
            .values()
            .all(|p| p != "http://example.org/b/"),
        "namespace-only commit should not reload/augment the binary store itself"
    );
    assert_eq!(
        store.store_id(),
        before_store_id,
        "namespace-only commit should preserve the attached binary store identity"
    );

    let sparql = r#"
        PREFIX b: <http://example.org/b/>
        SELECT ?s ?name WHERE {
          ?s ?p ?o .
          ?s b:name ?name .
          FILTER(?o = "Thing 2")
        }
    "#;
    let result = support::query_sparql(&fluree, &cached, sparql)
        .await
        .unwrap();
    let jsonld = result.to_jsonld(&cached.snapshot).expect("to_jsonld");

    assert_eq!(jsonld, json!([["b:thing2", "Thing 2"]]));
}

/// FILTER and BIND read a subject or IRI object in a namespace first used
/// after the index was built, on predicates the index already holds.
#[tokio::test]
async fn filter_and_bind_read_terms_in_new_namespace_after_index() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/ns-new-after-index-readers:main";

    let ledger0 = fluree.create_ledger(ledger_id).await.unwrap();
    let tx1 = json!({
        "@context": { "a": "http://example.org/a/" },
        "@graph": [
            { "@id": "a:thing1", "a:val": "seed", "a:link": { "@id": "a:thing0" } },
            { "@id": "a:thing0", "a:back": { "@id": "a:thing1" } }
        ]
    });
    let _ = fluree.insert(ledger0, &tx1).await.unwrap();
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex at t=1");
    let handle = fluree.ledger_cached(ledger_id).await.unwrap();
    let ledger_indexed = handle.snapshot().await.to_ledger_state();
    assert!(
        ledger_indexed.binary_store.is_some(),
        "expected binary_store"
    );

    let tx2 = json!({
        "@context": { "a": "http://example.org/a/", "b": "http://example.org/b/" },
        "@graph": [
            { "@id": "a:thing1", "a:link": { "@id": "b:thing2" } },
            { "@id": "b:thing2", "a:back": { "@id": "a:thing1" } }
        ]
    });
    let ledger2 = fluree.insert(ledger_indexed, &tx2).await.unwrap().ledger;

    // (label, WHERE body, the one projected var, the expected values)
    let cases = [
        (
            "?s = b:thing2",
            "?s a:back ?o FILTER(?s = b:thing2)",
            "?s",
            vec!["b:thing2"],
        ),
        (
            "?s != b:thing2",
            "?s a:back ?o FILTER(?s != b:thing2)",
            "?s",
            vec!["a:thing0"],
        ),
        (
            "?o = b:thing2",
            "?s a:link ?o FILTER(?o = b:thing2)",
            "?o",
            vec!["b:thing2"],
        ),
        (
            "STRSTARTS(STR(?s))",
            "?s a:back ?o FILTER(STRSTARTS(STR(?s), \"http://example.org/b/\"))",
            "?s",
            vec!["b:thing2"],
        ),
        (
            "STR(?o)",
            "?s a:link ?o FILTER(STR(?o) = \"http://example.org/b/thing2\")",
            "?o",
            vec!["b:thing2"],
        ),
        (
            "BIND(STR(?s))",
            "?s a:back ?o BIND(STR(?s) AS ?x)",
            "?x",
            vec!["http://example.org/a/thing0", "http://example.org/b/thing2"],
        ),
        (
            "projection",
            "?s a:back ?o",
            "?s",
            vec!["a:thing0", "b:thing2"],
        ),
    ];
    let mut failures = Vec::new();
    for (label, body, var, expected) in cases {
        let sparql = format!(
            "PREFIX a: <http://example.org/a/>
             PREFIX b: <http://example.org/b/>
             SELECT {var} WHERE {{ {body} }}"
        );
        let rows = match support::query_sparql(&fluree, &ledger2, &sparql).await {
            Ok(result) => result.to_jsonld(&ledger2.snapshot).expect("to_jsonld"),
            Err(e) => {
                failures.push(format!("{label}: {e}"));
                continue;
            }
        };
        let mut got: Vec<String> = rows
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| row[0].as_str().expect("one string per row").to_string())
            .collect();
        got.sort();
        if got != expected {
            failures.push(format!("{label}: got {got:?}, expected {expected:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
