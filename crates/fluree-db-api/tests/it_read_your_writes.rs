//! Regression test for issue #1330: `fluree.db()` must reflect commits made
//! through the owned-state API even when a handle was already cached by an
//! earlier `db()` call.
//!
//! The owned-state path (`insert`/`update`/`transact(ledger, ...)`) commits and
//! publishes to the nameservice but returns a new `LedgerState`; before the fix
//! it never wrote that state back into the `LedgerManager` cache, so a later
//! `db()` served the pre-commit view (a read-your-writes violation).

#![cfg(feature = "native")]

use crate::support;
use crate::support::genesis_ledger_for_fluree;
use fluree_db_api::{FlureeBuilder, QueryInput};
use serde_json::json;

fn ctx() -> serde_json::Value {
    json!({ "ex": "http://example.org/ns/" })
}

async fn names(fluree: &support::MemoryFluree, ledger_id: &str) -> Vec<serde_json::Value> {
    let view = fluree.db(ledger_id).await.expect("db view");
    let query = r"PREFIX ex: <http://example.org/ns/>
        SELECT ?name WHERE { ?s ex:name ?name } ORDER BY ?name";
    let result = fluree
        .query(&view, QueryInput::Sparql(query))
        .await
        .expect("query");
    let jsonld = result.to_jsonld(&view.snapshot).expect("to_jsonld");
    support::normalize_rows(&jsonld)
}

#[tokio::test]
async fn db_reflects_owned_commit_after_cached_read() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/read-your-writes:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let receipt = fluree
        .insert(
            ledger,
            &json!({ "@context": ctx(), "@id": "ex:alice", "ex:name": "alice" }),
        )
        .await
        .expect("insert alice");

    // First read populates the ledger-manager cache.
    let after_first = names(&fluree, ledger_id).await;
    assert_eq!(
        after_first.len(),
        1,
        "alice should be visible: {after_first:?}"
    );

    // Commit again through the owned-state API: the new state must be written
    // back into the cache so the next db() observes it.
    let receipt = fluree
        .insert(
            receipt.ledger,
            &json!({ "@context": ctx(), "@id": "ex:bob", "ex:name": "bob" }),
        )
        .await
        .expect("insert bob");

    let after_second = names(&fluree, ledger_id).await;
    assert_eq!(
        after_second.len(),
        2,
        "db() must reflect the bob commit (read-your-writes); got {after_second:?}"
    );

    // A third commit on top — the cache must keep advancing, not stick at t=2.
    let _receipt = fluree
        .insert(
            receipt.ledger,
            &json!({ "@context": ctx(), "@id": "ex:carol", "ex:name": "carol" }),
        )
        .await
        .expect("insert carol");

    let after_third = names(&fluree, ledger_id).await;
    assert_eq!(
        after_third.len(),
        3,
        "db() must reflect the carol commit; got {after_third:?}"
    );
}

/// An owned-state commit that returns while the ledger is loading, after the
/// load read the nameservice: the writer's next read joins that load, and it
/// sees the commit, with no `refresh` between them.
#[tokio::test(flavor = "multi_thread")]
async fn db_reflects_owned_commit_made_during_a_load() {
    use crate::race_nameservice::PausingNameService;
    use fluree_db_api::{LedgerManagerConfig, NameServiceMode};
    use std::sync::Arc;

    let storage = fluree_db_core::MemoryStorage::new();
    let inner = Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let setup = FlureeBuilder::memory()
        .build_with(storage.clone(), NameServiceMode::ReadWrite(inner.clone()));
    let ledger = setup.create_ledger("mydb").await.expect("create");
    setup
        .insert(
            ledger,
            &json!({ "@context": ctx(), "@id": "ex:alice", "ex:name": "alice" }),
        )
        .await
        .expect("insert alice");

    let pause = Arc::new(PausingNameService::new(inner));
    let fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(LedgerManagerConfig::default())
        .build_with(storage, NameServiceMode::ReadWrite(pause.clone()));
    // A state held outside the cache, which the cache has not loaded.
    let held = fluree.ledger("mydb:main").await.expect("ledger");
    pause.pause_after_next_lookup();
    let loading = {
        let fluree = fluree.clone();
        tokio::spawn(async move { fluree.ledger_cached("mydb:main").await.map(drop) })
    };
    pause.entered.notified().await;
    let writing = {
        let (fluree, pause) = (fluree.clone(), Arc::clone(&pause));
        tokio::spawn(async move {
            fluree
                .insert(
                    held,
                    &json!({ "@context": ctx(), "@id": "ex:bob", "ex:name": "bob" }),
                )
                .await
                .expect("insert bob");
            // Once the load lands, it reads the record again to catch up on
            // what it missed. Holding that read leaves the state the load
            // read in place for a read that joined it.
            pause.pause_after_next_lookup();
            let read = fluree.ledger_cached("mydb:main").await.expect("read");
            read.snapshot().await.to_ledger_state().t()
        })
    };
    // Time for the insert to commit. Without the wait for the load, it would
    // return now, and its read would join the load, which read `t` 1.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    pause.resume.notify_one();
    let read_t = writing.await.unwrap();
    // Release the load's catch-up, if it was held.
    pause.resume.notify_one();
    loading.await.unwrap().expect("load");

    assert_eq!(read_t, 2);
    assert_eq!(
        names(&fluree, "mydb:main").await,
        [json!(["alice"]), json!(["bob"])]
    );
}
