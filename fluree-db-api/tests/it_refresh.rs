//! Integration tests for `Fluree::refresh()` with `min_t` support.
//!
//! Verifies:
//! - `min_t <= cached_t` returns `Current` once the nameservice confirms the cached ledger
//! - `AwaitTNotReached` error when `min_t` exceeds the ledger's `t`
//! - `LedgerManager::current_t()` returns correct values

#![cfg(feature = "native")]

use crate::support;
use crate::support::genesis_ledger_for_fluree;
use fluree_db_api::ledger_manager::{NotifyResult, RefreshOpts, RefreshResult};
use fluree_db_api::{ApiError, FlureeBuilder, IndexConfig};
use fluree_db_transact::{CommitOpts, TxnOpts};
use serde_json::json;

/// Helper: transact one insert and return the committed ledger state.
async fn insert_data(
    fluree: &support::MemoryFluree,
    ledger: fluree_db_api::LedgerState,
    label: &str,
) -> fluree_db_api::LedgerState {
    let txn = json!({
        "@context": { "ex": "http://example.org/" },
        "@graph": [{
            "@id": format!("ex:{label}"),
            "ex:name": label
        }]
    });
    fluree
        .insert_with_opts(
            ledger,
            &txn,
            TxnOpts::default(),
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 1_000_000_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await
        .expect("insert should succeed")
        .ledger
}

#[tokio::test]
async fn refresh_min_t_satisfied_returns_immediately() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/refresh-fast:main";

    // Create ledger and insert data so t >= 1
    let ledger0 = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let ledger1 = insert_data(&fluree, ledger0, "item1").await;
    let t = ledger1.t();
    assert!(t >= 1);

    // Load ledger into cache
    let _handle = fluree
        .ledger_cached(ledger_id)
        .await
        .expect("ledger_cached");

    // Refresh with min_t already satisfied — Current
    let result = fluree
        .refresh(ledger_id, RefreshOpts { min_t: Some(t) })
        .await
        .expect("refresh should succeed");

    assert_eq!(
        result,
        Some(RefreshResult {
            t,
            action: NotifyResult::Current,
        }),
        "should return Current when min_t is already satisfied by cache"
    );
}

#[tokio::test]
async fn refresh_min_t_below_cached_t_returns_immediately() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/refresh-below:main";

    // Create ledger and insert two items
    let ledger0 = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let ledger1 = insert_data(&fluree, ledger0, "item1").await;
    let ledger2 = insert_data(&fluree, ledger1, "item2").await;
    let t = ledger2.t();
    assert!(t >= 2);

    // Load into cache
    let _handle = fluree
        .ledger_cached(ledger_id)
        .await
        .expect("ledger_cached");

    // Refresh with min_t lower than cached t
    let result = fluree
        .refresh(ledger_id, RefreshOpts { min_t: Some(1) })
        .await
        .expect("refresh should succeed");

    assert_eq!(
        result,
        Some(RefreshResult {
            t,
            action: NotifyResult::Current,
        }),
        "should return Current when min_t < cached_t"
    );
}

#[tokio::test]
async fn refresh_min_t_not_reached_returns_error() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/refresh-not-reached:main";

    // Create ledger with one commit
    let ledger0 = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let ledger1 = insert_data(&fluree, ledger0, "item1").await;
    let t = ledger1.t();

    // Load into cache
    let _handle = fluree
        .ledger_cached(ledger_id)
        .await
        .expect("ledger_cached");

    // Request min_t far beyond what exists
    let unreachable_t = t + 100;
    let err = fluree
        .refresh(
            ledger_id,
            RefreshOpts {
                min_t: Some(unreachable_t),
            },
        )
        .await
        .expect_err("should fail when min_t is unreachable");

    match err {
        ApiError::AwaitTNotReached { requested, current } => {
            assert_eq!(requested, unreachable_t);
            assert_eq!(current, t);
        }
        other => panic!("expected AwaitTNotReached, got: {other:?}"),
    }
}

#[tokio::test]
async fn current_t_returns_none_when_not_cached() {
    let fluree = FlureeBuilder::memory().build_memory();
    let manager = fluree
        .ledger_manager()
        .expect("ledger_manager should be present");

    let t = manager
        .current_t(&fluree_db_api::LedgerId::parse("nonexistent:main").unwrap())
        .await;
    assert_eq!(t, None, "should return None for uncached ledger");
}

#[tokio::test]
async fn current_t_returns_correct_value_after_load() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/current-t:main";
    let manager = fluree
        .ledger_manager()
        .expect("ledger_manager should be present");

    // Create and commit data
    let ledger0 = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let ledger1 = insert_data(&fluree, ledger0, "item1").await;
    let expected_t = ledger1.t();

    // Load into cache
    let _handle = manager
        .get_or_load(&fluree_db_api::LedgerId::parse(ledger_id).unwrap())
        .await
        .expect("load");

    // current_t should reflect the cached state
    let t = manager
        .current_t(&fluree_db_api::LedgerId::parse(ledger_id).unwrap())
        .await;
    assert_eq!(
        t,
        Some(expected_t),
        "current_t should match the loaded ledger's t"
    );
}

/// Another process drops the ledger and creates a new one under its name,
/// at a lower t. Refreshing loads the new ledger rather than keep serving
/// the old; once the name is dropped again, reconciling removes it.
///
/// This instance's cache listener may still be handling its own earlier
/// events when the other process acts; finding the name absent, or taken by
/// the new ledger, it evicts or reloads the old one before the refresh does.
/// Whichever gets there, the old ledger is no longer served.
#[tokio::test]
async fn refresh_follows_a_ledger_created_under_the_name_elsewhere() {
    use fluree_db_api::ledger_manager::NsNotify;
    use fluree_db_api::{DropMode, LedgerId};

    let tmp = tempfile::TempDir::new().expect("tempdir");
    let open = || {
        FlureeBuilder::file(tmp.path().to_string_lossy().to_string())
            .without_indexing()
            .without_storage_lock()
            .build()
            .expect("build")
    };
    // Two handles on one store: neither hears the other's events.
    let (here, elsewhere) = (open(), open());
    let id = "it/refresh-replaced:main";
    let key = LedgerId::parse(id).unwrap();
    let tx = |label: &str| json!({"@context": {"ex": "http://example.org/"}, "@id": format!("ex:{label}"), "ex:name": label});

    let mut ledger = here.create_ledger(id).await.unwrap();
    for label in ["a1", "a2", "a3"] {
        ledger = here.insert(ledger, &tx(label)).await.unwrap().ledger;
    }
    here.ledger_cached(id).await.unwrap();
    let mgr = here.ledger_manager().expect("caching");
    assert_eq!(mgr.current_t(&key).await, Some(3));

    elsewhere
        .drop_ledger("it/refresh-replaced", DropMode::Hard)
        .await
        .unwrap();
    let ledger = elsewhere.create_ledger(id).await.unwrap();
    elsewhere.insert(ledger, &tx("b1")).await.unwrap();

    let refreshed = here
        .refresh(id, RefreshOpts::default())
        .await
        .unwrap()
        .expect("the name resolves");
    match refreshed.action {
        NotifyResult::Reloaded => assert_eq!(refreshed.t, 1),
        // The listener evicted it, or reloaded it, first.
        NotifyResult::NotLoaded | NotifyResult::Current => {}
        other => panic!("refresh: {other:?}"),
    }
    assert_eq!(
        here.ledger_cached(id).await.unwrap().snapshot().await.t,
        1,
        "the new ledger"
    );
    assert_eq!(mgr.current_t(&key).await, Some(1));

    elsewhere
        .drop_ledger("it/refresh-replaced", DropMode::Soft)
        .await
        .unwrap();
    let result = mgr
        .notify(NsNotify {
            ledger_id: key.clone(),
            record: None,
        })
        .await
        .unwrap();
    assert_eq!(result, NotifyResult::Evicted);
    assert_eq!(mgr.current_t(&key).await, None, "no longer cached");
}

/// The same, with a `min_t` the dropped ledger's cached state already meets:
/// the cached `t` says nothing about which ledger the name now holds. (The
/// cache listener may evict the old ledger first, as above: a refresh then
/// finds nothing cached, at `t` 0.)
#[tokio::test]
async fn refresh_with_min_t_follows_a_ledger_created_under_the_name_elsewhere() {
    use fluree_db_api::{DropMode, LedgerId};

    let tmp = tempfile::TempDir::new().expect("tempdir");
    let open = || {
        FlureeBuilder::file(tmp.path().to_string_lossy().to_string())
            .without_indexing()
            .without_storage_lock()
            .build()
            .expect("build")
    };
    let (here, elsewhere) = (open(), open());
    let id = "it/refresh-min-t-replaced:main";
    let key = LedgerId::parse(id).unwrap();
    let tx = |label: &str| json!({"@context": {"ex": "http://example.org/"}, "@id": format!("ex:{label}"), "ex:name": label});

    let mut ledger = here.create_ledger(id).await.unwrap();
    for label in ["a1", "a2", "a3"] {
        ledger = here.insert(ledger, &tx(label)).await.unwrap().ledger;
    }
    here.ledger_cached(id).await.unwrap();
    let mgr = here.ledger_manager().expect("caching");

    elsewhere
        .drop_ledger("it/refresh-min-t-replaced", DropMode::Soft)
        .await
        .unwrap();
    let ledger = elsewhere.create_ledger(id).await.unwrap();
    elsewhere.insert(ledger, &tx("b1")).await.unwrap();

    match here.refresh(id, RefreshOpts { min_t: Some(1) }).await {
        Ok(Some(refreshed)) => assert_eq!(refreshed.t, 1, "{refreshed:?}"),
        Err(fluree_db_api::ApiError::AwaitTNotReached { current: 0, .. }) => {
            assert_eq!(mgr.current_t(&key).await, None, "evicted by the listener");
        }
        other => panic!("refresh: {other:?}"),
    }
    assert_eq!(
        here.ledger_cached(id).await.unwrap().snapshot().await.t,
        1,
        "the new ledger"
    );
}

/// An instance that catches up on another's commit registers the commit's
/// strings against its index, as the commit did. The indexed `ex:a` and the
/// caught-up `ex:b` hold the same strings, and a query of the caught-up
/// state finds both: a plain literal, a language-tagged one, and one a
/// `FILTER` compares.
#[tokio::test]
async fn catch_up_matches_an_indexed_string_a_caught_up_commit_wrote() {
    use fluree_db_api::{GraphDb, QueryInput};

    let tmp = tempfile::TempDir::new().expect("tempdir");
    let path = tmp.path().to_string_lossy().to_string();
    let id = "it/refresh-catch-up-strings:main";
    {
        let seed = FlureeBuilder::file(path.clone()).build().expect("build");
        seed.create_ledger(id).await.expect("create");
        seed.graph(id)
            .transact()
            .sparql_update(
                r#"PREFIX ex: <http://example.org/ns/>
                   INSERT DATA {
                     ex:a ex:label "x" ; ex:name "nom"@fr ; ex:code "k" .
                     ex:other ex:label "y" ; ex:name "nom"@en ; ex:code "j" .
                   }"#,
            )
            .commit()
            .await
            .expect("seed");
        support::rebuild_and_publish_index(&seed, id).await;
    }
    let open = || {
        FlureeBuilder::file(path.clone())
            .without_indexing()
            .without_storage_lock()
            .build()
            .expect("build")
    };
    // Two handles on one store: neither hears the other's commits.
    let (here, elsewhere) = (open(), open());
    let cached = here.ledger_cached(id).await.expect("load");
    assert!(
        cached.snapshot().await.snapshot.range_provider.is_some(),
        "the index is attached"
    );

    elsewhere
        .graph(id)
        .transact()
        .sparql_update(
            r#"PREFIX ex: <http://example.org/ns/>
               INSERT DATA { ex:b ex:label "x" ; ex:name "nom"@fr ; ex:code "k" }"#,
        )
        .commit()
        .await
        .expect("commit elsewhere");

    let refreshed = here
        .refresh(id, RefreshOpts::default())
        .await
        .expect("refresh")
        .expect("the name resolves");
    assert_eq!(
        refreshed.action,
        NotifyResult::CommitsApplied { count: 1 },
        "caught up incrementally"
    );

    let ledger = cached.snapshot().await.to_ledger_state();
    let db = GraphDb::from_ledger_state(&ledger);
    let both = vec![
        "http://example.org/ns/a".to_string(),
        "http://example.org/ns/b".to_string(),
    ];
    for pattern in [
        r#"?s ex:label "x""#,
        r#"?s ex:name "nom"@fr"#,
        r#"?s ex:code ?c FILTER(?c = "k")"#,
    ] {
        let query = format!(
            "PREFIX ex: <http://example.org/ns/> SELECT ?s WHERE {{ {pattern} }} ORDER BY ?s"
        );
        let json = here
            .query(&db, QueryInput::Sparql(&query))
            .await
            .expect("query")
            .to_sparql_json(&db.snapshot)
            .expect("sparql json");
        let subjects: Vec<String> = json["results"]["bindings"]
            .as_array()
            .expect("bindings")
            .iter()
            .map(|row| row["s"]["value"].as_str().expect("subject").to_string())
            .collect();
        assert_eq!(subjects, both, "{pattern}");
    }
}
