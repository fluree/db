//! The install check every `build_client()` storage runs: a running client
//! installs the indexes it builds into the ledgers it has cached.

use fluree_db_api::{FlureeBuilder, TriggerIndexOptions};
use fluree_db_nameservice::{NameServiceEvent, SubscriptionScope};
use serde_json::json;
use std::time::Duration;

/// Each index a running client builds reaches the ledger it already has
/// cached, and its commits and indexes are announced on the event bus.
///
/// The cached handle is taken once and only its index `t` is read. A query
/// would also answer from novelty, and a reload would read the new index, so
/// neither can tell whether the running client installed it.
pub async fn assert_running_client_installs_its_indexes(builder: FlureeBuilder, ledger_id: &str) {
    let fluree = builder
        // Only the explicit triggers below build an index.
        .with_indexing_thresholds(64 * 1024 * 1024, 256 * 1024 * 1024)
        .build_client()
        .await
        .expect("build_client");
    fluree.create_ledger(ledger_id).await.expect("create");
    let cached = fluree.ledger_cached(ledger_id).await.expect("warm ledger");
    let mut events = fluree
        .event_bus()
        .subscribe(SubscriptionScope::All)
        .receiver;

    for round in 0..2 {
        let before = cached.index_t().await;
        let tx = json!({
            "@context": {"ex": "http://example.org/ns/"},
            "@graph": (0..20).map(|i| json!({
                "@id": format!("ex:person{round}-{i}"),
                "ex:name": format!("Person {i}")
            })).collect::<Vec<_>>()
        });
        let committed = fluree
            .graph(ledger_id)
            .transact()
            .insert(&tx)
            .commit()
            .await
            .expect("insert")
            .receipt
            .t;
        assert_eq!(
            cached.index_t().await,
            before,
            "round {round}: nothing is indexed before the trigger"
        );

        fluree
            .trigger_index(
                ledger_id,
                TriggerIndexOptions::default().with_timeout(60_000),
            )
            .await
            .expect("trigger_index");
        let published = fluree
            .nameservice()
            .lookup(ledger_id)
            .await
            .expect("nameservice lookup")
            .expect("record")
            .index_t;
        assert!(
            published >= committed && published > before,
            "round {round}: the nameservice has index {published}, after {before}, for commit {committed}"
        );

        let installed = tokio::time::timeout(Duration::from_secs(30), async {
            while cached.index_t().await < published {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            installed.is_ok(),
            "round {round}: the nameservice has index {published}, the running client still serves {}",
            cached.index_t().await
        );

        let (mut saw_commit, mut saw_index) = (false, false);
        while let Ok(event) = events.try_recv() {
            match event {
                NameServiceEvent::LedgerCommitPublished {
                    ledger_id: id,
                    commit_t,
                    ..
                } if id.as_str() == ledger_id => saw_commit |= commit_t == committed,
                NameServiceEvent::LedgerIndexPublished {
                    ledger_id: id,
                    index_t,
                    ..
                } if id.as_str() == ledger_id => saw_index |= index_t == published,
                _ => {}
            }
        }
        assert!(
            saw_commit,
            "round {round}: commit {committed} was announced"
        );
        assert!(saw_index, "round {round}: index {published} was announced");
    }
}
