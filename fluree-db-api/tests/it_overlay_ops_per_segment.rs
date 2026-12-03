//! A predicate's novelty is translated to index ids once per commit segment:
//! a query after one more commit translates that commit's flakes, and reads
//! the earlier commits' from what the store keeps.

#![cfg(feature = "native")]

#[path = "support/span_capture.rs"]
mod span_capture;

use fluree_db_api::{Fluree, FlureeBuilder, GraphDb, LedgerHandle, QueryInput, ReindexOptions};
use serde_json::{json, Value};

const LEDGER: &str = "overlay-ops-per-segment:main";
const ASSEMBLED: &str = "overlay ops: assembled from segments";

fn ctx() -> Value {
    json!({ "ex": "http://example.org/" })
}

fn seed() -> Value {
    let nodes: Vec<Value> = (0..25)
        .map(|i| {
            json!({
                "@id": format!("ex:item{i}"),
                "@type": "ex:Item",
                "ex:rank": i as i64,
                "ex:tag": "shared"
            })
        })
        .collect();
    json!({ "@context": ctx(), "@graph": nodes })
}

/// Commits through the cached handle, as the server does: the handle keeps
/// its store and appends a novelty segment.
async fn set_rank(fluree: &Fluree, handle: &LedgerHandle, item: usize, rank: i64) {
    let update = json!({
        "@context": ctx(),
        "where":  {"@id": format!("ex:item{item}"), "ex:rank": "?r"},
        "delete": {"@id": format!("ex:item{item}"), "ex:rank": "?r"},
        "insert": {"@id": format!("ex:item{item}"), "ex:rank": rank}
    });
    fluree
        .stage(handle)
        .update(&update)
        .execute()
        .await
        .expect("update");
}

/// Sorted `item=rank` rows of the join that probes `ex:rank` per subject.
async fn ranks(fluree: &Fluree, handle: &LedgerHandle) -> Vec<String> {
    let view = GraphDb::from_ledger_state(&handle.snapshot().await.to_ledger_state());
    assert!(view.snapshot.t > 0, "the view must read the index");
    let q = json!({
        "@context": ctx(),
        "select": ["?s", "?r"],
        "where": {"@id": "?s", "ex:tag": "shared", "ex:rank": "?r"}
    });
    let out = fluree
        .query(&view, QueryInput::JsonLd(&q))
        .await
        .expect("query");
    let rows = out.to_jsonld(&view.snapshot).expect("jsonld");
    let mut rows: Vec<String> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|r| format!("{}={}", r[0].as_str().expect("iri"), r[1]))
        .collect();
    rows.sort();
    rows
}

fn expected(changed: &[(usize, i64)]) -> Vec<String> {
    let mut rows: Vec<String> = (0..25)
        .map(|i| {
            let rank = changed
                .iter()
                .find(|(item, _)| *item == i)
                .map_or(i as i64, |(_, rank)| *rank);
            format!("ex:item{i}={rank}")
        })
        .collect();
    rows.sort();
    rows
}

/// `(segments, translated, ops)` of each assembly since `from`.
fn assemblies(store: &span_capture::SpanStore, from: usize) -> Vec<(usize, usize, usize)> {
    let field = |e: &span_capture::CapturedEvent, name: &str| -> usize {
        e.fields[name].parse().expect("count")
    };
    store.find_events(ASSEMBLED)[from..]
        .iter()
        .map(|e| {
            (
                field(e, "segments"),
                field(e, "translated"),
                field(e, "ops"),
            )
        })
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn a_commit_translates_only_its_own_segment() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .expect("build");
    let ledger = fluree.create_ledger(LEDGER).await.expect("create");
    fluree.insert(ledger, &seed()).await.expect("seed");
    fluree
        .reindex(LEDGER, ReindexOptions::default())
        .await
        .expect("reindex");

    let handle = fluree.ledger_cached(LEDGER).await.expect("handle");

    let (store, _tracing) = span_capture::init_test_tracing();

    set_rank(&fluree, &handle, 2, 200).await;
    let mark = store.find_events(ASSEMBLED).len();
    assert_eq!(ranks(&fluree, &handle).await, expected(&[(2, 200)]));
    let first = assemblies(&store, mark);
    assert!(
        first.contains(&(1, 1, 2)),
        "the first commit's segment is translated: {first:?}"
    );

    set_rank(&fluree, &handle, 3, 300).await;
    let mark = store.find_events(ASSEMBLED).len();
    assert_eq!(
        ranks(&fluree, &handle).await,
        expected(&[(2, 200), (3, 300)])
    );
    let second = assemblies(&store, mark);
    assert!(
        second.contains(&(2, 1, 4)),
        "two segments read, the new one translated: {second:?}"
    );
    assert!(
        second.iter().all(|&(_, translated, _)| translated <= 1),
        "an earlier commit's segment was translated again: {second:?}"
    );

    // A retraction of a novelty value across segments still resolves.
    set_rank(&fluree, &handle, 2, 201).await;
    assert_eq!(
        ranks(&fluree, &handle).await,
        expected(&[(2, 201), (3, 300)])
    );
}
