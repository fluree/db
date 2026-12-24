//! Reasoning indexes: one that is backed up answers in the restored
//! deployment, and one that is not is reported.

use super::*;
use fluree_db_consensus::raft::state_machine::StoredReasoningIndexes;
use fluree_db_core::reasoning_index::ReasoningIndexId;

/// [`fixture`], with a class hierarchy to reason over and a published
/// reasoning index on main.
async fn with_reasoning_index(dir: &Path) -> (Fluree, ReasoningIndexId) {
    let fluree = fixture(dir).await;
    let classes = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
        },
        "@graph": [
            {"@id": "ex:Student", "rdfs:subClassOf": {"@id": "ex:Person"}},
            {"@id": "ex:alice", "@type": "ex:Student"}
        ]
    });
    let ledger = fluree.ledger("bk:main").await.unwrap();
    fluree.insert(ledger, &classes).await.unwrap();
    let program = json!({"reasoning": "owl2rl"});
    let index = fluree
        .register_reasoning_index("bk:main", &program)
        .await
        .unwrap();
    fluree.refresh_reasoning_indexes("bk:main").await.unwrap();
    (fluree, index)
}

/// [`checkpoint`], with main's reasoning indexes.
async fn with_indexes(dir: &Path, fluree: &Fluree, index: u64) -> Vec<u8> {
    let file = checkpoint(dir, fluree, index).await;
    let mut file = NameServiceCheckpoint::from_json(&file).unwrap();
    let indexes = fluree.reasoning_indexes("bk:main").await.unwrap();
    let stored = StoredReasoningIndexes {
        v: indexes.v,
        json: serde_json::to_string(&indexes).unwrap(),
    };
    file.data.reasoning_indexes = vec![("bk:main".to_string(), stored)];
    file.to_json()
}

/// How many classes alice has by reasoning, and the generation of the
/// reasoning index that answered.
async fn classes_of_alice(fluree: &Fluree) -> (usize, Option<u64>) {
    let query = json!({
        "@context": ctx(),
        "select": "?c",
        "where": {"@id": "ex:alice", "@type": "?c"},
        "reasoning": "owl2rl"
    });
    let graph = fluree.graph("bk:main");
    let tracked = graph.query().jsonld(&query).track_all();
    let answer = tracked.execute_tracked().await.unwrap();
    let index = answer.reasoning.and_then(|r| r.index);
    let classes = answer.result.as_array().unwrap().len();
    (classes, index.and_then(|i| i.generation))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reasoning_index_answers_in_the_restored_deployment() {
    let live_dir = tempfile::tempdir().unwrap();
    let (fluree, _) = with_reasoning_index(live_dir.path()).await;
    let cluster = FakeCluster::with([with_indexes(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let live = file_store(live_dir.path());
    let backup = BackupOptions::default();
    run_backup(Arc::clone(&live), &repo, &cluster, &backup)
        .await
        .unwrap();

    // A second generation, whose checkpoint outlives the first one's.
    insert(&fluree, "bk:main", "m4", "main 4").await;
    fluree.refresh_reasoning_indexes("bk:main").await.unwrap();
    let expected = classes_of_alice(&fluree).await;
    assert_eq!(expected.0, 2);
    assert!(expected.1.is_some());
    cluster.set(with_indexes(live_dir.path(), &fluree, 11).await);
    run_backup(Arc::clone(&live), &repo, &cluster, &backup)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    run_backup(live, &repo, &cluster, &backup).await.unwrap();
    assert_eq!(repo.state().await.unwrap().checkpoints.len(), 1);

    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    let options = RestoreOptions::default();
    run_restore(&repo, target, &cluster, &options)
        .await
        .unwrap();
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    assert_eq!(classes_of_alice(&restored).await, expected);
    let installed = cluster.installed.lock().unwrap()[0].1.clone();
    let installed = NameServiceCheckpoint::from_json(&installed).unwrap();
    let indexes = &installed.data.reasoning_indexes[0].1.json;
    assert!(indexes.contains("manifest"), "{indexes}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reasoning_index_that_is_not_backed_up_is_reported() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let (fluree, index) = with_reasoning_index(live_dir.path()).await;
    let file = with_indexes(live_dir.path(), &fluree, 10).await;
    let indexes = fluree.reasoning_indexes("bk:main").await.unwrap();
    let manifest = &indexes.indexes[&index].head.as_ref().unwrap().manifest;

    for stored in [true, false] {
        if !stored {
            let mut keys = live.list("").await.unwrap();
            keys.retain(|key| key.contains(&manifest.address_digest()));
            assert_eq!(keys.len(), 1);
            live.delete(&keys[0]).await.unwrap();
        }
        let cluster = FakeCluster::with([file.clone()]);
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let backup = run_backup(Arc::clone(&live), &repo, &cluster, &options())
            .await
            .unwrap();
        let target = tempfile::tempdir().unwrap();
        let target = file_store(target.path());
        let restore = run_restore(&repo, target, &cluster, &RestoreOptions::default())
            .await
            .unwrap();
        assert!(restore.reindex.is_empty(), "{:?}", restore.reindex);
        let uncovered = backup.uncovered.iter().map(|u| {
            assert_eq!(u.branch, "bk:main");
            u.reasoning_index.as_deref().unwrap()
        });
        let refresh = restore.refresh_reasoning.iter().map(|r| {
            assert_eq!(r.branch, "bk:main");
            r.index.as_str()
        });
        let expected = if stored { vec![] } else { vec![index.as_str()] };
        assert_eq!(uncovered.collect::<Vec<_>>(), expected);
        assert_eq!(refresh.collect::<Vec<_>>(), expected);
    }
}
