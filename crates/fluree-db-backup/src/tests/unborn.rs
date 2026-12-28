//! Branches with no commit yet, which can still have configuration.

use super::*;
use fluree_db_consensus::raft::state_machine::StoredConfig;
use fluree_db_nameservice::{ConfigLookup, DroppedLedger};

/// [`checkpoint`], with a second ledger that has a default context and no
/// commit.
async fn with_empty_ledger(dir: &Path, fluree: &Fluree, index: u64) -> NameServiceCheckpoint {
    fluree.create_ledger("empty").await.unwrap();
    fluree
        .set_default_context("empty:main", &ctx())
        .await
        .unwrap();
    let ns = FileNameService::new(dir);
    let config = ns.get_config("empty:main").await.unwrap().unwrap();
    let file = checkpoint(dir, fluree, index).await;
    let mut checkpoint = NameServiceCheckpoint::from_json(&file).unwrap();
    checkpoint.data.ledgers.push((
        "empty".to_string(),
        LedgerRecord {
            created_at_millis: 0,
            created_index: 2,
            branches: vec!["main".to_string()],
        },
    ));
    let stored = StoredConfig::from(&config);
    checkpoint
        .data
        .config
        .push(("empty:main".to_string(), stored));
    checkpoint
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ledger_with_no_commits_keeps_its_default_context() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let first = with_empty_ledger(live_dir.path(), &fluree, 10).await;
    let mut second = first.clone();
    second.source.index = 11;
    let cluster = FakeCluster::with([first.to_json(), second.to_json()]);
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    // The first checkpoint expires at the last run, and collection keeps
    // what the second names.
    for _ in 0..3 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let live = file_store(live_dir.path());
        let report = run_backup(live, &repo, &cluster, &BackupOptions::default())
            .await
            .unwrap();
        assert_eq!(report.branches, 3);
    }
    assert_eq!(repo.state().await.unwrap().checkpoints.len(), 1);

    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    run_restore(&repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap();
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    let context = restored.get_default_context("empty:main").await.unwrap();
    assert_eq!(context, Some(ctx()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_ledger_with_no_commits_keeps_its_default_context() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let mut file = with_empty_ledger(live_dir.path(), &fluree, 10).await;
    let (_, config) = file.data.config.pop().unwrap();
    let context = config.payload.unwrap().default_context.unwrap();
    file.data.ledgers.pop();
    fluree
        .drop_ledger("empty", fluree_db_api::DropMode::Soft)
        .await
        .unwrap();
    let ns = FileNameService::new(live_dir.path());
    let dropped: Vec<DroppedLedger> = ns
        .list_dropped()
        .await
        .unwrap()
        .into_iter()
        .map(|versioned| versioned.value)
        .collect();
    assert_eq!(dropped.len(), 1);
    file.data.dropped = vec![(
        dropped[0].instance.to_string(),
        VersionedJson {
            version: 1,
            json: Some(serde_json::to_string(&dropped[0]).unwrap()),
        },
    )];
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let cluster = FakeCluster::with([file.to_json()]);
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let objects = repo.store().list("objects/").await.unwrap();
    let digest = context.address_digest();
    assert!(objects.iter().any(|key| key.contains(&digest)));
}
