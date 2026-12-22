//! What backups and restores ask of the two stores.

use super::*;

/// Every call that reached a counted store.
fn requests(counts: &Counts) -> u64 {
    [
        &counts.gets,
        &counts.exists,
        &counts.lists,
        &counts.creates,
        &counts.replaces,
        &counts.deletes,
    ]
    .iter()
    .map(|c| c.load(std::sync::atomic::Ordering::SeqCst))
    .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn ledgers_that_did_not_change_cost_a_backup_no_requests() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = open(live_dir.path()).await;
    let ids: Vec<String> = (0..8).map(|i| format!("l{i}:main")).collect();
    for id in &ids {
        fluree
            .create_ledger(id.trim_end_matches(":main"))
            .await
            .unwrap();
        insert(&fluree, id, "a", "one").await;
        fluree.reindex(id, ReindexOptions::default()).await.unwrap();
    }
    let mut cost = Vec::new();
    for few in [2, 8] {
        let ids = &ids[..few];
        let (live, live_counts) = counted(live_dir.path());
        let (repo_store, repo_counts) = Counting::wrap(memory());
        let repo = Repository::init(repo_store, Policy { keep_days: None })
            .await
            .unwrap();
        let cluster = FakeCluster::with([checkpoint_ids(live_dir.path(), &fluree, 1, ids).await]);
        run_backup(Arc::clone(&live), &repo, &cluster, &options())
            .await
            .unwrap();
        cluster.set(checkpoint_ids(live_dir.path(), &fluree, 2, ids).await);
        live_counts.reset();
        repo_counts.reset();
        let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
        assert!(report.published.is_some());
        assert_eq!(requests(&live_counts), 0);
        cost.push(requests(&repo_counts));

        let target_dir = tempfile::tempdir().unwrap();
        let restored = run_restore(
            &repo,
            file_store(target_dir.path()),
            &cluster,
            &RestoreOptions::default(),
        )
        .await
        .unwrap();
        assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
        copy_nameservice(live_dir.path(), target_dir.path());
        let restored = open(target_dir.path()).await;
        for id in ids {
            assert_eq!(names(&restored, id).await, ["one"], "{id}");
        }
    }
    assert_eq!(cost[0], cost[1], "2 ledgers and 8 ledgers");
    assert!(cost[0] <= 16, "{} requests", cost[0]);
}

/// The commit files under `dir`, by name.
fn commit_files(dir: &Path) -> std::collections::BTreeSet<String> {
    let mut found = std::collections::BTreeSet::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "fcv2") {
                found.insert(path.file_name().unwrap().to_string_lossy().to_string());
            }
        }
    }
    found
}

fn assert_nothing_read_twice(counts: &Counts) {
    let mut keys = counts.get_keys.lock().unwrap().clone();
    keys.retain(|key| key != crate::repo::STATE_KEY);
    keys.sort();
    let twice: Vec<_> = keys.windows(2).filter(|w| w[0] == w[1]).collect();
    assert!(twice.is_empty(), "read twice: {twice:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_history_is_copied_from_a_listing_and_restored_to_its_moment() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = open(live_dir.path()).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    for i in 0..260 {
        insert(&fluree, "bk:main", &format!("m{i}"), &format!("main {i}")).await;
    }
    let reached = commit_files(live_dir.path());
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    for i in 0..3 {
        insert(&fluree, "bk:main", &format!("late{i}"), "late").await;
    }

    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let (live, counts) = counted(live_dir.path());
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.published.is_some());
    assert_eq!(counts.lists.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_nothing_read_twice(&counts);

    let target_dir = tempfile::tempdir().unwrap();
    let (from, counts) = Counting::wrap(Arc::clone(repo.store()));
    run_restore(
        &Repository::open(from).await.unwrap(),
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert_nothing_read_twice(&counts);
    assert_eq!(
        commit_files(target_dir.path()),
        reached,
        "the restored store holds no commit made after the checkpoint"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_out_of_time_is_continued_at_once_and_copies_nothing_twice() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let limit = Duration::from_millis(500);
    let repo_store = Failing::stalling(memory(), 3, limit);
    let repo = Repository::init(repo_store.clone(), Policy { keep_days: None })
        .await
        .unwrap();
    let limited = BackupOptions {
        time_limit: Some(limit),
        ..options()
    };
    let stopped = run_backup(file_store(live_dir.path()), &repo, &cluster, &limited).await;
    let Err(Error::TimeLimit { job, objects }) = stopped else {
        panic!("{stopped:?}");
    };
    let state = repo.state().await.unwrap();
    assert!(state.checkpoints.is_empty());
    assert_eq!(state.jobs[0].id, job);

    // The deployment moves on; the job keeps its checkpoint.
    insert(&fluree, "bk:main", "m4", "main 4").await;
    cluster.set(checkpoint(live_dir.path(), &fluree, 11).await);
    let report = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.resumed);
    assert_eq!(
        report.published.unwrap().source.to_string(),
        "term 1, index 10"
    );
    assert_eq!(report.copied.objects_present, objects);
    let rewritten = repo_store.rewritten.lock().unwrap().clone();
    assert!(rewritten.is_empty(), "objects written twice: {rewritten:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_run_again_into_an_emptied_store_copies_everything() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let failing = InstallFails {
        inner: &cluster,
        attempted: Mutex::default(),
    };
    let first_dir = tempfile::tempdir().unwrap();
    let stopped = run_restore(
        &repo,
        file_store(first_dir.path()),
        &failing,
        &RestoreOptions::default(),
    )
    .await;
    assert!(matches!(stopped, Err(Error::Cluster(_))), "{stopped:?}");
    repo.update(|state| {
        state.jobs[0].lease_until_ms = 0;
        Ok(())
    })
    .await
    .unwrap();

    let target_dir = tempfile::tempdir().unwrap();
    let restored = run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    for ledger in ["bk:main", "bk:dev"] {
        assert_eq!(names(&restored, ledger).await, names(&fluree, ledger).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_index_after_one_that_was_not_copied_is_compared_with_the_last_that_was() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let cluster = FakeCluster::default();
    let mut runs = Vec::new();
    let (live, counts) = counted(live_dir.path());
    let mut damaged = None;
    for index in 10..13 {
        if index == 11 {
            let before = live.list("").await.unwrap();
            insert(&fluree, "bk:main", "m4", "main 4").await;
            fluree
                .reindex("bk:main", ReindexOptions::default())
                .await
                .unwrap();
            // A leaf of the new index the store loses, and gets back.
            let leaf = live
                .list("")
                .await
                .unwrap()
                .into_iter()
                .find(|key| key.ends_with(".fli") && !before.contains(key));
            let leaf = leaf.expect("a new leaf");
            damaged = Some((leaf.clone(), live.get(&leaf).await.unwrap().unwrap()));
            live.delete(&leaf).await.unwrap();
        }
        if index == 12 {
            let (leaf, bytes) = damaged.take().unwrap();
            live.put(&leaf, &bytes).await.unwrap();
        }
        counts.reset();
        cluster.set(checkpoint(live_dir.path(), &fluree, index).await);
        let report = run_backup(Arc::clone(&live), &repo, &cluster, &options())
            .await
            .unwrap();
        let manifest = published_manifest(&repo, &report.published.unwrap().id).await;
        let main = manifest.entry("bk:main").unwrap().clone();
        runs.push((main, counts.get_keys.lock().unwrap().clone()));
    }
    let [(first, copied), (second, _), (third, read)] = &runs[..] else {
        unreachable!()
    };
    assert!(first.coverage.index);
    assert!(!second.coverage.index);
    assert_eq!(second.coverage.base, first.index);
    assert!(third.coverage.index && third.index == second.index);

    let again: Vec<_> = read.iter().filter(|key| copied.contains(key)).collect();
    assert!(again.is_empty(), "read again: {again:?}");
}
