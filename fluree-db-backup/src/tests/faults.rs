//! Backups and restores over stores that go wrong part way, and past their
//! time limits.

use super::*;
use fluree_db_api::{CommitOpts, TxnOpts};

/// Insert as [`insert`] does, and have the commit keep its transaction.
async fn insert_kept(fluree: &Fluree, ledger_id: &str, id: &str, name: &str) {
    let ledger = fluree.ledger(ledger_id).await.unwrap();
    fluree
        .insert_with_opts(
            ledger,
            &json!({"@context": ctx(), "@id": format!("ex:{id}"), "ex:name": name}),
            TxnOpts {
                store_raw_txn: Some(true),
                ..TxnOpts::default()
            },
            CommitOpts::default(),
            &fluree.default_index_config(),
        )
        .await
        .unwrap();
}

async fn objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> HashSet<String> {
    let keys = store.list(prefix).await.unwrap();
    keys.iter()
        .map(|key| key.strip_prefix(prefix).unwrap().to_string())
        .collect()
}

/// A repository holding a checkpoint of [`fixture`], and the cluster it
/// restores into.
async fn backed_up() -> (Repository, FakeCluster) {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    (repo, cluster)
}

/// Restore into `target` and expect the run to stop before it finishes.
async fn restore_stops(repo: &Repository, target: Arc<dyn ObjectStore>, cluster: &FakeCluster) {
    let failing = InstallFails {
        inner: cluster,
        attempted: Mutex::default(),
    };
    let stopped = run_restore(repo, target, &failing, &RestoreOptions::default()).await;
    assert!(stopped.is_err(), "{stopped:?}");
    end_lease(repo).await;
}

/// Restore into `target`, and check that every object got there.
async fn restore_finishes(repo: &Repository, target: Arc<dyn ObjectStore>, cluster: &FakeCluster) {
    let restored = run_restore(
        repo,
        Arc::clone(&target),
        cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    assert_eq!(
        objects(&target, "").await,
        objects(repo.store(), crate::repo::OBJECTS).await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_stopped_as_it_takes_another_store_copies_everything_there() {
    let (repo, cluster) = backed_up().await;
    restore_stops(&repo, memory(), &cluster).await;

    let second = memory();
    let claimed_only = Arc::new(Failing {
        unanswered: Some(crate::restore::MARKER_KEY),
        ..Failing::new(Arc::clone(&second))
    });
    restore_stops(&repo, claimed_only, &cluster).await;
    assert_eq!(
        second.list("").await.unwrap(),
        [crate::restore::MARKER_KEY],
        "the run stopped once it had the store"
    );

    restore_finishes(&repo, second, &cluster).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_back_into_its_first_store_does_not_take_the_seconds_objects_to_be_there() {
    let (repo, cluster) = backed_up().await;
    let first = memory();
    let fails_soon = Arc::new(Failing {
        objects: "bk/",
        ..Failing::new(Arc::clone(&first))
    });
    *fails_soon.writes_left.lock().unwrap() = Some(2);
    restore_stops(&repo, fails_soon, &cluster).await;
    restore_stops(&repo, memory(), &cluster).await;

    restore_finishes(&repo, first, &cluster).await;
}

/// The keys of the commits and transactions `store` gains from `change`.
async fn gained(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    change: impl std::future::Future<Output = ()>,
) -> Vec<String> {
    let before = objects(store, prefix).await;
    change.await;
    let mut gained: Vec<String> = objects(store, prefix)
        .await
        .difference(&before)
        .filter(|key| key.contains("/commit/") || key.contains("/txn/"))
        .map(|key| format!("{prefix}{key}"))
        .collect();
    gained.sort();
    gained
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_the_checkpoint_does_not_reach_may_be_unreadable() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = open(live_dir.path()).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    for i in 0..40 {
        insert(&fluree, "bk:main", &format!("m{i}"), "reached").await;
    }
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    let later = gained(&live, "", async {
        insert(&fluree, "bk:main", "later0", "later").await;
        insert_kept(&fluree, "bk:main", "later1", "later").await;
    })
    .await;
    assert_eq!(later.len(), 3, "two commits and a transaction: {later:?}");

    // In the live store: each on its own, as reading a commit comes first.
    for key in &later {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let live = Failing::new(Arc::clone(&live));
        live.unreadable.lock().unwrap().insert(key.clone());
        let report = run_backup(Arc::new(live), &repo, &cluster, &options()).await;
        assert!(report.is_ok_and(|r| r.published.is_some()), "{key}");
    }

    // In the repository, once a later checkpoint reaches them.
    let store = memory();
    let repo = Repository::init(Arc::clone(&store), Policy { keep_days: None })
        .await
        .unwrap();
    let first = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    cluster.set(checkpoint_of(live_dir.path(), &fluree, 11, &["main"]).await);
    run_backup(live, &repo, &cluster, &options()).await.unwrap();
    let damaged = Failing::new(store);
    let objects = later.iter().map(|k| format!("{}{k}", crate::repo::OBJECTS));
    damaged.unreadable.lock().unwrap().extend(objects);
    let repo = Repository::open(Arc::new(damaged)).await.unwrap();
    let first = RestoreOptions {
        checkpoint: Some(first.published.unwrap().id),
        ..RestoreOptions::default()
    };
    run_restore(&repo, memory(), &cluster, &first)
        .await
        .unwrap();
    cluster.installed.lock().unwrap().clear();
    let newest = run_restore(&repo, memory(), &cluster, &RestoreOptions::default()).await;
    assert!(
        matches!(&newest, Err(Error::Store(e)) if e.key.ends_with(".fcv2")),
        "{newest:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cannot_be_read_ends_a_backup_early_in_its_listing() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = open(live_dir.path()).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    let live = file_store(live_dir.path());
    let commits = gained(&live, "", async {
        for i in 0..100 {
            insert(&fluree, "bk:main", &format!("m{i}"), "m").await;
        }
    })
    .await;
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let live = Failing::new(live);
    live.unreadable.lock().unwrap().extend(commits);
    let (live, counts) = Counting::wrap(Arc::new(live));
    let stopped = run_backup(live, &repo, &cluster, &options()).await;
    assert!(matches!(stopped, Err(Error::Store(_))), "{stopped:?}");
    assert!(counts.gets() <= 64, "{} reads", counts.gets());
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_of_many_ledgers_are_written_a_bounded_number_at_once() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = open(live_dir.path()).await;
    let ids: Vec<String> = (0..48).map(|i| format!("l{i}:main")).collect();
    for id in &ids {
        fluree
            .create_ledger(id.trim_end_matches(":main"))
            .await
            .unwrap();
        insert(&fluree, id, "a", "one").await;
    }
    let cluster = FakeCluster::with([checkpoint_ids(live_dir.path(), &fluree, 1, &ids).await]);
    let store = Arc::new(Failing {
        slow: Some(Duration::from_millis(100)),
        ..Failing::new(memory())
    });
    let repo = Repository::init(store.clone(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let most = store.most_writing.load(Ordering::SeqCst);
    assert!((17..=32).contains(&most), "{most} written at once");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_whose_last_object_takes_it_past_its_limit_publishes_on_the_next_run() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let live = file_store(live_dir.path());
    let whole = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let whole = run_backup(Arc::clone(&live), &whole, &cluster, &options())
        .await
        .unwrap()
        .copied
        .objects_written;

    let limit = Duration::from_secs(1);
    let store = Failing::stalling(memory(), whole as usize - 1, limit);
    let repo = Repository::init(store, Policy { keep_days: None })
        .await
        .unwrap();
    let limited = BackupOptions {
        time_limit: Some(limit),
        ..options()
    };
    let stopped = run_backup(Arc::clone(&live), &repo, &cluster, &limited).await;
    assert!(
        matches!(stopped, Err(Error::TimeLimit { objects, .. }) if objects == whole),
        "{stopped:?}"
    );
    let state = repo.state().await.unwrap();
    assert!(state.checkpoints.is_empty());
    let seals = repo.store().list(crate::repo::SEALS).await.unwrap();
    assert!(seals.is_empty(), "{seals:?}");

    let report = run_backup(live, &repo, &cluster, &limited).await.unwrap();
    assert!(report.resumed && report.published.is_some());
    assert_eq!(report.copied.objects_written, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_waits_for_a_collection_no_longer_than_its_limit() {
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    repo.claim_job(crate::JobKind::Collect, "collector", |_, _| Ok(()))
        .await
        .unwrap();
    let limited = BackupOptions {
        time_limit: Some(Duration::from_millis(200)),
        ..options()
    };
    let started = std::time::Instant::now();
    let stopped = run_backup(memory(), &repo, &FakeCluster::default(), &limited).await;
    assert!(
        matches!(stopped, Err(Error::TimeLimit { .. })),
        "{stopped:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(repo.state().await.unwrap().jobs.len(), 1);

    // Its patience is another matter.
    let impatient = BackupOptions {
        wait_for_collection: Duration::ZERO,
        time_limit: Some(Duration::from_secs(60)),
        ..options()
    };
    let refused = run_backup(memory(), &repo, &FakeCluster::default(), &impatient).await;
    let refused = refused.unwrap_err().to_string();
    assert_eq!(refused, "the repository is being collected");
}
