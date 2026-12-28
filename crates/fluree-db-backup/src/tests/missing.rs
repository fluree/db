//! Commits whose transactions the live store does not hold.

use super::*;
use fluree_db_api::{CommitOpts, TxnOpts};
use fluree_db_consensus::raft::state_machine::Activation;
use futures::stream::{self, StreamExt};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Insert as [`insert`] does, and have the commit keep its transaction.
async fn insert_kept(fluree: &Fluree, ledger_id: &str, id: &str) {
    fluree
        .insert_with_opts(
            fluree.ledger(ledger_id).await.unwrap(),
            &json!({"@context": ctx(), "@id": format!("ex:{id}"), "ex:name": id}),
            TxnOpts::default().store_raw_txn(true),
            CommitOpts::default(),
            &fluree.default_index_config(),
        )
        .await
        .unwrap();
}

/// The live keys of the transactions stored under `dir`.
async fn transactions(dir: &Path) -> Vec<String> {
    let mut keys = file_store(dir).list("").await.unwrap();
    keys.retain(|key| key.contains("/txn/"));
    keys.sort();
    keys
}

/// [`fixture`], with commits on both branches that store their transactions.
async fn with_transactions(dir: &Path) -> Fluree {
    let fluree = fixture(dir).await;
    for (ledger_id, id) in [
        ("bk:main", "t0"),
        ("bk:main", "t1"),
        ("bk:main", "t2"),
        ("bk:dev", "t3"),
        ("bk:dev", "t4"),
    ] {
        insert_kept(&fluree, ledger_id, id).await;
    }
    assert_eq!(transactions(dir).await.len(), 5);
    fluree
}

async fn new_repo(store: Arc<dyn ObjectStore>) -> Repository {
    Repository::init(store, Policy { keep_days: None })
        .await
        .unwrap()
}

/// Restore the newest checkpoint into a new store and check that both
/// branches read as they do in `fluree`.
async fn assert_restores(
    repo: &Repository,
    live_dir: &Path,
    fluree: &Fluree,
) -> crate::RestoreReport {
    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    let cluster = FakeCluster::default();
    let report = run_restore(repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap();
    copy_nameservice(live_dir, target_dir.path());
    let restored = open(target_dir.path()).await;
    for ledger in ["bk:main", "bk:dev"] {
        let expected = names(fluree, ledger).await;
        assert_eq!(names(&restored, ledger).await, expected, "{ledger}");
    }
    report
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_backed_up_without_a_transaction_the_store_lacks() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let stored = transactions(live_dir.path()).await;
    live.delete(&stored[0]).await.unwrap();
    live.delete(&stored[1]).await.unwrap();
    live.put(&stored[2], b"something else").await.unwrap();

    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let store = Failing::over(memory(), None);
    let repo = new_repo(store.clone()).await;
    let first = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(first.published.is_some());
    assert_eq!(first.recaptures, 0, "one pass finds all three");
    let missing = &first.missing_transactions;
    assert_eq!(missing.len(), 3, "{missing:?}");
    assert_eq!(missing.iter().filter(|m| m.damaged).count(), 1);
    assert!(missing.iter().all(|m| m.branch.starts_with("bk:")));
    let rewritten = store.rewritten.lock().unwrap().clone();
    assert!(rewritten.is_empty(), "objects written twice: {rewritten:?}");
    let restored = assert_restores(&repo, live_dir.path(), &fluree).await;
    assert_eq!(&restored.missing_transactions, missing);

    // Nothing changed: the report still says so.
    let again = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(again.published.is_none());
    assert_eq!(&again.missing_transactions, missing);

    // A later checkpoint, whose walk stops above the commits without one.
    insert(&fluree, "bk:main", "m4", "main 4").await;
    cluster.set(checkpoint(live_dir.path(), &fluree, 11).await);
    let later = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert_eq!(later.copied.commits_read, 1, "{:?}", later.copied);
    assert_eq!(&later.missing_transactions, missing);
    let restored = assert_restores(&repo, live_dir.path(), &fluree).await;
    assert_eq!(&restored.missing_transactions, missing);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_the_repository_lost_stops_a_restore() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let stored = transactions(live_dir.path()).await;
    live.delete(&stored[0]).await.unwrap();
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = new_repo(memory()).await;
    run_backup(live, &repo, &cluster, &options()).await.unwrap();

    let lost = format!("{}{}", crate::repo::OBJECTS, stored[1]);
    repo.store().delete(&lost).await.unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    let refused = run_restore(&repo, target, &cluster, &RestoreOptions::default()).await;
    let Err(Error::Restore(why)) = refused else {
        panic!("{refused:?}");
    };
    assert!(why.contains("transaction") && why.contains("bk:"), "{why}");
    assert!(cluster.installed.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_gone_with_its_branch_is_not_listed() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let both = checkpoint(live_dir.path(), &fluree, 10).await;
    let without_dev = checkpoint_of(live_dir.path(), &fluree, 11, &["main"]).await;
    let stored = transactions(live_dir.path()).await;
    let dev = stored.iter().find(|key| key.contains("/dev/")).unwrap();
    live.delete(dev).await.unwrap();

    // Dropped between the first checkpoint and the walk.
    let cluster = FakeCluster::with([both, without_dev]);
    let repo = new_repo(memory()).await;
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert_eq!((report.recaptures, report.branches), (1, 1));
    assert!(report.missing_transactions.is_empty());
    assert_eq!(repo.state().await.unwrap().missing_transactions, None);
}

/// The purge of an erasure takes transactions from the store too.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_gone_as_an_erasure_was_made_is_not_listed_at_once() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let stored = transactions(live_dir.path()).await;
    live.delete(&stored[0]).await.unwrap();
    let before = checkpoint(live_dir.path(), &fluree, 10).await;
    let mut erasing = NameServiceCheckpoint::from_json(&before).unwrap();
    let activation = Activation {
        manifest: "a".repeat(64),
        holders: Vec::new(),
        log_index: 1,
        applied_at_millis: 0,
    };
    let erasure = erasing.data.erasure.get_or_insert_default();
    erasure.activations = vec![(1, activation)];
    let after = checkpoint(live_dir.path(), &fluree, 11).await;
    let cluster = FakeCluster::with([before, erasing.to_json(), after]);
    let repo = new_repo(memory()).await;
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert_eq!(report.recaptures, 1);
    assert_eq!(report.missing_transactions.len(), 1);
}

/// Fails every write to the repository after a number of them, whatever it
/// is of.
#[derive(Debug)]
struct Cut {
    inner: Arc<dyn ObjectStore>,
    left: Mutex<Option<usize>>,
}

impl Cut {
    fn spend(&self, key: &str) -> crate::store::StoreResult<()> {
        match self.left.lock().unwrap().as_mut() {
            Some(0) => Err(gone_away(key)),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

#[async_trait]
impl ObjectStore for Cut {
    async fn get(&self, key: &str) -> crate::store::StoreResult<Option<Vec<u8>>> {
        self.inner.get(key).await
    }
    async fn exists(&self, key: &str) -> crate::store::StoreResult<bool> {
        self.inner.exists(key).await
    }
    async fn list(&self, prefix: &str) -> crate::store::StoreResult<Vec<String>> {
        self.inner.list(prefix).await
    }
    async fn create(&self, key: &str, bytes: &[u8]) -> crate::store::StoreResult<bool> {
        self.spend(key)?;
        self.inner.create(key, bytes).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> crate::store::StoreResult<()> {
        self.spend(key)?;
        self.inner.put(key, bytes).await
    }
    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> crate::store::StoreResult<bool> {
        self.spend(key)?;
        self.inner.replace(key, expected, bytes).await
    }
    async fn delete(&self, key: &str) -> crate::store::StoreResult<()> {
        self.spend(key)?;
        self.inner.delete(key).await
    }
}

/// Back up `live` with the repository gone after `writes` writes, then
/// again, and restore. Returns how many writes the first run made.
async fn stopped_after(live: Arc<dyn ObjectStore>, file: Vec<u8>, writes: usize) -> usize {
    let options = BackupOptions {
        segment: 1,
        ..options()
    };
    let store = Arc::new(Cut {
        inner: memory(),
        left: Mutex::default(),
    });
    let repo = new_repo(store.clone()).await;
    let cluster = FakeCluster::with([file]);
    *store.left.lock().unwrap() = Some(writes);
    let mut run = run_backup(Arc::clone(&live), &repo, &cluster, &options).await;
    let left = store.left.lock().unwrap().take().unwrap();
    if run.is_err() {
        repo.update(|state| {
            for job in &mut state.jobs {
                job.lease_until_ms = 0;
            }
            Ok(())
        })
        .await
        .unwrap();
        run = run_backup(live, &repo, &cluster, &options).await;
    }
    let report = run.unwrap();
    assert_eq!(report.missing_transactions.len(), 2, "after {writes}");
    let target = tempfile::tempdir().unwrap();
    let target = file_store(target.path());
    run_restore(&repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap_or_else(|e| panic!("stopped after {writes} writes: {e}"));
    writes - left
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_stopped_at_any_write_still_lists_what_was_missing() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let stored = transactions(live_dir.path()).await;
    live.delete(&stored[0]).await.unwrap();
    live.delete(stored.last().unwrap()).await.unwrap();
    let file = checkpoint(live_dir.path(), &fluree, 10).await;

    let writes = stopped_after(Arc::clone(&live), file.clone(), 10_000).await;
    assert!(writes > 20, "{writes}");
    stream::iter(0..writes)
        .map(|n| tokio::spawn(stopped_after(Arc::clone(&live), file.clone(), n)))
        .buffer_unordered(8)
        .for_each(|run| async move { assert!(run.is_ok(), "{run:?}") })
        .await;
}

/// Answers every other read of one key as if nothing were there.
#[derive(Debug)]
struct Wavering {
    inner: Arc<dyn ObjectStore>,
    key: String,
    reads: AtomicUsize,
}

#[async_trait]
impl ObjectStore for Wavering {
    async fn get(&self, key: &str) -> crate::store::StoreResult<Option<Vec<u8>>> {
        if key == self.key && self.reads.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
            return Ok(None);
        }
        self.inner.get(key).await
    }
    async fn exists(&self, key: &str) -> crate::store::StoreResult<bool> {
        self.inner.exists(key).await
    }
    async fn list(&self, prefix: &str) -> crate::store::StoreResult<Vec<String>> {
        self.inner.list(prefix).await
    }
    async fn create(&self, key: &str, bytes: &[u8]) -> crate::store::StoreResult<bool> {
        self.inner.create(key, bytes).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> crate::store::StoreResult<()> {
        self.inner.put(key, bytes).await
    }
    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> crate::store::StoreResult<bool> {
        self.inner.replace(key, expected, bytes).await
    }
    async fn delete(&self, key: &str) -> crate::store::StoreResult<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_keeps_changing_its_answer_does_not_hold_a_backup() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = with_transactions(live_dir.path()).await;
    let live = Arc::new(Wavering {
        inner: file_store(live_dir.path()),
        key: transactions(live_dir.path()).await.remove(0),
        reads: AtomicUsize::new(0),
    });
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = new_repo(memory()).await;
    let options = options();
    let run = run_backup(live, &repo, &cluster, &options);
    let ended = tokio::time::timeout(std::time::Duration::from_secs(30), run).await;
    assert!(
        matches!(ended, Ok(Err(Error::NoConsistentCheckpoint { .. }))),
        "{ended:?}"
    );
}

/// As a ledger pushed from a clone made without transactions is.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_history_without_transactions_is_still_read_from_a_listing() {
    const COMMITS: u64 = 60;
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = open(live_dir.path()).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    for i in 0..COMMITS {
        insert_kept(&fluree, "bk:main", &format!("t{i}")).await;
    }
    for key in transactions(live_dir.path()).await {
        live.delete(&key).await.unwrap();
    }
    let file = checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await;
    let repo = new_repo(memory()).await;
    let cluster = FakeCluster::with([file]);
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert_eq!(report.missing_transactions.len() as u64, COMMITS);
    // Once to find what is missing, and once to write the commits.
    assert_eq!(report.copied.commits_read, 2 * COMMITS);
    let target = tempfile::tempdir().unwrap();
    let target = file_store(target.path());
    let restored = run_restore(&repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap();
    assert_eq!(restored.missing_transactions, report.missing_transactions);
    assert_eq!(restored.copied.commits_read, COMMITS);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collection_keeps_the_list_in_use_and_no_other() {
    let live_dir = tempfile::tempdir().unwrap();
    let live = file_store(live_dir.path());
    let fluree = with_transactions(live_dir.path()).await;
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let cluster = FakeCluster::default();
    let backup = BackupOptions::default();
    // Each run finds one more missing, and replaces the list. The first
    // checkpoint has expired by the last.
    let mut collected = 0;
    for index in 10..13 {
        let before = transactions(live_dir.path()).await;
        insert_kept(&fluree, "bk:main", &format!("late{index}")).await;
        let mut new = transactions(live_dir.path()).await;
        new.retain(|key| !before.contains(key));
        live.delete(&new[0]).await.unwrap();
        cluster.set(checkpoint(live_dir.path(), &fluree, index).await);
        let report = run_backup(Arc::clone(&live), &repo, &cluster, &backup)
            .await
            .unwrap();
        assert_eq!(report.missing_transactions.len() as u64, index - 9);
        collected += usize::from(report.collected.is_some());
    }
    assert!(collected > 0);
    let list = repo.state().await.unwrap().missing_transactions.unwrap();
    let kept = repo.store().list("missing/").await.unwrap();
    assert_eq!(kept, [format!("missing/{list}.json")]);
    assert_restores(&repo, live_dir.path(), &fluree).await;
}
