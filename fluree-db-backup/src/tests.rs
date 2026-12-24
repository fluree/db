//! Backup and restore of real ledgers on a file store, against a checkpoint
//! built from the file nameservice's records.

use async_trait::async_trait;
use fluree_db_api::{ConflictStrategy, Fluree, FlureeBuilder, ReindexOptions};
use fluree_db_consensus::raft::checkpoint::{
    checkpoint_digest, NameServiceCheckpoint, RestoreAbort, CHECKPOINT_FORMAT, RESTORE_MARKER_KEY,
};
use fluree_db_consensus::raft::state_machine::{
    CheckpointData, CheckpointSource, IndexState, LedgerRecord, NameServiceState, RefEntry, RefKey,
    VersionedJson,
};
use fluree_db_core::FileStorage;
use fluree_db_nameservice::file::FileNameService;
use fluree_db_nameservice::LedgerRegistry;
use serde_json::json;
use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod cost;
mod faults;
mod mappings;
mod missing;
mod provider;
mod reasoning;
#[cfg(feature = "aws-testcontainers")]
mod s3;
mod unborn;

use crate::repo::{Policy, Repository};
use crate::store::tests::{memory, Counting, Counts};
use crate::store::{ObjectStore, StorageStore};
use crate::{run_backup, run_restore, BackupOptions, Cluster, Error, RestoreOptions};

const LEDGER: &str = "bk";

/// Answers checkpoints from a queue (repeating the last), and records
/// installs and aborts.
#[derive(Default)]
struct FakeCluster {
    checkpoints: Mutex<VecDeque<Vec<u8>>>,
    installed: Mutex<Vec<(String, Vec<u8>)>>,
    aborted: Mutex<Vec<String>>,
}

impl FakeCluster {
    fn with(checkpoints: impl IntoIterator<Item = Vec<u8>>) -> Self {
        Self {
            checkpoints: Mutex::new(checkpoints.into_iter().collect()),
            ..Self::default()
        }
    }

    /// Answer `checkpoint` from now on.
    fn set(&self, checkpoint: Vec<u8>) {
        *self.checkpoints.lock().unwrap() = VecDeque::from([checkpoint]);
    }
}

#[async_trait]
impl Cluster for FakeCluster {
    async fn checkpoint(&self) -> crate::Result<Vec<u8>> {
        let mut queue = self.checkpoints.lock().unwrap();
        if queue.len() > 1 {
            Ok(queue.pop_front().unwrap())
        } else {
            Ok(queue.front().cloned().expect("a checkpoint"))
        }
    }

    async fn reads_store_of(&self, _: &str) -> crate::Result<bool> {
        Ok(true)
    }

    async fn restore(&self, operation: &str, file: &[u8]) -> crate::Result<u64> {
        let mut installed = self.installed.lock().unwrap();
        if let Some((op, _)) = installed.first() {
            assert_eq!(op, operation, "a second install under another operation");
        }
        installed.push((operation.to_string(), file.to_vec()));
        Ok(7)
    }

    async fn abort_restore(&self, operation: &str) -> crate::Result<RestoreAbort> {
        self.aborted.lock().unwrap().push(operation.to_string());
        let installed = self.installed.lock().unwrap();
        Ok(if installed.iter().any(|(op, _)| op == operation) {
            RestoreAbort::Installed { log_index: 7 }
        } else {
            RestoreAbort::Discarded
        })
    }
}

fn ctx() -> serde_json::Value {
    json!({"ex": "http://example.org/ns/"})
}

async fn open(dir: &Path) -> Fluree {
    FlureeBuilder::file(dir.to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap()
}

async fn insert(fluree: &Fluree, ledger_id: &str, id: &str, name: &str) {
    let ledger = fluree.ledger(ledger_id).await.unwrap();
    fluree
        .insert(
            ledger,
            &json!({"@context": ctx(), "@id": format!("ex:{id}"), "ex:name": name}),
        )
        .await
        .unwrap();
}

async fn names(fluree: &Fluree, ledger_id: &str) -> Vec<String> {
    let rows = fluree
        .query_connection(&json!({
            "@context": ctx(), "from": ledger_id,
            "select": "?n", "where": {"@id": "?s", "ex:name": "?n"}
        }))
        .await
        .unwrap();
    let ledger = fluree.ledger(ledger_id).await.unwrap();
    let mut names: Vec<String> = rows
        .to_jsonld(&ledger.snapshot)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

/// A ledger with an index, novelty past it, and a branch.
async fn fixture(dir: &Path) -> Fluree {
    let fluree = open(dir).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    for i in 0..3 {
        insert(&fluree, "bk:main", &format!("m{i}"), &format!("main {i}")).await;
    }
    fluree
        .reindex("bk:main", ReindexOptions::default())
        .await
        .unwrap();
    insert(&fluree, "bk:main", "m3", "main 3").await;
    fluree
        .create_branch(LEDGER, "dev", None, None)
        .await
        .unwrap();
    insert(&fluree, "bk:dev", "d0", "dev 0").await;
    fluree
}

/// The checkpoint a Raft group holding `fluree`'s nameservice would give.
async fn checkpoint(dir: &Path, fluree: &Fluree, index: u64) -> Vec<u8> {
    checkpoint_of(dir, fluree, index, &["main", "dev"]).await
}

async fn checkpoint_of(dir: &Path, fluree: &Fluree, index: u64, of: &[&str]) -> Vec<u8> {
    let ids: Vec<String> = of.iter().map(|b| format!("{LEDGER}:{b}")).collect();
    checkpoint_ids(dir, fluree, index, &ids).await
}

async fn checkpoint_ids(dir: &Path, fluree: &Fluree, index: u64, ids: &[String]) -> Vec<u8> {
    let mut state = NameServiceState::default();
    for id in ids {
        let (ledger, branch) = id.split_once(':').unwrap();
        let record = fluree.nameservice().lookup(id).await.unwrap().unwrap();
        state.refs.insert(
            RefKey::new(ledger, branch),
            RefEntry {
                head: record.commit_head_id.clone().unwrap(),
                t: record.commit_t,
                last_advanced_at_millis: 0,
                last_advanced_index: 1,
                index: record.index_head_id.clone().map(|head| IndexState {
                    head,
                    t: record.index_t,
                }),
                source_branch: record.source_branch.clone(),
                branches: 0,
            },
        );
        state
            .ledgers
            .entry(ledger.to_string())
            .or_insert_with(|| LedgerRecord {
                created_at_millis: 0,
                created_index: 1,
                branches: Vec::new(),
            })
            .branches
            .push(branch.to_string());
    }
    for (name, binding) in FileNameService::new(dir).list_bindings().await.unwrap() {
        state.bindings.insert(
            name,
            VersionedJson {
                version: binding.version,
                json: Some(serde_json::to_string(&binding.value).unwrap()),
            },
        );
    }
    NameServiceCheckpoint {
        format: CHECKPOINT_FORMAT,
        source: CheckpointSource { term: 1, index },
        data: CheckpointData::capture(state).unwrap(),
    }
    .to_json()
}

fn file_store(dir: &Path) -> Arc<dyn ObjectStore> {
    Arc::new(StorageStore::new(FileStorage::new(dir)))
}

fn counted(dir: &Path) -> (Arc<dyn ObjectStore>, Arc<Counts>) {
    Counting::wrap(file_store(dir))
}

/// Give a restored store the nameservice of the deployment it was taken
/// from, so a Fluree over it can read the restored ledgers.
fn copy_nameservice(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().starts_with("ns@") {
            copy_dir(&entry.path(), &to.join(entry.file_name()));
        }
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn options() -> BackupOptions {
    BackupOptions {
        collect: false,
        ..BackupOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_restores_into_an_empty_store_and_reads_the_same() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();

    let report = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.published.is_some());
    assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
    assert_eq!(report.branches, 2);
    assert!(report.copied.commits_read >= 5, "{:?}", report.copied);
    let state = repo.state().await.unwrap();
    assert_eq!(state.checkpoints.len(), 1);
    assert!(state.jobs.is_empty());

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
    let installed = cluster.installed.lock().unwrap().clone();
    assert_eq!(installed.len(), 1);
    let checkpoint = NameServiceCheckpoint::from_json(&installed[0].1).unwrap();
    assert!(checkpoint.data.refs.iter().all(|(_, e)| e.index.is_some()));
    assert!(repo.state().await.unwrap().pins.is_empty());

    copy_nameservice(live_dir.path(), target_dir.path());
    let restored_fluree = open(target_dir.path()).await;
    for ledger in ["bk:main", "bk:dev"] {
        assert_eq!(
            names(&restored_fluree, ledger).await,
            names(&fluree, ledger).await,
            "{ledger}"
        );
    }
    assert_eq!(
        names(&restored_fluree, "bk:dev").await,
        ["dev 0", "main 0", "main 1", "main 2", "main 3"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_target_restores_with_its_own_copy_of_the_merged_history() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = open(live_dir.path()).await;
    fluree.create_ledger(LEDGER).await.unwrap();
    insert(&fluree, "bk:main", "m0", "main 0").await;
    // Both sources sort after main, so the walk reaches their commits first.
    fluree
        .create_branch(LEDGER, "next", None, None)
        .await
        .unwrap();
    for i in 0..3 {
        insert(&fluree, "bk:next", &format!("n{i}"), &format!("next {i}")).await;
    }
    let merged = fluree
        .merge_branch(LEDGER, "next", None, ConflictStrategy::default())
        .await
        .unwrap();
    assert!(merged.fast_forward);
    fluree
        .create_branch(LEDGER, "work", None, None)
        .await
        .unwrap();
    insert(&fluree, "bk:work", "w0", "work 0").await;
    insert(&fluree, "bk:main", "m1", "main 1").await;
    let merged = fluree
        .merge_branch(LEDGER, "work", None, ConflictStrategy::default())
        .await
        .unwrap();
    assert!(!merged.fast_forward);

    let file = checkpoint_of(live_dir.path(), &fluree, 10, &["main", "next", "work"]).await;
    let cluster = FakeCluster::with([file.clone()]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let target = file_store(target_dir.path());
    run_restore(
        &repo,
        Arc::clone(&target),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();

    // Every commit main holds in its own folder, the merged ones included.
    let plan = crate::plan::plan(&NameServiceCheckpoint::from_json(&file).unwrap()).unwrap();
    let main = plan.branches.iter().find(|b| b.key == "bk:main").unwrap();
    let commits = format!("{}/commit/", main.chain[0].branch_prefix());
    let mut live_commits = file_store(live_dir.path()).list(&commits).await.unwrap();
    let mut restored_commits = target.list(&commits).await.unwrap();
    live_commits.sort();
    restored_commits.sort();
    assert!(live_commits.len() >= 6, "{live_commits:?}");
    assert_eq!(restored_commits, live_commits);

    // With its sources dropped, main still reads its whole history.
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    for source in ["next", "work"] {
        restored.drop_branch(LEDGER, source).await.unwrap();
    }
    drop(restored);
    let reopened = open(target_dir.path()).await;
    assert_eq!(
        names(&reopened, "bk:main").await,
        ["main 0", "main 1", "next 0", "next 1", "next 2", "work 0"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unchanged_deployment_is_backed_up_without_reading_the_live_store() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let first = checkpoint(live_dir.path(), &fluree, 10).await;
    let cluster = FakeCluster::with([first.clone()]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    let (live, counts) = counted(live_dir.path());
    run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();

    // The same checkpoint: nothing to publish.
    counts.reset();
    let report = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.published.is_none());
    assert_eq!(counts.gets(), 0);

    // Same data, a later log entry: a new checkpoint, every walk stopped by
    // a seal.
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 11).await]);
    counts.reset();
    let report = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.published.is_some());
    assert_eq!(counts.gets(), 0, "{:?}", counts.get_keys.lock().unwrap());
    assert_eq!(report.copied.objects_written, 0);
    assert_eq!(repo.state().await.unwrap().checkpoints.len(), 2);

    // Two new commits: two commits read and written.
    insert(&fluree, "bk:main", "m4", "main 4").await;
    insert(&fluree, "bk:main", "m5", "main 5").await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 12).await]);
    counts.reset();
    let report = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    assert_eq!(report.copied.commits_read, 2, "{:?}", report.copied);
    assert_eq!(report.copied.objects_written, 2, "{:?}", report.copied);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_gone_from_the_store_makes_the_backup_take_a_new_checkpoint() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let good = checkpoint(live_dir.path(), &fluree, 10).await;

    // A checkpoint naming a head the store no longer holds.
    let mut gone = NameServiceCheckpoint::from_json(&good).unwrap();
    gone.data.refs[0].1.head = fluree_db_core::ContentId::new(
        fluree_db_core::ContentKind::Commit,
        b"a commit that is not stored",
    );
    let gone = gone.to_json();

    let repo_store = Failing::over(memory(), None);
    let repo = Repository::init(repo_store.clone(), Policy { keep_days: None })
        .await
        .unwrap();
    let cluster = FakeCluster::with([gone.clone(), good]);
    let (live, counts) = counted(live_dir.path());
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert_eq!(report.recaptures, 1);
    assert!(report.published.is_some());
    let mut read = counts.get_keys.lock().unwrap().clone();
    let all = read.len();
    read.sort();
    read.dedup();
    assert_eq!(
        read.len(),
        all,
        "the new checkpoint reads nothing the first one copied"
    );
    let rewritten = repo_store.rewritten.lock().unwrap().clone();
    assert!(rewritten.is_empty(), "objects written twice: {rewritten:?}");

    let cluster = FakeCluster::with([gone]);
    let failed = run_backup(
        file_store(live_dir.path()),
        &repo,
        &cluster,
        &BackupOptions {
            max_recaptures: 2,
            ..options()
        },
    )
    .await;
    assert!(
        matches!(
            failed,
            Err(Error::NoConsistentCheckpoint { attempts: 3, .. })
        ),
        "{failed:?}"
    );
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty(), "a failed run leaves no job behind");
    assert_eq!(state.checkpoints.len(), 1);
}

/// A store that goes wrong in the ways it is told to, and records how its
/// objects were written.
#[derive(Debug)]
struct Failing {
    inner: Arc<dyn ObjectStore>,
    /// Where its objects are.
    objects: &'static str,
    /// Object writes left before they start failing, or stall once.
    writes_left: Mutex<Option<usize>>,
    /// Stall this long, once, where writes would start failing.
    stall: Option<Duration>,
    /// How long each commit takes to write.
    slow: Option<Duration>,
    /// Keys that cannot be read.
    unreadable: Mutex<HashSet<String>>,
    /// A key that is written, though the writer is told it was not.
    unanswered: Option<&'static str>,
    /// Objects written over one already there.
    rewritten: Mutex<Vec<String>>,
    writing: AtomicUsize,
    /// The most objects written at once.
    most_writing: AtomicUsize,
}

impl Failing {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            objects: crate::repo::OBJECTS,
            writes_left: Mutex::default(),
            stall: None,
            slow: None,
            unreadable: Mutex::default(),
            unanswered: None,
            rewritten: Mutex::default(),
            writing: AtomicUsize::default(),
            most_writing: AtomicUsize::default(),
        }
    }

    fn over(inner: Arc<dyn ObjectStore>, writes_left: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            writes_left: Mutex::new(writes_left),
            ..Self::new(inner)
        })
    }

    fn stalling(inner: Arc<dyn ObjectStore>, after: usize, stall: Duration) -> Arc<Self> {
        Arc::new(Self {
            writes_left: Mutex::new(Some(after)),
            stall: Some(stall),
            ..Self::new(inner)
        })
    }

    /// Whether this write is the one to fail or stall at.
    fn exhausted(&self) -> bool {
        let mut left = self.writes_left.lock().unwrap();
        match left.as_mut() {
            Some(0) => {
                if self.stall.is_some() {
                    *left = None;
                }
                true
            }
            Some(n) => {
                *n -= 1;
                false
            }
            None => false,
        }
    }

    async fn put_object(&self, key: &str, bytes: &[u8]) -> crate::store::StoreResult<()> {
        if self.exhausted() {
            let Some(stall) = self.stall else {
                return Err(gone_away(key));
            };
            tokio::time::sleep(stall).await;
        }
        if let Some(slow) = self.slow.filter(|_| key.ends_with(".fcv2")) {
            tokio::time::sleep(slow).await;
        }
        if self.inner.exists(key).await? {
            self.rewritten.lock().unwrap().push(key.to_string());
        }
        self.inner.put(key, bytes).await
    }
}

fn gone_away(key: &str) -> crate::store::StoreError {
    crate::store::StoreError {
        key: key.to_string(),
        message: "the store went away".to_string(),
    }
}

#[async_trait]
impl ObjectStore for Failing {
    async fn get(&self, key: &str) -> crate::store::StoreResult<Option<Vec<u8>>> {
        if self.unreadable.lock().unwrap().contains(key) {
            return Err(gone_away(key));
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
        if !key.starts_with(self.objects) {
            self.inner.put(key, bytes).await?;
            return match self.unanswered {
                Some(unanswered) if unanswered == key => Err(gone_away(key)),
                _ => Ok(()),
            };
        }
        let writing = self.writing.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_writing.fetch_max(writing, Ordering::SeqCst);
        let put = self.put_object(key, bytes).await;
        self.writing.fetch_sub(1, Ordering::SeqCst);
        put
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

/// Let another run take over the job a stopped run left.
async fn end_lease(repo: &Repository) {
    repo.update(|state| {
        state.jobs[0].lease_until_ms = 0;
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_backup_is_resumed_from_its_progress() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    for i in 4..12 {
        insert(&fluree, "bk:main", &format!("m{i}"), &format!("main {i}")).await;
    }
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let backing = memory();
    let failing = Failing::over(Arc::clone(&backing), Some(25));
    let repo = Repository::init(failing.clone(), Policy { keep_days: None })
        .await
        .unwrap();
    let options = BackupOptions {
        segment: 2,
        ..options()
    };
    let (live, counts) = counted(live_dir.path());
    let stopped = run_backup(Arc::clone(&live), &repo, &cluster, &options).await;
    assert!(matches!(stopped, Err(Error::Store(_))), "{stopped:?}");
    let state = repo.state().await.unwrap();
    assert_eq!(state.jobs.len(), 1, "the stopped job stays registered");
    assert!(
        !backing
            .list(&format!("jobs/{}/progress/", state.jobs[0].id))
            .await
            .unwrap()
            .is_empty(),
        "the walk recorded progress"
    );

    // Another run takes the job over once its lease runs out.
    *failing.writes_left.lock().unwrap() = None;
    assert!(matches!(
        run_backup(Arc::clone(&live), &repo, &cluster, &options).await,
        Err(Error::Busy(_))
    ));
    end_lease(&repo).await;
    counts.reset();
    let report = run_backup(Arc::clone(&live), &repo, &cluster, &options)
        .await
        .unwrap();
    assert!(report.resumed);
    let rewritten = failing.rewritten.lock().unwrap().clone();
    assert!(rewritten.is_empty(), "objects written twice: {rewritten:?}");
    assert!(report.published.is_some());
    assert!(
        report.copied.commits_read < 12,
        "the resumed walk read {} commits",
        report.copied.commits_read
    );
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty());
    assert!(backing.list("jobs/").await.unwrap().is_empty());

    let target_dir = tempfile::tempdir().unwrap();
    run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    assert_eq!(
        names(&restored, "bk:main").await,
        names(&fluree, "bk:main").await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_checkpoints_are_collected_and_the_newest_still_restores() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let live = file_store(live_dir.path());
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let first = run_backup(
        Arc::clone(&live),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert!(first.expired.is_empty(), "the newest checkpoint stays");

    // New indexes supersede the first one's, which both branches named.
    insert(&fluree, "bk:main", "m4", "main 4").await;
    for ledger in ["bk:main", "bk:dev"] {
        fluree
            .reindex(ledger, ReindexOptions::default())
            .await
            .unwrap();
    }
    cluster.set(checkpoint(live_dir.path(), &fluree, 11).await);
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let second = run_backup(
        Arc::clone(&live),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    let first_id = first.published.unwrap().id;
    assert_eq!(second.expired, std::slice::from_ref(&first_id));
    let collected = second.collected.expect("collection ran");
    assert!(collected.objects_deleted > 0, "{collected:?}");
    assert!(collected.seals_deleted > 0, "{collected:?}");
    assert_eq!(collected.checkpoints_removed, [first_id]);
    let state = repo.state().await.unwrap();
    assert_eq!(state.checkpoints.len(), 1);
    assert!(state.expired.is_empty());
    assert!(state.jobs.is_empty());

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
async fn a_restore_refuses_a_store_that_holds_data() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let refused = run_restore(
        &repo,
        file_store(live_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await;
    assert!(matches!(refused, Err(Error::Restore(_))), "{refused:?}");
    assert!(cluster.installed.lock().unwrap().is_empty());
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty(), "a refused restore leaves no job");
    assert!(state.pins.is_empty(), "nor a pin");
}

/// Checkpoints as `inner` does, and fails every install, as a leader that
/// stopped answering would, recording the operation it was asked for.
struct InstallFails<'a> {
    inner: &'a FakeCluster,
    attempted: Mutex<Vec<String>>,
}

#[async_trait]
impl Cluster for InstallFails<'_> {
    async fn checkpoint(&self) -> crate::Result<Vec<u8>> {
        self.inner.checkpoint().await
    }

    async fn reads_store_of(&self, operation: &str) -> crate::Result<bool> {
        self.inner.reads_store_of(operation).await
    }

    async fn restore(&self, operation: &str, _file: &[u8]) -> crate::Result<u64> {
        self.attempted.lock().unwrap().push(operation.to_string());
        Err(Error::Cluster("the leader stopped answering".to_string()))
    }

    async fn abort_restore(&self, operation: &str) -> crate::Result<RestoreAbort> {
        self.inner.abort_restore(operation).await
    }
}

#[tokio::test]
async fn a_restore_stopped_before_its_install_resumes_in_its_store_and_installs_once() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();

    let target_dir = tempfile::tempdir().unwrap();
    let failing = InstallFails {
        inner: &cluster,
        attempted: Mutex::default(),
    };
    let stopped = run_restore(
        &repo,
        file_store(target_dir.path()),
        &failing,
        &RestoreOptions::default(),
    )
    .await;
    assert!(matches!(stopped, Err(Error::Cluster(_))), "{stopped:?}");
    let state = repo.state().await.unwrap();
    assert_eq!(state.jobs.len(), 1, "the stopped restore stays registered");
    assert_eq!(state.pins.len(), 1, "with its checkpoint pinned");

    // The target now holds what the stopped run copied; a run that takes
    // the job over resumes there rather than refusing it.
    end_lease(&repo).await;
    let report = run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    let attempted = failing.attempted.lock().unwrap().clone();
    let installed = cluster.installed.lock().unwrap().clone();
    assert_eq!(installed.len(), 1, "installed once");
    assert_eq!(
        installed[0].0, attempted[0],
        "under the stopped run's operation"
    );
    assert_eq!(report.operation, attempted[0]);
    assert_eq!(
        report.copied.objects_written, 0,
        "the resumed run found every object in place"
    );
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty() && state.pins.is_empty());
    assert!(
        file_store(target_dir.path())
            .get(RESTORE_MARKER_KEY)
            .await
            .unwrap()
            .is_none(),
        "the finished restore removes its marker"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_index_in_the_repository_stops_neither_collection_nor_a_restore() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo_store = memory();
    let repo = Repository::init(Arc::clone(&repo_store), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let live = file_store(live_dir.path());
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    insert(&fluree, "bk:main", "m4", "main 4").await;
    fluree
        .reindex("bk:main", ReindexOptions::default())
        .await
        .unwrap();
    let file = checkpoint(live_dir.path(), &fluree, 11).await;
    cluster.set(file.clone());
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let second = run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    let second = second.published.unwrap().id;

    // Main's index root in the repository no longer holds what its id says.
    let manifest = published_manifest(&repo, &second).await;
    let main = manifest.entry("bk:main").unwrap();
    assert!(main.coverage.index);
    let root: fluree_db_core::ContentId = main.index.as_ref().unwrap().parse().unwrap();
    let plan = crate::plan::plan(&NameServiceCheckpoint::from_json(&file).unwrap()).unwrap();
    let main = plan.branches.iter().find(|b| b.key == "bk:main").unwrap();
    let mut damaged = false;
    for key in crate::copy::candidate_keys(&root, &main.chain[0]) {
        let key = format!("{}{key}", crate::repo::OBJECTS);
        if repo_store.exists(&key).await.unwrap() {
            repo_store.put(&key, b"damaged").await.unwrap();
            damaged = true;
        }
    }
    assert!(damaged);

    // The next run expires the first checkpoint and collects around it.
    let third = run_backup(
        Arc::clone(&live),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(third.expired.len(), 1);
    let collected = third.collected.expect("collection ran");
    assert_eq!(collected.unreadable.len(), 1, "{collected:?}");
    assert_eq!(collected.checkpoints_removed, third.expired);
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty() && state.expired.is_empty());

    let target_dir = tempfile::tempdir().unwrap();
    let restored = run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(restored.reindex, ["bk:main"]);
    let installed = cluster.installed.lock().unwrap().clone();
    let installed = NameServiceCheckpoint::from_json(&installed[0].1).unwrap();
    for (key, entry) in &installed.data.refs {
        assert_eq!(entry.index.is_some(), key.branch == "dev", "{key:?}");
    }
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    assert_eq!(
        names(&restored, "bk:dev").await,
        names(&fluree, "bk:dev").await
    );
}

#[tokio::test]
async fn an_abandoned_restore_is_aborted_and_collection_goes_on() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let live = file_store(live_dir.path());
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();
    insert(&fluree, "bk:main", "m4", "main 4").await;
    cluster.set(checkpoint(live_dir.path(), &fluree, 11).await);
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    run_backup(Arc::clone(&live), &repo, &cluster, &options())
        .await
        .unwrap();

    let failing = InstallFails {
        inner: &cluster,
        attempted: Mutex::default(),
    };
    let abandoned_dir = tempfile::tempdir().unwrap();
    run_restore(
        &repo,
        file_store(abandoned_dir.path()),
        &failing,
        &RestoreOptions::default(),
    )
    .await
    .unwrap_err();
    let job = repo.state().await.unwrap().jobs[0].clone();

    // While the restore stays registered, nothing is collected.
    let blocked = run_backup(
        Arc::clone(&live),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(blocked.expired.len(), 1);
    assert!(blocked.collected.is_none());

    assert!(matches!(
        crate::abort_job(&repo, &job.id, Some(&cluster)).await,
        Err(Error::Busy(_))
    ));
    assert!(cluster.aborted.lock().unwrap().is_empty());
    end_lease(&repo).await;
    crate::abort_job(&repo, &job.id, Some(&cluster))
        .await
        .unwrap();
    assert_eq!(
        *cluster.aborted.lock().unwrap(),
        *failing.attempted.lock().unwrap(),
        "the cluster is asked to abort the restore's operation"
    );
    let state = repo.state().await.unwrap();
    assert!(state.jobs.is_empty() && state.pins.is_empty());

    let collected = run_backup(
        Arc::clone(&live),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert!(collected.collected.is_some());
    assert!(repo.state().await.unwrap().expired.is_empty());

    let target_dir = tempfile::tempdir().unwrap();
    run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    assert_eq!(
        names(&restored, "bk:main").await,
        names(&fluree, "bk:main").await
    );
}

#[tokio::test]
async fn graph_source_indexes_are_reported_by_how_they_come_back() {
    use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType};
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let mut file =
        NameServiceCheckpoint::from_json(&checkpoint(live_dir.path(), &fluree, 10).await).unwrap();
    let index = fluree_db_core::ContentId::new(
        fluree_db_core::ContentKind::GraphSourceSnapshot,
        b"an index snapshot",
    );
    for (name, source_type, indexed) in [
        ("search", GraphSourceType::Bm25, true),
        ("near", GraphSourceType::Vector, true),
        ("places", GraphSourceType::Geo, true),
        ("tables", GraphSourceType::Iceberg, false),
    ] {
        let mut record = GraphSourceRecord::new(name, "main", source_type, "{}", vec![]);
        if indexed {
            record.index_id = Some(index.clone());
            record.index_t = 3;
        }
        file.data
            .graph_sources
            .push((format!("{name}:main"), record));
    }
    file.data.graph_sources.sort_by(|a, b| a.0.cmp(&b.0));
    let cluster = FakeCluster::with([file.to_json()]);
    let repo = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();

    let backup = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert_eq!(backup.not_copied.len(), 1, "{:?}", backup.not_copied);
    assert!(backup.not_copied[0].contains("places:main"));
    let unchanged = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(unchanged.published.is_none());
    assert_eq!(
        unchanged.not_copied, backup.not_copied,
        "a run with nothing to publish still says what a restore lacks"
    );

    let target_dir = tempfile::tempdir().unwrap();
    let restored = run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    let ids = |sources: &[crate::GraphSourceRef]| -> Vec<String> {
        sources
            .iter()
            .map(|s| format!("{} {}", s.id, s.source_type))
            .collect()
    };
    assert_eq!(
        ids(&restored.resync),
        ["near:main Vector", "search:main Bm25"]
    );
    assert_eq!(ids(&restored.cannot_rebuild), ["places:main Geo"]);
    let installed = cluster.installed.lock().unwrap().clone();
    let installed = NameServiceCheckpoint::from_json(&installed[0].1).unwrap();
    assert!(installed
        .data
        .graph_sources
        .iter()
        .all(|(_, r)| r.index_id.is_none()));
}

/// A live deployment backed up twice, main reindexed between the two, into
/// a repository that keeps everything. Returns the two checkpoints' ids and
/// files.
async fn two_checkpoints(
    live_dir: &Path,
    fluree: &Fluree,
    repo: &Repository,
    cluster: &FakeCluster,
) -> [(String, Vec<u8>); 2] {
    let live = file_store(live_dir);
    let first = checkpoint(live_dir, fluree, 10).await;
    cluster.set(first.clone());
    let one = run_backup(Arc::clone(&live), repo, cluster, &options())
        .await
        .unwrap();
    insert(fluree, "bk:main", "m4", "main 4").await;
    fluree
        .reindex("bk:main", ReindexOptions::default())
        .await
        .unwrap();
    let second = checkpoint(live_dir, fluree, 11).await;
    cluster.set(second.clone());
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let two = run_backup(live, repo, cluster, &options()).await.unwrap();
    [
        (one.published.unwrap().id, first),
        (two.published.unwrap().id, second),
    ]
}

async fn published_manifest(repo: &Repository, id: &str) -> crate::repo::Manifest {
    let state = repo.state().await.unwrap();
    let published = state.checkpoints.iter().find(|c| c.id == id).unwrap();
    repo.manifest(published).await.unwrap()
}

/// Write over checkpoint `id`'s manifest.
async fn damage_manifest(repo: &Repository, id: &str, bytes: &[u8]) {
    let state = repo.state().await.unwrap();
    let published = state.checkpoints.iter().find(|c| c.id == id).unwrap();
    let key = crate::repo::manifest_key(id, &published.manifest);
    assert!(repo.store().exists(&key).await.unwrap());
    repo.store().put(&key, bytes).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_manifest_that_is_not_the_one_published_vouches_for_nothing() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let cluster = FakeCluster::default();
    let [(first, _), (second, _)] =
        two_checkpoints(live_dir.path(), &fluree, &repo, &cluster).await;

    // The second checkpoint's manifest now reads as the first's, which
    // covers an index the second does not name.
    let old = crate::repo::to_json(&published_manifest(&repo, &first).await);
    damage_manifest(&repo, &second, &old).await;

    // Collection keeps the indexes the second may cover.
    let collected = run_backup(
        file_store(live_dir.path()),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert!(collected.published.is_none());
    let collected = collected.collected.expect("collection ran");
    assert_eq!(collected.objects_deleted, 0, "{collected:?}");
    assert_eq!(collected.unreadable.len(), 2, "one per branch");

    let restore = |checkpoint: String| {
        let (repo, cluster) = (&repo, FakeCluster::default());
        async move {
            let target_dir = tempfile::tempdir().unwrap();
            let restored = run_restore(
                repo,
                file_store(target_dir.path()),
                &cluster,
                &RestoreOptions {
                    checkpoint: Some(checkpoint),
                    ..RestoreOptions::default()
                },
            )
            .await
            .unwrap();
            let installed = cluster.installed.lock().unwrap().clone();
            let installed = NameServiceCheckpoint::from_json(&installed[0].1).unwrap();
            let indexed = installed
                .data
                .refs
                .iter()
                .filter(|(_, e)| e.index.is_some());
            (restored.reindex, indexed.count())
        }
    };
    assert_eq!(
        restore(second).await,
        (vec!["bk:dev".to_string(), "bk:main".to_string()], 0)
    );

    // The next backup takes nothing from it, and covers both again.
    insert(&fluree, "bk:dev", "d1", "dev 1").await;
    cluster.set(checkpoint(live_dir.path(), &fluree, 12).await);
    let third = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    let third = third.published.unwrap().id;
    assert_eq!(restore(third).await, (Vec::new(), 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn collection_deletes_nothing_when_a_retained_checkpoint_is_not_the_file_published() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let repo_store = memory();
    let repo = Repository::init(Arc::clone(&repo_store), Policy { keep_days: Some(0) })
        .await
        .unwrap();
    let cluster = FakeCluster::default();
    let [(first, _), (second, file)] =
        two_checkpoints(live_dir.path(), &fluree, &repo, &cluster).await;

    // The second checkpoint's file now reads as a checkpoint of dev alone.
    let key = crate::repo::checkpoint_file_key(&second);
    let dev_only = checkpoint_of(live_dir.path(), &fluree, 11, &["dev"]).await;
    repo_store.put(&key, &dev_only).await.unwrap();

    let third = run_backup(
        file_store(live_dir.path()),
        &repo,
        &cluster,
        &BackupOptions::default(),
    )
    .await
    .unwrap();
    assert!(third.published.is_none());
    assert_eq!(third.expired, std::slice::from_ref(&first));
    let collected = third.collected.expect("collection ran");
    assert_eq!(collected.objects_deleted + collected.seals_deleted, 0);
    assert!(collected.checkpoints_removed.is_empty());
    assert_eq!(collected.unreadable.len(), 1, "{:?}", collected.unreadable);
    assert_eq!(repo.state().await.unwrap().expired[0].id, first);

    // Repaired, the second checkpoint restores with every index.
    repo_store.put(&key, &file).await.unwrap();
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
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_backup_whose_checkpoint_file_was_damaged_takes_a_new_one() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let file = checkpoint(live_dir.path(), &fluree, 10).await;
    let cluster = FakeCluster::with([file.clone()]);
    let backing = memory();
    let failing = Failing::over(Arc::clone(&backing), Some(5));
    let repo = Repository::init(failing.clone(), Policy { keep_days: None })
        .await
        .unwrap();
    let stopped = run_backup(file_store(live_dir.path()), &repo, &cluster, &options()).await;
    assert!(matches!(stopped, Err(Error::Store(_))), "{stopped:?}");
    let job = repo.state().await.unwrap().jobs[0].clone();
    let record: crate::repo::JobRecord = repo
        .get_json(&crate::repo::job_key(&job.id))
        .await
        .unwrap()
        .unwrap();
    let key = crate::repo::checkpoint_file_key(&record.checkpoint.unwrap().id);
    let dev_only = checkpoint_of(live_dir.path(), &fluree, 10, &["dev"]).await;
    backing.put(&key, &dev_only).await.unwrap();

    *failing.writes_left.lock().unwrap() = None;
    end_lease(&repo).await;
    let report = run_backup(file_store(live_dir.path()), &repo, &cluster, &options())
        .await
        .unwrap();
    assert!(report.resumed);
    let published = report.published.unwrap();
    assert_eq!(published.digest, checkpoint_digest(&file));
    assert_eq!(report.branches, 2);

    let target_dir = tempfile::tempdir().unwrap();
    run_restore(
        &repo,
        file_store(target_dir.path()),
        &cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = open(target_dir.path()).await;
    assert_eq!(
        names(&restored, "bk:main").await,
        names(&fluree, "bk:main").await
    );
}
