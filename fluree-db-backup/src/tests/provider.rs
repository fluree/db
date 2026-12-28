//! Index parts copied by a storage provider, against a stand-in for one.

use fluree_db_core::{MemoryStorage, StorageRead, StorageWrite};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::store::{Provider, ProviderCopy, ProviderObject, StoreError, StoreResult};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Answers {
    /// Copies, and gives the digest of what it wrote.
    Digest,
    /// Copies, and gives no digest.
    NoDigest,
    /// Refuses every copy.
    Refusal,
    /// As `Digest`, but refuses the third copy it is asked for.
    OneRefusal,
}

/// A provider's buckets.
#[derive(Debug, Default)]
struct Buckets {
    by_name: Mutex<HashMap<String, MemoryStorage>>,
    copies: AtomicUsize,
}

#[derive(Debug)]
struct Bucket {
    name: &'static str,
    storage: MemoryStorage,
    buckets: Arc<Buckets>,
    answers: Answers,
}

impl Buckets {
    fn open(self: &Arc<Self>, name: &'static str, answers: Answers) -> Arc<dyn ObjectStore> {
        let storage = MemoryStorage::new();
        let mut buckets = self.by_name.lock().unwrap();
        buckets.insert(name.to_string(), storage.clone());
        let bucket = Bucket {
            name,
            storage: storage.clone(),
            buckets: Arc::clone(self),
            answers,
        };
        Arc::new(StorageStore::with_provider(storage, Arc::new(bucket)))
    }

    fn copies(&self) -> usize {
        self.copies.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Provider for Bucket {
    fn object(&self, address: &str) -> StoreResult<ProviderObject> {
        Ok(ProviderObject {
            endpoint: None,
            bucket: self.name.to_string(),
            key: address.to_string(),
        })
    }

    async fn copy(&self, source: &ProviderObject, address: &str) -> StoreResult<ProviderCopy> {
        let nth = self.buckets.copies.fetch_add(1, Ordering::SeqCst) + 1;
        if self.answers == Answers::Refusal || self.answers == Answers::OneRefusal && nth == 3 {
            return Err(StoreError::new(address, "access denied"));
        }
        if self.storage.exists(address).await.unwrap() {
            return Ok(ProviderCopy::Exists);
        }
        let from = self.buckets.by_name.lock().unwrap()[&source.bucket].clone();
        let Ok(bytes) = from.read_bytes(&source.key).await else {
            return Ok(ProviderCopy::SourceMissing);
        };
        self.storage.write_bytes(address, &bytes).await.unwrap();
        let sha256 = (self.answers != Answers::NoDigest).then(|| Sha256::digest(&bytes).into());
        Ok(ProviderCopy::Copied { sha256 })
    }
}

/// Put every object under `dir` in `store`.
pub(super) async fn upload(dir: &Path, store: &Arc<dyn ObjectStore>) {
    let files = file_store(dir);
    for key in files.list("").await.unwrap() {
        // An empty lock file reads as absent.
        if let Some(bytes) = files.get(&key).await.unwrap() {
            store.put(&key, &bytes).await.unwrap();
        }
    }
}

async fn assert_restores(
    repo: &Repository,
    cluster: &FakeCluster,
    live_dir: &Path,
    fluree: &Fluree,
) {
    let target_dir = tempfile::tempdir().unwrap();
    let restored = run_restore(
        repo,
        file_store(target_dir.path()),
        cluster,
        &RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    copy_nameservice(live_dir, target_dir.path());
    let restored = open(target_dir.path()).await;
    for ledger in ["bk:main", "bk:dev"] {
        assert_eq!(names(&restored, ledger).await, names(fluree, ledger).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_copies_index_parts_and_they_are_not_read() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let buckets = Arc::new(Buckets::default());
    let live = buckets.open("live", Answers::Digest);
    upload(live_dir.path(), &live).await;
    let (live, counts) = Counting::wrap(live);
    let repo_store = buckets.open("repo", Answers::Digest);
    let repo = Repository::init(repo_store, Policy { keep_days: None })
        .await
        .unwrap();
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
    let copied = report.copied.copied_by_provider;
    assert!(copied > 0);
    let read = counts.get_keys.lock().unwrap().clone();
    assert!(
        !read.iter().any(|key| key.ends_with(".fli")),
        "leaves read: {read:?}"
    );

    let target = buckets.open("target", Answers::Digest);
    let restored = run_restore(&repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap();
    assert!(restored.reindex.is_empty(), "{:?}", restored.reindex);
    assert_eq!(restored.copied.copied_by_provider, copied);
    cluster.installed.lock().unwrap().clear();
    assert_restores(&repo, &cluster, live_dir.path(), &fluree).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_that_gives_no_digest_or_refuses_is_not_relied_on() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let first = checkpoint(live_dir.path(), &fluree, 10).await;
    for answers in [Answers::NoDigest, Answers::Refusal] {
        let cluster = FakeCluster::with([first.clone()]);
        let buckets = Arc::new(Buckets::default());
        let live = buckets.open("live", answers);
        upload(live_dir.path(), &live).await;
        let repo_store = buckets.open("repo", answers);
        let repo = Repository::init(Arc::clone(&repo_store), Policy { keep_days: None })
            .await
            .unwrap();
        let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
        assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
        assert_eq!(report.copied.copied_by_provider, 0, "{answers:?}");
        assert_eq!(buckets.copies(), 1, "{answers:?}: asked once");
        assert_restores(&repo, &cluster, live_dir.path(), &fluree).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_part_a_provider_copied_is_taken_away_and_its_index_not_covered() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let buckets = Arc::new(Buckets::default());
    let live = buckets.open("live", Answers::Digest);
    upload(live_dir.path(), &live).await;
    // A leaf the checkpoint's index reaches: a backup of it copies it.
    let whole = Repository::init(memory(), Policy { keep_days: None })
        .await
        .unwrap();
    run_backup(Arc::clone(&live), &whole, &cluster, &options())
        .await
        .unwrap();
    let objects = whole.store().list(crate::repo::OBJECTS).await.unwrap();
    let key = objects.iter().find(|key| key.ends_with(".fli")).unwrap();
    let leaf = key.strip_prefix(crate::repo::OBJECTS).unwrap();
    live.put(leaf, b"not the leaf").await.unwrap();

    let repo_store = buckets.open("repo", Answers::Digest);
    let repo = Repository::init(Arc::clone(&repo_store), Policy { keep_days: None })
        .await
        .unwrap();
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.published.is_some());
    assert!(!report.uncovered.is_empty());
    assert!(!repo_store.exists(key).await.unwrap(), "{key} was left");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_refusal_from_a_provider_that_copies_costs_one_object() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint(live_dir.path(), &fluree, 10).await]);
    let buckets = Arc::new(Buckets::default());
    let live = buckets.open("live", Answers::OneRefusal);
    upload(live_dir.path(), &live).await;
    let repo_store = buckets.open("repo", Answers::OneRefusal);
    let repo = Repository::init(repo_store, Policy { keep_days: None })
        .await
        .unwrap();
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.uncovered.is_empty(), "{:?}", report.uncovered);
    assert!(buckets.copies() > 3);
    let copied = report.copied.copied_by_provider as usize;
    assert_eq!(copied, buckets.copies() - 1);
    assert_restores(&repo, &cluster, live_dir.path(), &fluree).await;
}
