//! Backups of encrypted stores, into repositories encrypted under keys of
//! their own.

use super::*;
use crate::encrypt::EncryptedStore;
use fluree_db_crypto::{key_id_of_header, EncryptionKey, MultiKeyProvider};

const SERVER: [u8; 32] = [1; 32];
const REPOSITORY: [u8; 32] = [2; 32];
const NEW_SERVER: [u8; 32] = [3; 32];

fn under(store: Arc<dyn ObjectStore>, keys: &[([u8; 32], u32)]) -> Arc<dyn ObjectStore> {
    let current = keys[0].1;
    let keys = keys.iter().map(|(k, id)| EncryptionKey::new(*k, *id));
    let keys = MultiKeyProvider::new(keys.collect(), current).unwrap();
    Arc::new(EncryptedStore::new(store, Arc::new(keys)))
}

fn server(dir: &Path, key: [u8; 32]) -> Fluree {
    FlureeBuilder::file(dir.to_string_lossy().to_string())
        .without_indexing()
        .with_encryption_key(key)
        .build()
        .unwrap()
}

/// [`fixture`], in a store encrypted under [`SERVER`].
async fn encrypted_fixture(dir: &Path) -> Fluree {
    let fluree = server(dir, SERVER);
    fluree.create_ledger(LEDGER).await.unwrap();
    insert(&fluree, "bk:main", "m0", "main 0").await;
    fluree
        .reindex("bk:main", ReindexOptions::default())
        .await
        .unwrap();
    insert(&fluree, "bk:main", "m1", "main 1").await;
    fluree
}

async fn init(store: Arc<dyn ObjectStore>) -> Repository {
    Repository::init(store, Policy { keep_days: None })
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_store_is_encrypted_under_its_own_key() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = encrypted_fixture(live_dir.path()).await;
    let taken = checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await;
    let live = under(file_store(live_dir.path()), &[(SERVER, 0)]);
    let raw = memory();
    let repo = init(under(raw.clone(), &[(REPOSITORY, 7)])).await;
    let cluster = FakeCluster::with([taken]);
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert_eq!(report.uncovered, []);

    let keys = raw.list("").await.unwrap();
    assert!(keys.iter().any(|key| key == "state.json"));
    for key in keys {
        let bytes = raw.get(&key).await.unwrap().unwrap();
        assert_eq!(key_id_of_header(&bytes).ok(), Some(7), "{key}");
    }

    let target_dir = tempfile::tempdir().unwrap();
    let target = under(file_store(target_dir.path()), &[(NEW_SERVER, 0)]);
    let report = run_restore(&repo, target, &cluster, &RestoreOptions::default())
        .await
        .unwrap();
    assert_eq!(report.reindex, Vec::<String>::new());
    copy_nameservice(live_dir.path(), target_dir.path());
    let restored = server(target_dir.path(), NEW_SERVER);
    assert_eq!(names(&restored, "bk:main").await, ["main 0", "main 1"]);
}

/// Every object of the store is rewritten, and none is copied again.
#[tokio::test(flavor = "multi_thread")]
async fn rotating_the_servers_key_costs_a_backup_nothing() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = encrypted_fixture(live_dir.path()).await;
    let raw = file_store(live_dir.path());
    let old = under(raw.clone(), &[(SERVER, 0)]);
    let new = under(raw.clone(), &[(NEW_SERVER, 1)]);
    let repo = init(under(memory(), &[(REPOSITORY, 0)])).await;
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    run_backup(Arc::clone(&old), &repo, &cluster, &options())
        .await
        .unwrap();

    insert(&fluree, "bk:main", "m2", "main 2").await;
    cluster.set(checkpoint_of(live_dir.path(), &fluree, 11, &["main"]).await);
    let mut rotated = 0;
    for key in raw.list("bk/").await.unwrap() {
        let bytes = old.get(&key).await.unwrap().unwrap();
        new.put(&key, &bytes).await.unwrap();
        rotated += 1;
    }
    assert!(rotated > 5, "{rotated}");
    let report = run_backup(new, &repo, &cluster, &options()).await.unwrap();
    assert!(report.published.is_some());
    assert_eq!(report.copied.objects_written, 1, "the new commit alone");
}

#[tokio::test(flavor = "multi_thread")]
async fn encrypted_data_is_stored_in_the_clear_only_when_allowed() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = encrypted_fixture(live_dir.path()).await;
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    let live = under(file_store(live_dir.path()), &[(SERVER, 0)]);

    let plain = init(memory()).await;
    let refused = run_backup(Arc::clone(&live), &plain, &cluster, &options()).await;
    assert!(
        matches!(refused, Err(Error::Plaintext { .. })),
        "{refused:?}"
    );
    assert!(plain.state().await.unwrap().jobs.is_empty());
    let allowed = BackupOptions {
        allow_plaintext: true,
        ..options()
    };
    let report = run_backup(Arc::clone(&live), &plain, &cluster, &allowed).await;
    assert!(report.unwrap().published.is_some());

    let repo = init(under(memory(), &[(REPOSITORY, 0)])).await;
    run_backup(live, &repo, &cluster, &options()).await.unwrap();
    let refused = run_restore(&repo, memory(), &cluster, &RestoreOptions::default()).await;
    assert!(
        matches!(refused, Err(Error::Plaintext { .. })),
        "{refused:?}"
    );
    let allowed = RestoreOptions {
        allow_plaintext: true,
        ..RestoreOptions::default()
    };
    run_restore(&repo, memory(), &cluster, &allowed)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_repository_opens_only_with_its_key() {
    let raw = memory();
    init(under(raw.clone(), &[(REPOSITORY, 0)])).await;

    let without = Repository::open(raw.clone()).await;
    assert!(matches!(without, Err(Error::NeedsKey)), "{without:?}");
    let other = Repository::open(under(raw.clone(), &[(SERVER, 0)])).await;
    assert!(matches!(other, Err(Error::Corrupt { .. })), "{other:?}");
    let unknown = Repository::open(under(raw.clone(), &[(REPOSITORY, 1)])).await;
    assert!(
        matches!(&unknown, Err(Error::Store(e)) if e.message.contains("key ID: 0")),
        "{unknown:?}"
    );
    // A second key is added in front of the first.
    let both = under(raw, &[(SERVER, 1), (REPOSITORY, 0)]);
    let repo = Repository::open(both).await.unwrap();
    repo.set_policy(Policy { keep_days: Some(3) })
        .await
        .unwrap();
    assert_eq!(repo.state().await.unwrap().policy.keep_days, Some(3));
}

/// A repository described as a server's storage is, with a set of keys.
#[tokio::test]
async fn a_repository_opens_from_a_connection_config() {
    use crate::open::{config_store, location_store, Access};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let old = "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=";
    let new = "AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM=";
    let first = location_store(path, None, Some(old)).await;
    init(first.unwrap()).await;

    let config = json!({
        "@context": {"@base": "https://example.org/config/", "@vocab": "https://ns.flur.ee/system#"},
        "@graph": [
            {
                "@id": "repository", "@type": "Storage", "filePath": path,
                "AES256Keys": [
                    {"keyId": 0, "AES256Key": old},
                    {"keyId": 1, "AES256Key": new}
                ],
                "AES256CurrentKey": 1
            },
            {"@id": "connection", "@type": "Connection", "indexStorage": {"@id": "repository"}}
        ]
    });
    let store = config_store(&config, Access::Write).await.unwrap();
    assert!(store.encrypted());
    let repo = Repository::open(store).await.unwrap();
    repo.set_policy(Policy { keep_days: Some(3) })
        .await
        .unwrap();
    let state = file_store(dir.path()).get("state.json").await.unwrap();
    assert_eq!(key_id_of_header(&state.unwrap()).unwrap(), 1);
}

/// A part of an index that no longer decrypts leaves the index out of the
/// backup, as one that does not match its id does.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_part_of_an_encrypted_index_leaves_the_index_out() {
    let live_dir = tempfile::tempdir().unwrap();
    let fluree = encrypted_fixture(live_dir.path()).await;
    let raw = file_store(live_dir.path());
    let keys = raw.list("bk/").await.unwrap();
    let part = keys.iter().find(|key| key.ends_with(".fli"));
    let part = part.unwrap_or_else(|| panic!("a leaf among {keys:?}"));
    let mut envelope = raw.get(part).await.unwrap().unwrap();
    *envelope.last_mut().unwrap() ^= 1;
    raw.put(part, &envelope).await.unwrap();

    let repo = init(under(memory(), &[(REPOSITORY, 0)])).await;
    let cluster = FakeCluster::with([checkpoint_of(live_dir.path(), &fluree, 10, &["main"]).await]);
    let live = under(raw, &[(SERVER, 0)]);
    let report = run_backup(live, &repo, &cluster, &options()).await.unwrap();
    assert!(report.published.is_some());
    assert_eq!(report.uncovered.len(), 1, "{:?}", report.uncovered);
}
