//! The object stores a backup reads and writes: the live deployment's store
//! and the backup repository, behind one small interface.
//!
//! Keys are paths relative to the store's root, the same paths the live
//! store's addresses carry after `fluree:<method>://`. The repository keeps
//! an object at its live key under a prefix, so a copy in either direction
//! maps key to key.

use async_trait::async_trait;
use fluree_db_core::{
    CasAction, CasOutcome, StorageCas, StorageExtError, StorageMethod, StorageRead, StorageWrite,
};
use std::fmt::Debug;
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
#[error("{key}: {message}")]
pub struct StoreError {
    pub key: String,
    pub message: String,
    /// The object is there, but does not decrypt.
    pub damaged: bool,
}

impl StoreError {
    pub(crate) fn new(key: &str, message: impl ToString) -> Self {
        Self {
            key: key.to_string(),
            message: message.to_string(),
            damaged: false,
        }
    }

    pub(crate) fn damaged(key: &str, message: impl ToString) -> Self {
        Self {
            damaged: true,
            ..Self::new(key, message)
        }
    }
}

pub type StoreResult<T> = std::result::Result<T, StoreError>;

/// Where a storage provider keeps an object, for another store of the same
/// provider to copy it from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderObject {
    /// The endpoint of the service that holds it, `None` for the provider's
    /// own.
    pub endpoint: Option<String>,
    pub bucket: String,
    pub key: String,
}

/// How [`ObjectStore::copy_within`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderCopy {
    /// Copied. `sha256` is the digest the provider gives for the object it
    /// wrote, when it gives one.
    Copied {
        sha256: Option<[u8; 32]>,
    },
    /// An object is at the key already; it was left as it is.
    Exists,
    SourceMissing,
    /// The object is not with this store's provider.
    Unsupported,
}

/// A storage provider that copies objects itself.
#[async_trait]
pub trait Provider: Debug + Send + Sync {
    /// Where the object at `address` is.
    fn object(&self, address: &str) -> StoreResult<ProviderObject>;

    /// Copy `source` to `address`, unless an object is there.
    async fn copy(&self, source: &ProviderObject, address: &str) -> StoreResult<ProviderCopy>;
}

/// What the backup needs of a store.
#[async_trait]
pub trait ObjectStore: Debug + Send + Sync {
    /// The object's bytes, `None` when it is absent.
    async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>>;

    async fn exists(&self, key: &str) -> StoreResult<bool>;

    /// Every key under `prefix`, in no particular order.
    async fn list(&self, prefix: &str) -> StoreResult<Vec<String>>;

    /// [`Self::list`], with each object's size where the store lists it, and
    /// 0 where it does not.
    async fn list_sized(&self, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        let keys = self.list(prefix).await?;
        Ok(keys.into_iter().map(|key| (key, 0)).collect())
    }

    /// Write `bytes` at `key`. For objects whose key decides their bytes,
    /// and for records only one job holder writes.
    async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()>;

    /// Write `bytes` at `key` unless an object is there, atomically. `true`
    /// when written.
    async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool>;

    /// Replace the object at `key` with `bytes` if it still holds `expected`
    /// (`None`: if it is still absent). `true` when replaced.
    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> StoreResult<bool>;

    /// Remove the object at `key`; removing an absent object succeeds.
    async fn delete(&self, key: &str) -> StoreResult<()>;

    /// [`Self::delete`] every key of `keys`.
    async fn delete_all(&self, keys: &[String]) -> StoreResult<()> {
        for key in keys {
            self.delete(key).await?;
        }
        Ok(())
    }

    /// Put every write made so far on the device, before something that
    /// names those objects is published.
    async fn sync(&self) -> StoreResult<()> {
        Ok(())
    }

    /// Where the provider keeps the object at `key`, `None` for a store
    /// whose provider does not copy objects itself.
    fn provider_object(&self, key: &str) -> StoreResult<Option<ProviderObject>> {
        let _ = key;
        Ok(None)
    }

    /// Have the provider copy `source` to `key` unless an object is there,
    /// without its bytes passing through this process.
    async fn copy_within(&self, source: &ProviderObject, key: &str) -> StoreResult<ProviderCopy> {
        let _ = (source, key);
        Ok(ProviderCopy::Unsupported)
    }

    /// Whether everything written here is encrypted.
    fn encrypted(&self) -> bool {
        false
    }

    /// Whether a server over this store reads an erased commit as its
    /// replacement, as it does over one folder of files only.
    fn holds_erasures(&self) -> bool {
        false
    }
}

/// An [`ObjectStore`] over one of the storage backends (file, S3, memory).
#[derive(Debug, Clone)]
pub struct StorageStore<S> {
    storage: S,
    provider: Option<Arc<dyn Provider>>,
}

impl<S> StorageStore<S> {
    pub fn new(storage: S) -> Self {
        Self {
            storage,
            provider: None,
        }
    }

    /// A store whose provider copies objects itself.
    pub fn with_provider(storage: S, provider: Arc<dyn Provider>) -> Self {
        Self {
            storage,
            provider: Some(provider),
        }
    }
}

impl<S: StorageMethod> StorageStore<S> {
    fn address(&self, key: &str) -> String {
        format!("fluree:{}://{key}", self.storage.storage_method())
    }
}

/// The key an address or listed name stands for: backends list either full
/// addresses or keys.
pub(crate) fn key_of(listed: &str) -> &str {
    listed.split_once("://").map_or(listed, |(_, key)| key)
}

#[async_trait]
impl<S> ObjectStore for StorageStore<S>
where
    S: StorageRead + StorageWrite + StorageCas + StorageMethod + Clone + Debug + 'static,
{
    async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>> {
        match self.storage.read_bytes(&self.address(key)).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(fluree_db_core::Error::NotFound(_)) => Ok(None),
            Err(e) => Err(StoreError::new(key, e)),
        }
    }

    async fn exists(&self, key: &str) -> StoreResult<bool> {
        self.storage
            .exists(&self.address(key))
            .await
            .map_err(|e| StoreError::new(key, e))
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<String>> {
        // An address needs a path: S3 refuses `fluree:s3://`. Every backend
        // takes an empty prefix as the whole store.
        let address = if prefix.is_empty() {
            String::new()
        } else {
            self.address(prefix)
        };
        let listed = self
            .storage
            .list_prefix(&address)
            .await
            .map_err(|e| StoreError::new(prefix, e))?;
        Ok(listed
            .iter()
            .map(|listed| key_of(listed).to_string())
            .filter(|key| key.starts_with(prefix))
            .collect())
    }

    async fn list_sized(&self, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        // Only a remote store lists sizes, and there one request does both.
        if prefix.is_empty() || !self.storage.is_remote() {
            let keys = self.list(prefix).await?;
            return Ok(keys.into_iter().map(|key| (key, 0)).collect());
        }
        let listed = self
            .storage
            .list_prefix_with_metadata(&self.address(prefix))
            .await
            .map_err(|e| StoreError::new(prefix, e))?;
        Ok(listed
            .into_iter()
            .map(|object| (key_of(&object.address).to_string(), object.size_bytes))
            .filter(|(key, _)| key.starts_with(prefix))
            .collect())
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        self.storage
            .write_bytes(&self.address(key), bytes)
            .await
            .map_err(|e| StoreError::new(key, e))
    }

    async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool> {
        self.storage
            .insert(&self.address(key), bytes)
            .await
            .map_err(|e| StoreError::new(key, e))
    }

    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> StoreResult<bool> {
        let outcome = self
            .storage
            .compare_and_swap(&self.address(key), move |current| {
                Ok::<_, StorageExtError>(if current == expected.as_deref() {
                    CasAction::Write(bytes.clone())
                } else {
                    CasAction::Abort(())
                })
            })
            .await
            .map_err(|e| StoreError::new(key, e))?;
        Ok(matches!(outcome, CasOutcome::Written))
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        match self.storage.delete(&self.address(key)).await {
            Ok(()) | Err(fluree_db_core::Error::NotFound(_)) => Ok(()),
            Err(e) => Err(StoreError::new(key, e)),
        }
    }

    async fn delete_all(&self, keys: &[String]) -> StoreResult<()> {
        let addresses: Vec<String> = keys.iter().map(|key| self.address(key)).collect();
        match self.storage.delete_many(&addresses).await.pop() {
            None => Ok(()),
            Some((address, e)) => Err(StoreError::new(key_of(&address), e)),
        }
    }

    async fn sync(&self) -> StoreResult<()> {
        self.storage
            .sync()
            .await
            .map_err(|e| StoreError::new("", e))
    }

    fn provider_object(&self, key: &str) -> StoreResult<Option<ProviderObject>> {
        let provider = self.provider.as_ref();
        provider.map(|p| p.object(&self.address(key))).transpose()
    }

    async fn copy_within(&self, source: &ProviderObject, key: &str) -> StoreResult<ProviderCopy> {
        match &self.provider {
            Some(provider) => provider.copy(source, &self.address(key)).await,
            None => Ok(ProviderCopy::Unsupported),
        }
    }

    fn holds_erasures(&self) -> bool {
        self.storage.storage_method() == "file"
    }
}

/// A live store whose commit history sits apart from its indexes, routed
/// as the server routes it.
#[derive(Debug, Clone)]
pub struct TieredStore {
    commit: Arc<dyn ObjectStore>,
    index: Arc<dyn ObjectStore>,
}

impl TieredStore {
    pub fn new(commit: Arc<dyn ObjectStore>, index: Arc<dyn ObjectStore>) -> Self {
        Self { commit, index }
    }

    fn route(&self, key: &str) -> &Arc<dyn ObjectStore> {
        if fluree_db_api::tier_routes_to_commit(key) {
            &self.commit
        } else {
            &self.index
        }
    }
}

#[async_trait]
impl ObjectStore for TieredStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>> {
        self.route(key).get(key).await
    }

    async fn exists(&self, key: &str) -> StoreResult<bool> {
        self.route(key).exists(key).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<String>> {
        let listed = self.list_sized(prefix).await?;
        Ok(listed.into_iter().map(|(key, _)| key).collect())
    }

    async fn list_sized(&self, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        let mut keys = self.commit.list_sized(prefix).await?;
        keys.retain(|(key, _)| fluree_db_api::tier_routes_to_commit(key));
        // A prefix that names the commit tier holds nothing of the other.
        if !fluree_db_api::tier_routes_to_commit(prefix) {
            let mut index = self.index.list_sized(prefix).await?;
            index.retain(|(key, _)| !fluree_db_api::tier_routes_to_commit(key));
            keys.extend(index);
        }
        Ok(keys)
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        self.route(key).put(key, bytes).await
    }

    async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool> {
        self.route(key).create(key, bytes).await
    }

    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> StoreResult<bool> {
        self.route(key).replace(key, expected, bytes).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.route(key).delete(key).await
    }

    async fn delete_all(&self, keys: &[String]) -> StoreResult<()> {
        let (commit, index): (Vec<String>, Vec<String>) = keys
            .iter()
            .cloned()
            .partition(|key| fluree_db_api::tier_routes_to_commit(key));
        self.commit.delete_all(&commit).await?;
        self.index.delete_all(&index).await
    }

    async fn sync(&self) -> StoreResult<()> {
        self.commit.sync().await?;
        self.index.sync().await
    }

    fn provider_object(&self, key: &str) -> StoreResult<Option<ProviderObject>> {
        self.route(key).provider_object(key)
    }

    async fn copy_within(&self, source: &ProviderObject, key: &str) -> StoreResult<ProviderCopy> {
        self.route(key).copy_within(source, key).await
    }

    fn encrypted(&self) -> bool {
        self.commit.encrypted() && self.index.encrypted()
    }
}

/// Objects of one store under a key prefix: the live store with none, the
/// repository's object area with its representation's prefix.
#[derive(Debug, Clone)]
pub(crate) struct Area {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: String,
}

impl Area {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: prefix.into(),
        }
    }

    pub fn key(&self, live_key: &str) -> String {
        format!("{}{live_key}", self.prefix)
    }

    pub fn provider_object(&self, live_key: &str) -> StoreResult<Option<ProviderObject>> {
        self.store.provider_object(&self.key(live_key))
    }

    pub async fn copy_within(
        &self,
        source: &ProviderObject,
        live_key: &str,
    ) -> StoreResult<ProviderCopy> {
        self.store.copy_within(source, &self.key(live_key)).await
    }

    pub async fn get(&self, live_key: &str) -> StoreResult<Option<Vec<u8>>> {
        self.store.get(&self.key(live_key)).await
    }

    pub async fn exists(&self, live_key: &str) -> StoreResult<bool> {
        self.store.exists(&self.key(live_key)).await
    }

    pub async fn put(&self, live_key: &str, bytes: &[u8]) -> StoreResult<()> {
        self.store.put(&self.key(live_key), bytes).await
    }

    /// Live keys under `live_prefix`.
    pub async fn list(&self, live_prefix: &str) -> StoreResult<Vec<String>> {
        let listed = self.list_sized(live_prefix).await?;
        Ok(listed.into_iter().map(|(key, _)| key).collect())
    }

    /// Live keys under `live_prefix`, with [`ObjectStore::list_sized`]'s
    /// sizes.
    pub async fn list_sized(&self, live_prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        let listed = self.store.list_sized(&self.key(live_prefix)).await?;
        Ok(listed
            .into_iter()
            .filter_map(|(key, size)| Some((key.strip_prefix(&self.prefix)?.to_string(), size)))
            .collect())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use fluree_db_core::MemoryStorage;
    use std::sync::atomic::{AtomicU64, Ordering};

    pub fn memory() -> Arc<dyn ObjectStore> {
        Arc::new(StorageStore::new(MemoryStorage::new()))
    }

    /// Counts the calls that reach a store, for tests that bound the work a
    /// backup does.
    #[derive(Debug, Default)]
    pub struct Counts {
        pub gets: AtomicU64,
        pub exists: AtomicU64,
        pub lists: AtomicU64,
        pub creates: AtomicU64,
        pub replaces: AtomicU64,
        pub deletes: AtomicU64,
        pub get_keys: std::sync::Mutex<Vec<String>>,
    }

    impl Counts {
        pub fn reset(&self) {
            for c in [
                &self.gets,
                &self.exists,
                &self.lists,
                &self.creates,
                &self.replaces,
                &self.deletes,
            ] {
                c.store(0, Ordering::SeqCst);
            }
            self.get_keys.lock().unwrap().clear();
        }
        pub fn gets(&self) -> u64 {
            self.gets.load(Ordering::SeqCst)
        }
    }

    #[derive(Debug)]
    pub struct Counting {
        pub inner: Arc<dyn ObjectStore>,
        pub counts: Arc<Counts>,
    }

    impl Counting {
        pub fn wrap(inner: Arc<dyn ObjectStore>) -> (Arc<dyn ObjectStore>, Arc<Counts>) {
            let counts = Arc::new(Counts::default());
            (
                Arc::new(Self {
                    inner,
                    counts: Arc::clone(&counts),
                }),
                counts,
            )
        }
    }

    #[async_trait]
    impl ObjectStore for Counting {
        async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>> {
            self.counts.gets.fetch_add(1, Ordering::SeqCst);
            self.counts.get_keys.lock().unwrap().push(key.to_string());
            self.inner.get(key).await
        }
        async fn exists(&self, key: &str) -> StoreResult<bool> {
            self.counts.exists.fetch_add(1, Ordering::SeqCst);
            self.inner.exists(key).await
        }
        async fn list(&self, prefix: &str) -> StoreResult<Vec<String>> {
            self.counts.lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix).await
        }
        async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
            self.counts.creates.fetch_add(1, Ordering::SeqCst);
            self.inner.put(key, bytes).await
        }
        async fn delete_all(&self, keys: &[String]) -> StoreResult<()> {
            self.counts.deletes.fetch_add(1, Ordering::SeqCst);
            self.inner.delete_all(keys).await
        }
        async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool> {
            self.counts.creates.fetch_add(1, Ordering::SeqCst);
            self.inner.create(key, bytes).await
        }
        async fn replace(
            &self,
            key: &str,
            expected: Option<Vec<u8>>,
            bytes: Vec<u8>,
        ) -> StoreResult<bool> {
            self.counts.replaces.fetch_add(1, Ordering::SeqCst);
            self.inner.replace(key, expected, bytes).await
        }
        async fn delete(&self, key: &str) -> StoreResult<()> {
            self.counts.deletes.fetch_add(1, Ordering::SeqCst);
            self.inner.delete(key).await
        }
        fn provider_object(&self, key: &str) -> StoreResult<Option<ProviderObject>> {
            self.inner.provider_object(key)
        }
        async fn copy_within(
            &self,
            source: &ProviderObject,
            key: &str,
        ) -> StoreResult<ProviderCopy> {
            self.inner.copy_within(source, key).await
        }
    }

    #[tokio::test]
    async fn create_writes_once_and_replace_needs_the_expected_bytes() {
        let store = memory();
        assert!(store.create("a/b.json", b"1").await.unwrap());
        assert!(!store.create("a/b.json", b"2").await.unwrap());
        assert_eq!(store.get("a/b.json").await.unwrap().unwrap(), b"1");

        assert!(!store
            .replace("a/b.json", Some(b"0".to_vec()), b"3".to_vec())
            .await
            .unwrap());
        assert!(store
            .replace("a/b.json", Some(b"1".to_vec()), b"3".to_vec())
            .await
            .unwrap());
        assert!(!store
            .replace("c.json", Some(b"1".to_vec()), b"x".to_vec())
            .await
            .unwrap());
        assert!(store.replace("c.json", None, b"x".to_vec()).await.unwrap());
        assert_eq!(store.get("c.json").await.unwrap().unwrap(), b"x");

        store.delete("a/b.json").await.unwrap();
        store.delete("a/b.json").await.unwrap();
        assert_eq!(store.get("a/b.json").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_file_store_lists_keys_under_a_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let store = StorageStore::new(fluree_db_core::FileStorage::new(dir.path()));
        store.put("x/y/1.json", b"1").await.unwrap();
        store.put("x/z.json", b"2").await.unwrap();
        store.put("w.json", b"3").await.unwrap();
        let mut keys = store.list("x/").await.unwrap();
        keys.sort();
        assert_eq!(keys, vec!["x/y/1.json", "x/z.json"]);
        assert!(store.exists("w.json").await.unwrap());
        assert_eq!(store.get("q.json").await.unwrap(), None);
    }
}
