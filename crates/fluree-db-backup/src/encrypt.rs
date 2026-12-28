//! A store whose objects are encrypted, as a server encrypts its own.
//!
//! The live store and the repository are encrypted apart, each under its
//! own keys: a copy decrypts an object, checks it against its id, and
//! encrypts it again. So rotating the server's key changes nothing in the
//! repository, and an old checkpoint needs no key the server has retired.

use async_trait::async_trait;
use fluree_db_crypto::{decrypt_object, encrypt_object, EncryptionError, MultiKeyProvider};
use std::sync::Arc;

use crate::store::{ObjectStore, StoreError, StoreResult};

pub(crate) struct EncryptedStore {
    inner: Arc<dyn ObjectStore>,
    keys: Arc<MultiKeyProvider>,
}

impl EncryptedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, keys: Arc<MultiKeyProvider>) -> Self {
        Self { inner, keys }
    }

    fn encrypt(&self, key: &str, bytes: &[u8]) -> StoreResult<Vec<u8>> {
        encrypt_object(&*self.keys, bytes).map_err(|e| StoreError::new(key, e))
    }

    fn decrypt(&self, key: &str, envelope: &[u8]) -> StoreResult<Vec<u8>> {
        decrypt_object(&*self.keys, envelope).map_err(|e| match e {
            EncryptionError::UnknownKeyId { .. } => StoreError::new(key, e),
            e => StoreError::damaged(key, e),
        })
    }
}

impl std::fmt::Debug for EncryptedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedStore")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for EncryptedStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Vec<u8>>> {
        let envelope = self.inner.get(key).await?;
        envelope.map(|e| self.decrypt(key, &e)).transpose()
    }

    async fn exists(&self, key: &str) -> StoreResult<bool> {
        self.inner.exists(key).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<String>> {
        self.inner.list(prefix).await
    }

    async fn list_sized(&self, prefix: &str) -> StoreResult<Vec<(String, u64)>> {
        self.inner.list_sized(prefix).await
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        self.inner.put(key, &self.encrypt(key, bytes)?).await
    }

    async fn create(&self, key: &str, bytes: &[u8]) -> StoreResult<bool> {
        self.inner.create(key, &self.encrypt(key, bytes)?).await
    }

    async fn replace(
        &self,
        key: &str,
        expected: Option<Vec<u8>>,
        bytes: Vec<u8>,
    ) -> StoreResult<bool> {
        // Encrypting the same bytes twice gives two envelopes, so what is
        // expected is compared here, and what was read in the store.
        let held = self.inner.get(key).await?;
        let current = held.as_deref().map(|e| self.decrypt(key, e)).transpose()?;
        if current != expected {
            return Ok(false);
        }
        let envelope = self.encrypt(key, &bytes)?;
        self.inner.replace(key, held, envelope).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.inner.delete(key).await
    }

    async fn delete_all(&self, keys: &[String]) -> StoreResult<()> {
        self.inner.delete_all(keys).await
    }

    async fn sync(&self) -> StoreResult<()> {
        self.inner.sync().await
    }

    fn encrypted(&self) -> bool {
        true
    }

    fn holds_erasures(&self) -> bool {
        self.inner.holds_erasures()
    }
}
