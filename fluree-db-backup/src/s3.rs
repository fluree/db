//! S3 as a [`Provider`]: one bucket's objects copied from another by S3.

use async_trait::async_trait;
use fluree_db_storage_aws::{S3Copy, S3Storage};

use crate::store::{Provider, ProviderCopy, ProviderObject, StoreError, StoreResult};

#[derive(Debug)]
pub(crate) struct S3Provider {
    pub storage: S3Storage,
    /// The endpoint its config names.
    pub endpoint: Option<String>,
}

#[async_trait]
impl Provider for S3Provider {
    fn object(&self, address: &str) -> StoreResult<ProviderObject> {
        let key = self.storage.to_key(address);
        Ok(ProviderObject {
            endpoint: self.endpoint.clone(),
            bucket: self.storage.bucket().to_string(),
            key: key.map_err(|e| StoreError::new(address, e))?,
        })
    }

    async fn copy(&self, source: &ProviderObject, address: &str) -> StoreResult<ProviderCopy> {
        if source.endpoint != self.endpoint {
            return Ok(ProviderCopy::Unsupported);
        }
        let copied = self
            .storage
            .copy_from(&source.bucket, &source.key, address)
            .await
            .map_err(|e| StoreError::new(address, e))?;
        Ok(match copied {
            S3Copy::Copied { sha256 } => ProviderCopy::Copied { sha256 },
            S3Copy::Exists => ProviderCopy::Exists,
            S3Copy::SourceMissing => ProviderCopy::SourceMissing,
        })
    }
}
