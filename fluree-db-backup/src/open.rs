//! Opening the stores a backup reads and writes, from the settings an
//! operator gives: a folder, an `s3://bucket/prefix` location, or the
//! server's connection config.

use fluree_db_connection::config::{ConnectionConfig, StorageConfig, StorageType};
use fluree_db_core::FileStorage;
use fluree_db_crypto::{EncryptionKey, MultiKeyProvider};
use std::sync::Arc;

use crate::encrypt::EncryptedStore;
use crate::store::{ObjectStore, StorageStore, TieredStore};
use crate::{Error, Result};

/// How an opened store is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    /// The live store of a running deployment, which the backup only reads.
    /// A file store's write-ahead log stays with the server that writes it.
    ReadLive,
    /// A store the caller writes: a repository, or a restore's target.
    Write,
}

/// The store under a folder.
pub fn file_store(path: &str, access: Access) -> Arc<dyn ObjectStore> {
    let storage = FileStorage::new(path);
    match access {
        Access::ReadLive => Arc::new(StorageStore::new(storage.without_wal_replay())),
        Access::Write => Arc::new(StorageStore::new(storage)),
    }
}

/// The store a repository location names: `s3://bucket[/prefix]`, or a
/// folder. `endpoint` points S3 at a compatible service, and `key`, 32 bytes
/// in base64, encrypts everything in the store.
pub async fn location_store(
    location: &str,
    endpoint: Option<&str>,
    key: Option<&str>,
) -> Result<Arc<dyn ObjectStore>> {
    let keys = key
        .map(|key| {
            let key = EncryptionKey::from_base64(key, 0)?;
            MultiKeyProvider::new(vec![key], 0)
        })
        .transpose()
        .map_err(|e| Error::Unsupported(e.to_string()))?;
    let store = bare_location(location, endpoint).await?;
    Ok(under_keys(store, keys.map(Arc::new)))
}

fn under_keys(
    store: Arc<dyn ObjectStore>,
    keys: Option<Arc<MultiKeyProvider>>,
) -> Arc<dyn ObjectStore> {
    match keys {
        Some(keys) => Arc::new(EncryptedStore::new(store, keys)),
        None => store,
    }
}

async fn bare_location(location: &str, endpoint: Option<&str>) -> Result<Arc<dyn ObjectStore>> {
    match location.strip_prefix("s3://") {
        Some(rest) => {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                return Err(Error::Unsupported(format!("{location} names no bucket")));
            }
            s3_store(
                bucket,
                Some(prefix.trim_end_matches('/')).filter(|p| !p.is_empty()),
                endpoint,
            )
            .await
        }
        None => Ok(file_store(location, Access::Write)),
    }
}

#[cfg(feature = "aws")]
async fn s3_store(
    bucket: &str,
    prefix: Option<&str>,
    endpoint: Option<&str>,
) -> Result<Arc<dyn ObjectStore>> {
    s3_from(fluree_db_storage_aws::S3Config {
        bucket: bucket.to_string(),
        prefix: prefix.map(str::to_string),
        endpoint: endpoint.map(str::to_string),
        force_path_style: endpoint.map(|_| true),
        ..Default::default()
    })
    .await
}

#[cfg(feature = "aws")]
async fn s3_from(config: fluree_db_storage_aws::S3Config) -> Result<Arc<dyn ObjectStore>> {
    let sdk = fluree_db_connection::aws::get_or_init_sdk_config()
        .await
        .map_err(|e| Error::Unsupported(format!("AWS configuration: {e}")))?;
    s3_with(sdk, config).await
}

#[cfg(feature = "aws")]
pub(crate) async fn s3_with(
    sdk: &aws_config::SdkConfig,
    config: fluree_db_storage_aws::S3Config,
) -> Result<Arc<dyn ObjectStore>> {
    let endpoint = config.endpoint.clone();
    let storage = fluree_db_storage_aws::S3Storage::new(sdk, config)
        .await
        .map_err(|e| Error::Unsupported(format!("S3: {e}")))?;
    let provider = crate::s3::S3Provider {
        storage: storage.clone(),
        endpoint,
    };
    Ok(Arc::new(StorageStore::with_provider(
        storage,
        Arc::new(provider),
    )))
}

#[cfg(not(feature = "aws"))]
async fn s3_store(_: &str, _: Option<&str>, _: Option<&str>) -> Result<Arc<dyn ObjectStore>> {
    Err(Error::Unsupported(
        "this build has no S3 support".to_string(),
    ))
}

/// The store a server's connection config (JSON-LD) describes, with its
/// commit storage routed apart when it has one. The keys of its index
/// storage encrypt both, as they do in the server.
pub async fn config_store(
    config: &serde_json::Value,
    access: Access,
) -> Result<Arc<dyn ObjectStore>> {
    let config = ConnectionConfig::from_json_ld(config)
        .map_err(|e| Error::Unsupported(format!("connection config: {e}")))?;
    let keys = fluree_db_api::encryption_keys(&config.index_storage)
        .map_err(|e| Error::Unsupported(e.to_string()))?;
    let index = storage_store(&config.index_storage, access).await?;
    let store = match &config.commit_storage {
        Some(commit) => Arc::new(TieredStore::new(
            storage_store(commit, access).await?,
            index,
        )),
        None => index,
    };
    Ok(under_keys(store, keys))
}

async fn storage_store(config: &StorageConfig, access: Access) -> Result<Arc<dyn ObjectStore>> {
    match &config.storage_type {
        StorageType::File => {
            let path = config.path.as_deref().ok_or_else(|| {
                Error::Unsupported("file storage in the connection config has no path".to_string())
            })?;
            Ok(file_store(path, access))
        }
        #[cfg(feature = "aws")]
        StorageType::S3(s3) => s3_from(fluree_db_connection::aws::s3_config_from(s3)).await,
        #[cfg(not(feature = "aws"))]
        StorageType::S3(_) => s3_store("", None, None).await,
        StorageType::Memory => Err(Error::Unsupported(
            "a memory store holds nothing to back up".to_string(),
        )),
        StorageType::Unsupported { type_iri, .. } => {
            Err(Error::Unsupported(format!("storage type {type_iri}")))
        }
    }
}
