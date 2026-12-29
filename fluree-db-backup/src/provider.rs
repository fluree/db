//! Copying index parts within a storage provider.
//!
//! When both stores are with the same provider, such as two S3 buckets, the
//! provider copies an object itself and its bytes do not pass through here.
//! The digest it returns stands in for reading them: an object is taken as
//! copied only when that is the SHA-256 its id names. Anything else is read
//! and written instead, which checks the bytes.
//!
//! Commits are not copied this way: the walk has to read them, and their
//! ids are not digests of the whole object.

use fluree_db_core::content_id::HashAlgorithm;
use fluree_db_core::{ContentId, StorageNamespace};
use std::sync::atomic::{AtomicU8, Ordering};

use crate::copy::{candidate_keys, Copier, CopyResult};
use crate::store::ProviderCopy;

/// Whether the provider copies between the two stores: not known until it
/// first did or did not.
#[derive(Debug, Default)]
pub(crate) struct Within(AtomicU8);

const UNKNOWN: u8 = 0;
const WORKS: u8 = 1;
const GIVEN_UP: u8 = 2;

impl Within {
    fn given_up(&self) -> bool {
        self.0.load(Ordering::Relaxed) == GIVEN_UP
    }

    fn works(&self) {
        let _ = self
            .0
            .compare_exchange(UNKNOWN, WORKS, Ordering::Relaxed, Ordering::Relaxed);
    }

    /// The provider refused a copy. Once it made one, a refusal says
    /// something about that object alone.
    fn refused(&self, why: &str) {
        let first =
            self.0
                .compare_exchange(UNKNOWN, GIVEN_UP, Ordering::Relaxed, Ordering::Relaxed);
        if first.is_ok() {
            tracing::warn!(%why, "the storage provider does not copy between the stores; reading and writing instead");
        } else {
            tracing::debug!(%why, "the storage provider refused a copy; reading and writing instead");
        }
    }

    fn give_up(&self, why: &str) {
        if self.0.swap(GIVEN_UP, Ordering::Relaxed) != GIVEN_UP {
            tracing::warn!(%why, "reading and writing objects instead of copying within the storage provider");
        }
    }
}

/// The SHA-256 of the object `id` names, when that is what the id holds.
fn sha256_of(id: &ContentId) -> Option<[u8; 32]> {
    if id.hash_algorithm()? != HashAlgorithm::Sha2_256 {
        return None;
    }
    hex::decode(id.address_digest()).ok()?.try_into().ok()
}

impl Copier<'_> {
    /// Have the provider copy `id`, and return its key. `None` when it is to
    /// be read and written instead.
    pub async fn copy_within(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<String>> {
        if self.within.given_up() {
            return Ok(None);
        }
        let Some(expected) = sha256_of(id) else {
            return Ok(None);
        };
        for key in chain.iter().flat_map(|ns| candidate_keys(id, ns)) {
            let Some(source) = self.src.provider_object(&key)? else {
                self.within.0.store(GIVEN_UP, Ordering::Relaxed);
                return Ok(None);
            };
            match self.dst.copy_within(&source, &key).await {
                Ok(ProviderCopy::Copied { sha256 }) if sha256 == Some(expected) => {
                    self.within.works();
                    self.stats.objects_written.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .copied_by_provider
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(key));
                }
                Ok(ProviderCopy::Copied { sha256 }) => {
                    if sha256.is_none() {
                        self.within.give_up("it returns no SHA-256");
                    }
                    // What it wrote is not known to be the object: write
                    // over it, or take it away.
                    let copied = self.copy_absent(id, chain).await;
                    if copied.is_err() {
                        self.dst.store.delete(&self.dst.key(&key)).await?;
                    }
                    return copied.map(Some);
                }
                Ok(ProviderCopy::SourceMissing) => {}
                // It may not have been verified, so write over it.
                Ok(ProviderCopy::Exists) => return Ok(None),
                Ok(ProviderCopy::Unsupported) => {
                    self.within.0.store(GIVEN_UP, Ordering::Relaxed);
                    return Ok(None);
                }
                Err(e) => {
                    self.within.refused(&e.to_string());
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }
}
