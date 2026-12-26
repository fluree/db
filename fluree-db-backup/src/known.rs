//! What the repository knows of the deployment's erasures and removals, and
//! the list that vouches for it.
//!
//! They are the union of immutable objects under `@retention/`, which any
//! run may add to. Were one to go, a restore that read what is left would
//! bring back what it erased, and report nothing. So the state names a list
//! of the objects by its digest (`erasures/<digest>.json`), and a restore
//! needs each of them. Objects not listed yet, from a run that stopped
//! before it recorded them, count too.
//!
//! Runs that end side by side each record all that is there by then, never
//! only what they found themselves.

use fluree_db_api::retention::erasure::records::{self, ErasureRecords};
use std::collections::BTreeSet;

use crate::copy::{sha256_hex, CopyError, CopyResult};
use crate::erasures::{objects, read_hashed, JOURNALS};
use crate::repo::{ErasureState, Job, Repository, ERASURES};
use crate::store::Area;
use crate::Error;

/// Listings retried when an object listed is compacted away before it is
/// read.
pub(crate) const LISTINGS: usize = 4;

#[derive(Debug, Default)]
pub(crate) struct Known {
    pub records: ErasureRecords,
    /// The keys of the map objects they were read from, and of the removal
    /// journals.
    pub objects: BTreeSet<String>,
}

/// The erasures a store holds.
#[derive(Default)]
pub(crate) struct Maps {
    /// The union of its map objects.
    pub records: ErasureRecords,
    pub keys: BTreeSet<String>,
    /// Map objects that are not what their names say, which are left out.
    pub damaged: Vec<String>,
}

pub(crate) async fn read_maps(area: &Area) -> CopyResult<Maps> {
    let prefix = records::map_prefix();
    'listing: for _ in 0..LISTINGS {
        let mut maps = Maps::default();
        for key in area.list(&prefix).await? {
            match read_hashed(area, &key, hash_in(&key)).await {
                Ok(Some(bytes)) => {
                    let read = maps.records.read(&bytes);
                    read.map_err(|e| corrupt(&key, e))?;
                    maps.keys.insert(key);
                }
                Ok(None) => continue 'listing,
                Err(CopyError::Missing(why)) => maps.damaged.push(why),
                Err(e) => return Err(e),
            }
        }
        return Ok(maps);
    }
    Err(kept_changing(&prefix))
}

pub(crate) fn kept_changing(prefix: &str) -> CopyError {
    CopyError::Missing(format!("{prefix} kept changing while it was read"))
}

/// The hash a map object or a journal is named by.
pub(crate) fn hash_in(key: &str) -> &str {
    let name = key.rsplit('/').next().unwrap_or_default();
    name.strip_suffix(".json").unwrap_or_default()
}

fn corrupt(key: &str, e: impl ToString) -> CopyError {
    CopyError::Fatal(Error::Corrupt {
        key: key.to_string(),
        message: e.to_string(),
    })
}

/// The lineage a journal's key is of.
fn lineage(key: &str) -> Option<&str> {
    Some(key.strip_prefix(JOURNALS)?.split_once('/')?.0)
}

fn list_key(digest: &str) -> String {
    format!("{ERASURES}{digest}.json")
}

/// The list named `digest`, `None` when it is gone or damaged.
async fn read_list(repo: &Repository, digest: &str) -> CopyResult<Option<BTreeSet<String>>> {
    let bytes = match repo.store().get(&list_key(digest)).await {
        Ok(bytes) => bytes,
        Err(e) if e.damaged => None,
        Err(e) => return Err(e.into()),
    };
    let bytes = bytes.filter(|bytes| sha256_hex(bytes) == digest);
    Ok(bytes.and_then(|bytes| serde_json::from_slice(&bytes).ok()))
}

impl Known {
    /// Everything the repository holds.
    pub async fn read(repo: &Repository) -> CopyResult<Self> {
        let area = objects(repo);
        let maps = read_maps(&area).await?;
        for why in &maps.damaged {
            tracing::warn!(%why, "erasure records left out");
        }
        let mut objects = maps.keys;
        let mut journals = area.list(JOURNALS).await?;
        journals.retain(|key| key.ends_with(".json"));
        objects.extend(journals);
        Ok(Self {
            records: maps.records,
            objects,
        })
    }

    /// Everything the repository holds, once each object `recorded`, its
    /// state from before the call, vouches for is there and whole.
    pub async fn vouched(repo: &Repository, recorded: Option<&ErasureState>) -> CopyResult<Self> {
        let known = Self::read(repo).await?;
        let Some(digest) = recorded.and_then(|r| r.records.as_deref()) else {
            return Ok(known);
        };
        let lost = |key: &str| {
            CopyError::Missing(format!(
                "{key} is gone or damaged. It records permanent erasures or removals, and \
                 without it what they took out would come back. To mend it, delete it if it is \
                 there, and run `fluree backup sync-erasures` over the cluster's store"
            ))
        };
        let Some(listed) = read_list(repo, digest).await? else {
            return Err(lost(&list_key(digest)));
        };
        let area = objects(repo);
        for key in &listed {
            let mut whole = known.objects.contains(key);
            if whole && lineage(key).is_some() {
                whole = match read_hashed(&area, key, hash_in(key)).await {
                    Ok(bytes) => bytes.is_some(),
                    Err(CopyError::Missing(_)) => false,
                    Err(e) => return Err(e),
                };
            }
            if !whole {
                return Err(lost(&area.key(key)));
            }
        }
        Ok(known)
    }

    /// Fail if the repository once held what neither it nor the live store,
    /// whose journals are `live`, has a record of any more.
    pub async fn check_none_lost(
        &self,
        repo: &Repository,
        recorded: &ErasureState,
        live: &[String],
    ) -> CopyResult<()> {
        let lost = |what: &str| {
            corrupt(
                what,
                "the repository has lost its record of permanent erasures or removals, and the \
                 cluster's store does not hold it either. A restore could bring back what they \
                 took out: start a new repository",
            )
        };
        if self.records.len() < recorded.commits {
            return Err(lost(&records::map_prefix()));
        }
        let Some(digest) = &recorded.records else {
            return Ok(());
        };
        let listed = read_list(repo, digest).await?.unwrap_or_default();
        let live: BTreeSet<&str> = live.iter().filter_map(|key| lineage(key)).collect();
        let gone = |key: &&String| {
            !self.objects.contains(*key) && lineage(key).is_some_and(|l| !live.contains(l))
        };
        match listed.iter().find(gone) {
            Some(key) => Err(lost(key)),
            None => Ok(()),
        }
    }

    /// Store the list of the objects, and return its digest. `None` when
    /// there are none.
    async fn write_list(&self, repo: &Repository) -> CopyResult<Option<String>> {
        if self.objects.is_empty() {
            return Ok(None);
        }
        let bytes = serde_json::to_vec(&self.objects).expect("keys serialize");
        let digest = sha256_hex(&bytes);
        repo.store().put(&list_key(&digest), &bytes).await?;
        Ok(Some(digest))
    }

    /// Record in the repository's state that this is what it holds, all
    /// the deployment had recorded by `synced_at_ms` included. `list` is the
    /// one the state named before this was read: when another run has
    /// recorded since, what is there now is read and recorded in its place.
    /// Returns what was recorded.
    pub async fn record(
        mut self,
        repo: &Repository,
        job: &Job,
        synced_at_ms: i64,
        list: Option<&str>,
    ) -> CopyResult<Self> {
        let mut before = list.map(str::to_string);
        loop {
            let digest = self.write_list(repo).await?;
            repo.store().sync().await?;
            let (recorded, now) = repo
                .update(|state| {
                    state.check_held(job)?;
                    let now = state.erasure_list().map(str::to_string);
                    let same = now == before;
                    if same {
                        state.synced(synced_at_ms, &self, digest.clone());
                    }
                    Ok((same, now))
                })
                .await?;
            if recorded {
                return Ok(self);
            }
            before = now;
            self = Self::read(repo).await?;
        }
    }
}
