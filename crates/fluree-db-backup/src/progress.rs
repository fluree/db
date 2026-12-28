//! What a job has copied and verified.
//!
//! It is kept in the job's records in the repository, a segment at a time,
//! so neither a run that takes the job over nor one that took a new
//! checkpoint reads or looks for those objects again. While the job is
//! registered nothing is collected, so what it copied stays. A record is
//! written once the objects it names are on the device: a machine that
//! loses power must not come back to records of objects it lost.

use fluree_db_core::ContentId;
use futures::stream::{self, StreamExt, TryStreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::repo::{progress_key, CopiedCommit, LeaseKeeper, Progress, Repository};
use crate::store::ObjectStore;
use crate::{Error, Result};

/// Objects copied between two segments.
pub(crate) const SEGMENT: usize = 10_000;

/// How long what was copied may go unrecorded while objects are copied.
const SEGMENT_AGE: Duration = Duration::from_secs(30);

/// Segments read at once.
const READS: usize = 8;

pub(crate) struct Recorder<'a> {
    lease: &'a LeaseKeeper,
    /// Where the objects are copied to.
    dst: Arc<dyn ObjectStore>,
    /// Where the records of what was copied there are.
    prefix: String,
    segment: usize,
    /// Objects the job's records held when this run began.
    pub loaded: u64,
    copied: Mutex<Copied>,
    /// The next segment's number. Held while a segment is written.
    next: tokio::sync::Mutex<u32>,
}

#[derive(Default)]
struct Copied {
    /// Commits, their transactions with them, and each one's parents.
    commits: HashMap<Arc<str>, Vec<ContentId>>,
    objects: HashSet<Arc<str>>,
    unrecorded: Progress,
    oldest: Option<Instant>,
}

impl<'a> Recorder<'a> {
    /// A recorder that starts from the job's records under `prefix`, which
    /// must be of what was copied into `dst` and no other store.
    pub async fn load(
        repo: &Repository,
        lease: &'a LeaseKeeper,
        dst: Arc<dyn ObjectStore>,
        prefix: String,
        segment: usize,
    ) -> Result<Self> {
        let mut keys = repo.store().list(&prefix).await?;
        keys.sort();
        let next = match keys.last() {
            None => 0,
            Some(last) => {
                let number = last
                    .strip_prefix(&prefix)
                    .and_then(|name| name.strip_suffix(".json"))
                    .and_then(|name| name.parse::<u32>().ok())
                    .ok_or_else(|| corrupt(last, "is not a progress segment"))?;
                number + 1
            }
        };
        let segments: Vec<(String, Option<Progress>)> = stream::iter(keys)
            .map(|key| async move {
                let segment = repo.get_json(&key).await?;
                Ok::<_, Error>((key, segment))
            })
            .buffer_unordered(READS)
            .try_collect()
            .await?;
        let mut copied = Copied::default();
        for (key, segment) in segments {
            let segment = segment.ok_or_else(|| corrupt(&key, "is missing"))?;
            for commit in segment.commits {
                let parents = commit
                    .parents
                    .iter()
                    .map(|id| id.parse())
                    .collect::<std::result::Result<Vec<ContentId>, _>>()
                    .map_err(|_| corrupt(&key, "names a parent that is not an id"))?;
                copied.commits.insert(commit.key.into(), parents);
            }
            copied
                .objects
                .extend(segment.objects.into_iter().map(Arc::from));
        }
        Ok(Self {
            lease,
            dst,
            prefix,
            segment: segment.max(1),
            loaded: (copied.commits.len() + copied.objects.len()) as u64,
            copied: Mutex::new(copied),
            next: tokio::sync::Mutex::new(next),
        })
    }

    /// The parents of the commit at `key`, once it was copied.
    pub fn commit(&self, key: &str) -> Option<(Arc<str>, Vec<ContentId>)> {
        let copied = self.copied.lock().unwrap();
        copied
            .commits
            .get_key_value(key)
            .map(|(key, parents)| (Arc::clone(key), parents.clone()))
    }

    pub fn has_object(&self, key: &str) -> bool {
        self.copied.lock().unwrap().objects.contains(key)
    }

    /// Take the objects at `keys` not to have been copied. The records still
    /// name them, so a later run of the job has to forget them again.
    pub fn forget<'k>(&self, keys: impl IntoIterator<Item = &'k String>) {
        let mut copied = self.copied.lock().unwrap();
        for key in keys {
            copied.objects.remove(key.as_str());
        }
    }

    /// Record a commit written after its transaction.
    pub async fn copied_commit(&self, key: Arc<str>, parents: Vec<ContentId>) -> Result<()> {
        let due = {
            let mut copied = self.copied.lock().unwrap();
            copied.unrecorded.commits.push(CopiedCommit {
                key: key.to_string(),
                parents: parents.iter().map(ToString::to_string).collect(),
            });
            copied.commits.insert(key, parents);
            self.due(&mut copied)
        };
        if due {
            self.flush().await?;
        }
        Ok(())
    }

    /// Record an object written, or found where it was written before.
    pub async fn copied_object(&self, key: &str) -> Result<()> {
        let due = {
            let mut copied = self.copied.lock().unwrap();
            if !copied.objects.insert(key.into()) {
                return Ok(());
            }
            copied.unrecorded.objects.push(key.to_string());
            self.due(&mut copied)
        };
        if due {
            self.flush().await?;
        }
        Ok(())
    }

    fn due(&self, copied: &mut Copied) -> bool {
        let oldest = *copied.oldest.get_or_insert_with(Instant::now);
        copied.unrecorded.len() >= self.segment || oldest.elapsed() >= SEGMENT_AGE
    }

    /// Write what is not recorded yet.
    pub async fn flush(&self) -> Result<()> {
        let mut next = self.next.lock().await;
        let segment = {
            let mut copied = self.copied.lock().unwrap();
            copied.oldest = None;
            std::mem::take(&mut copied.unrecorded)
        };
        if segment.len() == 0 {
            return Ok(());
        }
        let bytes = serde_json::to_vec(&segment).expect("progress serializes");
        let key = progress_key(&self.prefix, *next);
        let written = async {
            self.dst.sync().await?;
            self.lease.put(&key, &bytes).await
        };
        if let Err(e) = written.await {
            self.copied.lock().unwrap().unrecorded.append(segment);
            return Err(e);
        }
        *next += 1;
        Ok(())
    }
}

fn corrupt(key: &str, message: &str) -> Error {
    Error::Corrupt {
        key: key.to_string(),
        message: message.to_string(),
    }
}
