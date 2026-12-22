//! A registration read and rewritten outside an instance, for a tool that
//! edits a nameservice nothing runs over yet: a restore from a backup.

use fluree_db_core::{sha256_hex, MemoryStorage, StorageRead, StorageWrite};

use super::journal::{Journal, Removal};
use super::registry::{self, chunk_key, ChunkCache, Objects, Registration};
use crate::{ApiError, Result};

fn address(hash: &str) -> String {
    format!("fluree:memory://{}", chunk_key(hash))
}

/// The registration `stored` holds, its lists read from `chunks`, which are
/// those [`registry::named_chunks`] gives.
pub async fn read(stored: &serde_json::Value, chunks: Vec<Vec<u8>>) -> Result<Registration> {
    let storage = MemoryStorage::new();
    for bytes in chunks {
        storage
            .write_bytes(&address(&sha256_hex(&bytes)), &bytes)
            .await?;
    }
    let cache = ChunkCache::default();
    registry::resolve(stored, Some(Objects::new(&storage, &cache))).await
}

/// `registration` as a record stores it, and the chunks it names.
pub async fn write(mut registration: Registration) -> Result<(serde_json::Value, Vec<Vec<u8>>)> {
    let storage = MemoryStorage::new();
    let cache = ChunkCache::default();
    let objects = Objects::new(&storage, &cache);
    let stored = registry::store(&mut registration, None, Some(objects)).await?;
    let mut chunks = Vec::new();
    for hash in registry::named_chunks(&stored) {
        chunks.push(storage.read_bytes(&address(&hash)).await?);
    }
    Ok((stored, chunks))
}

/// The erasure jobs of the registration `stored` holds, without the lists
/// kept in chunks.
#[cfg(feature = "native")]
pub fn jobs(stored: &serde_json::Value) -> Result<Vec<super::erasure::ErasureJob>> {
    Ok(registry::shell(stored)?.erasures)
}

/// A lineage's journal: the union of its checkpoint's `objects`.
pub fn journal<'a>(objects: impl IntoIterator<Item = &'a [u8]>) -> Result<Journal> {
    let mut union = Journal::default();
    for bytes in objects {
        let part: Journal = serde_json::from_slice(bytes)
            .map_err(|e| ApiError::internal(format!("journal checkpoint: {e}")))?;
        union.merge(&part)?;
    }
    Ok(union)
}

/// A branch put back to an earlier moment.
pub struct Rewound<'a> {
    pub head_t: i64,
    /// Whether its history holds a commit, by its id.
    pub holds: &'a (dyn Fn(&str) -> bool + Sync),
    /// Whether an operation of a commit is permanently erased.
    pub erased: &'a (dyn Fn(&str, u32) -> bool + Sync),
}

impl Registration {
    /// An empty registration of a branch that had none.
    pub fn of_lineage(lineage: String) -> Self {
        Registration {
            active_since_t: 1,
            lineage: Some(lineage),
            ..Default::default()
        }
    }

    /// Add what `later`, the lineage's journal, suppresses that this
    /// registration, as old as the branch, does not: its history then
    /// refuses what a removal after that moment took out. Returns whether
    /// anything was added, and how many occurrences are not covered: they
    /// were removed since, but not erased, and the branch holds them as
    /// current state, which only another removal takes out.
    pub fn take_later(&mut self, later: &Journal, branch: &Rewound<'_>) -> Result<(bool, usize)> {
        let mut missing = later.missing_from(&self.journal);
        let mut current = 0;
        let known: std::collections::HashSet<(&str, u32)> = self
            .journal
            .removals
            .iter()
            .map(|r| (r.commit.as_str(), r.slot))
            .collect();
        missing.removals.retain_mut(|removal: &mut Removal| {
            let ended = removal.until_t.is_some_and(|until| until <= branch.head_t);
            if ended
                || known.contains(&(removal.commit.as_str(), removal.slot))
                || !(branch.holds)(&removal.commit)
            {
                return true;
            }
            if (branch.erased)(&removal.commit, removal.slot) {
                // It ends with the head: what follows is a new history.
                removal.until_t = Some(branch.head_t + 1);
                return true;
            }
            current += 1;
            false
        });
        Ok((self.journal.merge(&missing)?, current))
    }

    /// Drop the persisted expiry schedule, which the worker then builds
    /// again from the commits. Returns whether there was one.
    pub fn restart_schedule(&mut self) -> bool {
        if self.schedule.take().is_none() {
            return false;
        }
        self.watermark_t = self.active_since_t - 1;
        self.next_due_ms = None;
        self.pending = 0;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn removal(commit: &str, from_t: i64, until_t: Option<i64>) -> Removal {
        Removal {
            request_id: "r".into(),
            commit: commit.into(),
            slot: 0,
            predicate: "http://example.org/email".into(),
            from_t,
            until_t,
            scope_t: 20,
            subject: None,
            requester: None,
        }
    }

    /// A branch put back to t 10 refuses the history a later removal
    /// refuses, but for what it holds as current and nothing erased.
    #[test]
    fn a_rewound_branch_takes_the_removals_that_apply_to_its_past() {
        let later = Journal {
            generation: 4,
            removals: vec![
                removal("ended", 2, Some(5)),
                removal("erased", 3, Some(15)),
                removal("current", 4, Some(15)),
                removal("never-held", 12, Some(15)),
            ],
            ..Default::default()
        };
        let mut registration = Registration::of_lineage("genesis".into());
        let branch = Rewound {
            head_t: 10,
            holds: &|commit| commit != "never-held",
            erased: &|commit, _| commit == "erased",
        };
        assert_eq!(registration.take_later(&later, &branch).unwrap(), (true, 1));
        let spans: Vec<_> = registration
            .journal
            .removals
            .iter()
            .map(|r| (r.commit.as_str(), r.until_t))
            .collect();
        assert_eq!(
            spans,
            [
                ("ended", Some(5)),
                ("erased", Some(11)),
                ("never-held", Some(15))
            ]
        );
        assert_eq!(
            registration.take_later(&later, &branch).unwrap(),
            (false, 1),
            "what it took before is not added again"
        );
    }

    #[tokio::test]
    async fn a_registration_survives_being_read_and_written() {
        let mut registration = Registration::of_lineage("genesis".into());
        registration.schedule = Some("a-schedule".into());
        registration.journal.removals = (0..registry::CHUNK as i64 + 1)
            .map(|n| removal(&format!("commit-{n}"), n, Some(n + 1)))
            .collect();
        let (stored, chunks) = write(registration.clone()).await.unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(read(&stored, chunks).await.unwrap(), registration);

        assert!(registration.restart_schedule());
        assert_eq!((registration.schedule, registration.watermark_t), (None, 0));
    }
}
