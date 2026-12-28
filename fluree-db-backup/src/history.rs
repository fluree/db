//! Copying commit history.
//!
//! A commit names its parents, so a chain can only be followed one commit
//! at a time, a request each. Three things keep that from setting the pace:
//! a commit and its transaction are written while the walk reads on,
//! branches are walked side by side, and a branch with much to copy has its
//! commit folder listed and read at once, for the walk to go through in
//! memory.
//!
//! A listing names commits the checkpoint does not reach: later ones, and
//! those a rebase left behind. The repository may hold them, so a backup
//! writes each commit as it is read and a run that stops keeps what it did.
//! A restore writes only what the walk reaches, or the new deployment
//! would hold commits made after the moment it is restored to.

use fluree_db_api::retention::erasure::ErasedCommit;
use fluree_db_core::commit::codec::read_commit_envelope;
use fluree_db_core::{ContentId, ContentKind, StorageNamespace};
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::copy::{candidate_keys, gather, Copier, CopyError, CopyResult};
use crate::erasures::read_replacement;
use crate::missing::Unlisted;
use crate::plan::BranchPlan;

/// Commits read at once, one chain needing one at a time.
const READS: usize = 32;

/// Commits held to be written, past which no more are read.
const HELD: usize = 32;

/// Bytes of commits held to be written, past which no more are read.
const HELD_BYTES: u64 = 256 * 1024 * 1024;

/// Bytes of listed commits a restore keeps for the walk, which reads the
/// others again.
const KEPT: u64 = 64 * 1024 * 1024;

/// Folders listed at once.
const FOLDERS: usize = 8;

/// Commits a branch must have gained before its folder is listed. Below
/// this the walk is about as quick.
const LISTED_FROM: i64 = 32;

/// Listed commits read for each one gained. A folder that holds more is
/// mostly history the checkpoint does not reach, as when a restore goes far
/// back, and the walk is left to find what it does.
const READ_PER_GAINED: usize = 4;

/// Listed commits of a folder that cannot be read before the rest are left
/// to the walk, which stops at the first it needs.
const UNREADABLE: usize = 16;

/// A branch whose history is to be copied.
pub(crate) struct Head<'a> {
    pub branch: &'a BranchPlan,
    /// About how many of its commits the destination lacks.
    pub gained: i64,
}

impl Head<'_> {
    /// Whether listing the branch's folder beats walking the chain. A
    /// listing names the whole history, a thousand commits a request.
    fn worth_listing(&self) -> bool {
        self.gained >= LISTED_FROM && self.gained >= self.branch.t / 100
    }
}

/// A commit read and verified, and not yet written.
struct Read {
    id: ContentId,
    key: Arc<str>,
    parents: Vec<ContentId>,
    txn: Option<Txn>,
    size: u64,
    bytes: Bytes,
}

enum Bytes {
    Read(Vec<u8>),
    /// To be read again.
    LetGo,
    /// The commit is erased: neither it nor its transaction is copied.
    Erased,
}

/// A commit's transaction.
enum Txn {
    ToRead(ContentId),
    /// Its key and bytes.
    Read(String, Vec<u8>),
    /// The source does not hold it, or holds it damaged.
    Gone(ContentId),
}

type Ahead = HashMap<Arc<str>, Read>;

fn keys_in(id: &ContentId, chain: &[StorageNamespace]) -> Vec<String> {
    chain.iter().flat_map(|ns| candidate_keys(id, ns)).collect()
}

fn commit_dir(ns: &StorageNamespace) -> String {
    format!("{}/commit/", ns.branch_prefix())
}

/// The commits a copy came by.
pub(crate) struct History {
    /// The key of each branch's head, by branch, for those not sealed yet.
    pub heads: HashMap<String, Arc<str>>,
    /// The key of every commit walked.
    pub walked: HashSet<Arc<str>>,
    /// Those of them that have no parents.
    pub roots: Vec<Arc<str>>,
    /// The sealed commits it stopped at.
    pub sealed: HashSet<ContentId>,
    /// Commits not written, because their transactions are missing and not
    /// listed. What they reach is written.
    pub unlisted: Vec<Unlisted>,
}

impl History {
    /// Whether `id` was walked to in one of `chain`'s folders.
    pub fn holds(&self, id: &ContentId, chain: &[StorageNamespace]) -> bool {
        let mut keys = keys_in(id, chain).into_iter();
        keys.any(|key| self.walked.contains(key.as_str()))
    }
}

/// The commit a listed key holds, from its name.
pub(crate) fn commit_at(key: &str) -> Option<ContentId> {
    let name = key.rsplit_once('/')?.1.strip_suffix(".fcv2")?;
    ContentId::from_address_digest(ContentKind::Commit.to_codec(), name)
}

impl Copier<'_> {
    /// Copy every commit reachable from `heads` and its transaction,
    /// stopping at sealed commits.
    ///
    /// A commit is done at the key it was found at, not by its id: a merge
    /// copies the source's commits into the target's folder, and the
    /// target, which does not look in the source's folder, needs its own
    /// copy even when the source's walk reached the commit first.
    pub async fn copy_history(&self, heads: &[Head<'_>]) -> CopyResult<History> {
        let mut ahead = self.read_ahead(heads).await?;
        let mut visited: HashSet<Arc<str>> = HashSet::new();
        let mut roots = Vec::new();
        let mut pending: Vec<(ContentId, usize)> = heads
            .iter()
            .enumerate()
            .filter_map(|(i, head)| Some((head.branch.commit.clone()?, i)))
            .collect();
        let chain = |i: usize| -> &[StorageNamespace] { &heads[i].branch.chain };
        let read = |id: ContentId, i: usize| async move {
            let branch = &heads[i].branch.key;
            let read = self.read_unsealed(branch, id.clone(), chain(i)).await;
            (id, i, read)
        };
        // Reads take no transfer: a chain is read one commit at a time, and
        // would wait behind the writes at every one.
        let write = |commit: Read, i: usize| async move {
            let size = commit.size;
            let _transfer = self.transfer().await;
            let written = self.write_commit(commit, &heads[i].branch.key, chain(i));
            (size, written.await)
        };
        let mut reading = FuturesUnordered::new();
        let mut writing = FuturesUnordered::new();
        let mut held = 0;
        let mut unlisted = Vec::new();
        let mut sealed = HashSet::new();
        let mut failed: Option<CopyError> = None;
        loop {
            while failed.is_none()
                && reading.len() < READS
                && writing.len() < HELD
                && held < HELD_BYTES
                && !pending.is_empty()
            {
                if let Err(e) = self.in_time() {
                    failed = Some(e);
                    break;
                }
                let (id, i) = pending.pop().expect("not empty");
                let keys = keys_in(&id, chain(i));
                if keys.iter().any(|key| visited.contains(key.as_str())) {
                    continue;
                }
                if let Some((key, parents)) = keys.iter().find_map(|key| self.recorder.commit(key))
                {
                    if parents.is_empty() {
                        roots.push(Arc::clone(&key));
                    }
                    visited.insert(key);
                    pending.extend(parents.into_iter().map(|parent| (parent, i)));
                } else if let Some(commit) = keys.iter().find_map(|key| ahead.remove(key.as_str()))
                {
                    if commit.parents.is_empty() {
                        roots.push(Arc::clone(&commit.key));
                    }
                    visited.insert(Arc::clone(&commit.key));
                    pending.extend(commit.parents.iter().map(|parent| (parent.clone(), i)));
                    held += commit.size;
                    writing.push(write(commit, i));
                } else {
                    reading.push(read(id, i));
                }
            }
            tokio::select! {
                biased;
                Some((size, written)) = writing.next(), if !writing.is_empty() => {
                    held -= size;
                    match written {
                        Ok(commit) => unlisted.extend(commit),
                        Err(e) => {
                            failed.get_or_insert(e);
                        }
                    }
                }
                Some((id, i, commit)) = reading.next(), if !reading.is_empty() => match commit {
                    Ok(Some(commit)) => {
                        if visited.insert(Arc::clone(&commit.key)) {
                            if commit.parents.is_empty() {
                                roots.push(Arc::clone(&commit.key));
                            }
                            pending.extend(commit.parents.iter().map(|parent| (parent.clone(), i)));
                            held += commit.size;
                            writing.push(write(commit, i));
                        }
                    }
                    Ok(None) => {
                        sealed.insert(id);
                    }
                    Err(e) => {
                        failed.get_or_insert(e);
                    }
                },
                else => break,
            }
        }
        if let Some(e) = failed {
            return Err(e);
        }
        Ok(History {
            heads: heads
                .iter()
                .filter_map(|head| {
                    let key = keys_in(head.branch.commit.as_ref()?, &head.branch.chain)
                        .iter()
                        .find_map(|key| visited.get(key.as_str()).cloned())?;
                    Some((head.branch.key.clone(), key))
                })
                .collect(),
            walked: visited,
            roots,
            sealed,
            unlisted,
        })
    }

    /// Read a commit, `None` when it is sealed.
    async fn read_unsealed(
        &self,
        branch: &str,
        id: ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<Read>> {
        for ns in chain {
            let seals = self.commit_seals(&commit_dir(ns)).await?;
            if candidate_keys(&id, ns).iter().any(|k| seals.contains(k)) {
                return Ok(None);
            }
        }
        Self::known_kind(&id)?;
        let missing = || CopyError::Missing(format!("commit {id} of {branch} is not in the store"));
        if let Some(erased) = self.erasures.of(&id) {
            let key = self.erased_key(&id, chain).await?.ok_or_else(missing)?;
            return self.read_erased(id, key, erased).await.map(Some);
        }
        let (key, bytes) = self.find(&id, chain).await?.ok_or_else(missing)?;
        self.read_commit(id, &key, bytes).map(Some)
    }

    /// The key an erased commit's original is, or was, stored at.
    async fn erased_key(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<String>> {
        let keys = keys_in(id, chain);
        if let Some(key) = keys.iter().find(|key| self.erasures.held_at(key)) {
            return Ok(Some(key.clone()));
        }
        for key in keys {
            if self.src.exists(&key).await? {
                return Ok(Some(key));
            }
        }
        Ok(None)
    }

    /// Read an erased commit as its replacement, which names its parents.
    async fn read_erased(
        &self,
        id: ContentId,
        key: String,
        erased: &ErasedCommit,
    ) -> CopyResult<Read> {
        self.stats.commits_read.fetch_add(1, Ordering::Relaxed);
        let (_, bytes) = read_replacement(&self.src, erased).await?;
        let envelope = read_commit_envelope(&bytes)
            .map_err(|e| CopyError::Missing(format!("the replacement of commit {id}: {e}")))?;
        Ok(Read {
            id,
            key: key.into(),
            parents: envelope.parents,
            txn: None,
            size: 0,
            bytes: Bytes::Erased,
        })
    }

    fn read_commit(&self, id: ContentId, key: &str, bytes: Vec<u8>) -> CopyResult<Read> {
        self.stats.commits_read.fetch_add(1, Ordering::Relaxed);
        self.check(&id, key, &bytes)?;
        let envelope = read_commit_envelope(&bytes)
            .map_err(|e| CopyError::Missing(format!("commit {id} cannot be read: {e}")))?;
        Ok(Read {
            id,
            key: key.into(),
            parents: envelope.parents,
            // An erased commit's transaction is erased wherever else it is
            // named: both commits came of the same request.
            txn: envelope
                .txn
                .filter(|txn| !self.erasures.records.is_erased_txn(&txn.address_digest()))
                .map(Txn::ToRead),
            size: bytes.len() as u64,
            bytes: Bytes::Read(bytes),
        })
    }

    /// Read a transaction that was not looked for yet.
    async fn read_txn(&self, txn: Txn, chain: &[StorageNamespace]) -> CopyResult<Txn> {
        let Txn::ToRead(id) = txn else {
            return Ok(txn);
        };
        match self.read(&id, chain).await {
            Ok((key, bytes)) => Ok(Txn::Read(key, bytes)),
            Err(CopyError::Missing(_)) => Ok(Txn::Gone(id)),
            Err(e) => Err(e),
        }
    }

    fn is_listed(&self, commit: &str) -> bool {
        self.missing.lock().unwrap().contains_key(commit)
    }

    /// Write a commit after its transaction, or after the list that names
    /// it, so one in the destination needs neither. Returns a commit that
    /// has to be listed first, unwritten.
    async fn write_commit(
        &self,
        commit: Read,
        branch: &str,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<Unlisted>> {
        if let Some(txn) = commit.txn {
            match self.read_txn(txn, chain).await? {
                Txn::Read(key, bytes) => self.write(&key, &bytes).await?,
                Txn::ToRead(transaction) | Txn::Gone(transaction) => {
                    if !self.is_listed(&commit.key) {
                        return Ok(Some(Unlisted {
                            key: commit.key.to_string(),
                            commit: commit.id,
                            branch: branch.to_string(),
                            transaction,
                        }));
                    }
                }
            }
        }
        let bytes = match commit.bytes {
            Bytes::Erased => {
                let recorder = &self.recorder;
                recorder.copied_commit(commit.key, commit.parents).await?;
                return Ok(None);
            }
            Bytes::Read(bytes) => bytes,
            Bytes::LetGo => {
                let missing = || CopyError::Missing(format!("commit {} has gone", commit.id));
                let bytes = self.src.get(&commit.key).await?.ok_or_else(missing)?;
                self.check(&commit.id, &commit.key, &bytes)?;
                bytes
            }
        };
        self.write(&commit.key, &bytes).await?;
        self.recorder
            .copied_commit(commit.key, commit.parents)
            .await?;
        Ok(None)
    }

    /// Read the commits the destination lacks of every folder worth
    /// listing. Returns, by key, those the walk is to write.
    async fn read_ahead(&self, heads: &[Head<'_>]) -> CopyResult<Ahead> {
        let ahead = Mutex::new(Ahead::new());
        let kept = AtomicU64::new(0);
        let folders: HashMap<String, &Head<'_>> = heads
            .iter()
            .filter(|head| head.worth_listing())
            .map(|head| (commit_dir(&head.branch.chain[0]), head))
            .collect();
        gather(folders, FOLDERS, |(dir, head)| {
            self.read_folder(dir, head, &ahead, &kept)
        })
        .await?;
        Ok(ahead.into_inner().unwrap())
    }

    async fn read_folder(
        &self,
        dir: String,
        head: &Head<'_>,
        ahead: &Mutex<Ahead>,
        kept: &AtomicU64,
    ) -> CopyResult<()> {
        let mut listed = self.src.list_sized(&dir).await?;
        if !self.commit_seals(&dir).await?.is_empty() {
            // What an earlier checkpoint reached is there and sealed. The
            // walk reads what is there and is not.
            let there: HashSet<String> = self.dst.list(&dir).await?.into_iter().collect();
            listed.retain(|(key, _)| !there.contains(key));
        }
        listed.retain(|(key, _)| {
            let erased = commit_at(key).is_some_and(|id| self.erasures.of(&id).is_some());
            !erased && self.recorder.commit(key).is_none()
        });
        if listed.len() > READ_PER_GAINED * head.gained as usize {
            return Ok(());
        }
        let chain = &head.branch.chain;
        let unreadable = &AtomicUsize::new(0);
        gather(listed, READS, |(key, size)| async move {
            self.in_time()?;
            if unreadable.load(Ordering::Relaxed) >= UNREADABLE {
                return Ok(());
            }
            let _memory = self.memory(size).await;
            let _transfer = self.transfer().await;
            let mut commit = match self.read_listed(&key, chain).await {
                Ok(Some(commit)) => commit,
                Ok(None) => return Ok(()),
                // The checkpoint may not reach it. If it does, the walk
                // reads it again and reports it.
                Err(e) => {
                    tracing::debug!(%key, error = ?e, "passing over a listed commit");
                    unreadable.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
            };
            // One to be listed first is left to the walk, which knows
            // whether the checkpoint reaches it.
            let gone = matches!(commit.txn, Some(Txn::Gone(_)));
            if self.strays && (!gone || self.is_listed(&commit.key)) {
                self.write_commit(commit, &head.branch.key, chain).await?;
                return Ok(());
            }
            if kept.fetch_add(commit.size, Ordering::Relaxed) + commit.size > KEPT {
                commit.bytes = Bytes::LetGo;
            }
            let key = Arc::clone(&commit.key);
            ahead.lock().unwrap().insert(key, commit);
            Ok(())
        })
        .await?;
        Ok(())
    }

    /// Read the commit a listing found at `key`, and its transaction if it
    /// is to be written at once. `None` when it is no longer there.
    async fn read_listed(&self, key: &str, chain: &[StorageNamespace]) -> CopyResult<Option<Read>> {
        let Some(id) = commit_at(key) else {
            return Ok(None);
        };
        let Some(bytes) = self.src.get(key).await? else {
            return Ok(None);
        };
        self.stats.objects_read.fetch_add(1, Ordering::Relaxed);
        let mut commit = self.read_commit(id, key, bytes)?;
        if self.strays {
            if let Some(txn) = commit.txn.take() {
                commit.txn = Some(self.read_txn(txn, chain).await?);
            }
        }
        Ok(Some(commit))
    }
}
