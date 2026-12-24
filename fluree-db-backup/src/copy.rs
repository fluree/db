//! Copying what a checkpoint reaches from one store to another, verifying
//! every object against its id.
//!
//! A backup copies from the live store into the repository and stops at
//! seals; a restore copies from the repository into a new live store and
//! copies everything. Objects keep their key in both directions.
//!
//! A branch finds an object through its own namespace and then its
//! ancestors', as a branched content store does, and each branch's objects
//! are copied through its own chain, so the repository holds every object
//! where that branch's store will look for it. A seal found through any
//! chain is sound because an object in one namespace depends only on
//! objects in that namespace and its ancestors': a branch writes commits
//! and index artifacts into its own folder, and a merge copies the source's
//! commits into the target's.

use async_trait::async_trait;
use fluree_db_binary_index::format::branch::read_branch_from_bytes;
use fluree_db_binary_index::{legacy_annotation_arena_cids, IndexRoot};
use fluree_db_core::commit::codec::{commit_blob_matches, read_commit_envelope};
use fluree_db_core::reasoning_index::HeadPointer;
use fluree_db_core::storage::candidate_addresses;
use fluree_db_core::{ContentBytes, ContentId, ContentKind, ContentStore, StorageNamespace};
use futures::stream::{self, StreamExt, TryStreamExt};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::missing::{Gap, Gaps, Unlisted};
use crate::plan::RetentionRoots;
use crate::repo::{Frontier, Progress};
use crate::store::{key_of, Area, StoreError};
use crate::Error;

/// Objects copied at once while walking an index.
const CONCURRENCY: usize = 16;

/// Commits a walk finishes between two progress segments.
pub(crate) const SEGMENT_COMMITS: usize = 10_000;

/// Listings of a journal checkpoint retried when an object listed is
/// compacted away before it is read.
const JOURNAL_LISTINGS: usize = 4;

/// The magic an object encrypted by the store starts with.
const ENVELOPE_MAGIC: &[u8] = b"FLU\0";

#[derive(Debug)]
pub(crate) enum CopyError {
    /// A required object is not where the checkpoint says, or its bytes do
    /// not match its id. A backup takes a new checkpoint.
    Missing(String),
    Fatal(Error),
}

impl From<StoreError> for CopyError {
    fn from(e: StoreError) -> Self {
        Self::Fatal(Error::Store(e))
    }
}

impl From<Error> for CopyError {
    fn from(e: Error) -> Self {
        Self::Fatal(e)
    }
}

pub(crate) type CopyResult<T> = std::result::Result<T, CopyError>;

#[derive(Debug, Default)]
pub struct CopyStats {
    pub commits_read: AtomicU64,
    pub objects_read: AtomicU64,
    pub objects_written: AtomicU64,
    pub bytes_written: AtomicU64,
    pub objects_present: AtomicU64,
}

impl CopyStats {
    pub fn snapshot(&self) -> CopyCounts {
        CopyCounts {
            commits_read: self.commits_read.load(Ordering::Relaxed),
            objects_read: self.objects_read.load(Ordering::Relaxed),
            objects_written: self.objects_written.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            objects_present: self.objects_present.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CopyCounts {
    /// Commits read from the source.
    pub commits_read: u64,
    /// Objects read from the source, commits included.
    pub objects_read: u64,
    /// Objects written to the destination.
    pub objects_written: u64,
    pub bytes_written: u64,
    /// Objects found already in the destination and not read.
    pub objects_present: u64,
}

/// Where a walk records its progress.
#[async_trait]
pub(crate) trait ProgressSink: Send {
    async fn segment(&mut self, progress: Progress) -> crate::Result<()>;
}

pub(crate) struct NoProgress;

#[async_trait]
impl ProgressSink for NoProgress {
    async fn segment(&mut self, _: Progress) -> crate::Result<()> {
        Ok(())
    }
}

/// How an index (or reasoning index) copy ended.
#[derive(Debug)]
pub(crate) enum IndexOutcome {
    /// Copied and verified; these keys are sealed when the checkpoint
    /// publishes (dependencies first).
    Covered { seal: Vec<String> },
    /// Not copied completely; the branch restores by rebuild.
    Uncovered(String),
}

pub(crate) struct Copier {
    pub src: Area,
    pub dst: Area,
    /// The repository's seals, when copying into it.
    pub seals: Option<Area>,
    commit_seals: Mutex<HashMap<String, Arc<HashSet<String>>>>,
    /// Transactions listed as missing: their commits are written without.
    pub missing: Mutex<Gaps>,
    pub stats: CopyStats,
    pub segment_commits: usize,
    /// The destination may already hold commits this job wrote, because
    /// it resumed or took a new checkpoint: the walk looks for each commit
    /// before writing it and its transaction again.
    pub revisit: bool,
}

/// The keys `id` can be stored at in `ns`, current layout first.
pub(crate) fn candidate_keys(id: &ContentId, ns: &StorageNamespace) -> Vec<String> {
    candidate_addresses("x", ns, id)
        .iter()
        .map(|a| key_of(a).to_string())
        .collect()
}

/// Whether `bytes` are the object `id` names.
pub(crate) fn matches(id: &ContentId, bytes: &[u8]) -> bool {
    match id.content_kind() {
        Some(ContentKind::Commit) => commit_blob_matches(id, bytes),
        _ => id.verify(bytes),
    }
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl Copier {
    pub fn new(src: Area, dst: Area, seals: Option<Area>) -> Self {
        Self {
            src,
            dst,
            seals,
            commit_seals: Mutex::new(HashMap::new()),
            missing: Mutex::default(),
            stats: CopyStats::default(),
            segment_commits: SEGMENT_COMMITS,
            revisit: false,
        }
    }

    fn check(&self, id: &ContentId, key: &str, bytes: &[u8]) -> CopyResult<()> {
        if matches(id, bytes) {
            return Ok(());
        }
        if bytes.starts_with(ENVELOPE_MAGIC) {
            return Err(CopyError::Fatal(Error::Unsupported(format!(
                "{key} is encrypted by the store; backups of encrypted stores are not supported yet"
            ))));
        }
        Err(CopyError::Missing(format!("{key} does not hold {id}")))
    }

    fn known_kind(id: &ContentId) -> CopyResult<()> {
        match id.content_kind() {
            Some(_) => Ok(()),
            None => Err(CopyError::Fatal(Error::Unsupported(format!(
                "object {id} is of a kind this release does not know"
            )))),
        }
    }

    /// The object's key and bytes in the source.
    async fn find(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<(String, Vec<u8>)>> {
        let found = find_in(&self.src, id, chain).await?;
        if found.is_some() {
            self.stats.objects_read.fetch_add(1, Ordering::Relaxed);
        }
        Ok(found)
    }

    /// The object's key in the destination, if it is there.
    async fn present(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<String>> {
        for ns in chain {
            for key in candidate_keys(id, ns) {
                if self.dst.exists(&key).await? {
                    return Ok(Some(key));
                }
            }
        }
        Ok(None)
    }

    /// [`Self::write`] an object that depends on others, unless
    /// [`Self::revisit`] is set and the destination holds it already.
    async fn write_last(&self, key: &str, bytes: &[u8]) -> CopyResult<()> {
        if self.revisit && self.dst.exists(key).await? {
            self.stats.objects_present.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.write(key, bytes).await
    }

    async fn write(&self, key: &str, bytes: &[u8]) -> CopyResult<()> {
        self.dst.put(key, bytes).await?;
        self.stats.objects_written.fetch_add(1, Ordering::Relaxed);
        self.stats
            .bytes_written
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Make sure the destination holds `id`, an object with no
    /// dependencies, and return its key. One already there was verified
    /// when it was written and is not read again.
    pub async fn ensure(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<String> {
        Self::known_kind(id)?;
        if let Some(key) = self.present(id, chain).await? {
            self.stats.objects_present.fetch_add(1, Ordering::Relaxed);
            return Ok(key);
        }
        self.copy_absent(id, chain).await
    }

    /// Copy `id`, an object that is almost always new: the destination is
    /// looked at first only when [`Self::revisit`] is set.
    async fn copy(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<String> {
        if self.revisit {
            self.ensure(id, chain).await
        } else {
            self.copy_absent(id, chain).await
        }
    }

    async fn copy_absent(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<String> {
        Self::known_kind(id)?;
        let (key, bytes) = self
            .find(id, chain)
            .await?
            .ok_or_else(|| CopyError::Missing(format!("{id} is not in the store")))?;
        self.check(id, &key, &bytes)?;
        self.write(&key, &bytes).await?;
        Ok(key)
    }

    async fn ensure_all(
        &self,
        ids: impl IntoIterator<Item = ContentId>,
        chain: &[StorageNamespace],
    ) -> CopyResult<()> {
        stream::iter(ids.into_iter().map(Ok))
            .try_for_each_concurrent(CONCURRENCY, |id| async move {
                self.ensure(&id, chain).await.map(|_| ())
            })
            .await
    }

    async fn sealed_key(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<String>> {
        let Some(seals) = &self.seals else {
            return Ok(None);
        };
        for ns in chain {
            for key in candidate_keys(id, ns) {
                if seals.exists(&key).await? {
                    return Ok(Some(key));
                }
            }
        }
        Ok(None)
    }

    /// Whether a commit is sealed. A folder's commit seals are listed once:
    /// there is one per checkpoint whose head the commit was.
    async fn commit_sealed(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<bool> {
        let Some(seals) = &self.seals else {
            return Ok(false);
        };
        for ns in chain {
            for key in candidate_keys(id, ns) {
                let Some((dir, _)) = key.rsplit_once('/') else {
                    continue;
                };
                let dir = format!("{dir}/");
                let cached = self.commit_seals.lock().unwrap().get(&dir).cloned();
                let listed = match cached {
                    Some(listed) => listed,
                    None => {
                        let listed: Arc<HashSet<String>> =
                            Arc::new(seals.list(&dir).await?.into_iter().collect());
                        self.commit_seals
                            .lock()
                            .unwrap()
                            .insert(dir, Arc::clone(&listed));
                        listed
                    }
                };
                if listed.contains(&key) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Copy every commit reachable from `frontier` and its transaction,
    /// stopping at sealed commits and at commits in `done`.
    ///
    /// A commit is done at the key it was found at, not by its id: a merge
    /// copies the source's commits into the target's folder, and the
    /// target, which does not look in the source's folder, needs its own
    /// copy even when the source's walk reached the commit first.
    ///
    /// Returns the commits it did not write because their transactions are
    /// missing and not listed. They are not in `done`, and what they reach
    /// is.
    pub async fn walk_commits(
        &self,
        mut frontier: Vec<(ContentId, String)>,
        chains: &HashMap<String, Vec<StorageNamespace>>,
        done: &mut HashSet<String>,
        sink: &mut dyn ProgressSink,
    ) -> CopyResult<Vec<Unlisted>> {
        let mut finished = Vec::new();
        let mut unlisted: Vec<Unlisted> = Vec::new();
        while let Some((id, branch)) = frontier.pop() {
            let chain = chains.get(&branch).ok_or_else(|| {
                CopyError::Missing(format!("branch {branch} left the checkpoint"))
            })?;
            if chain
                .iter()
                .flat_map(|ns| candidate_keys(&id, ns))
                .any(|key| done.contains(&key))
            {
                continue;
            }
            if self.commit_sealed(&id, chain).await? {
                continue;
            }
            Self::known_kind(&id)?;
            let (key, bytes) = self.find(&id, chain).await?.ok_or_else(|| {
                CopyError::Missing(format!("commit {id} of {branch} is not in the store"))
            })?;
            done.insert(key.clone());
            self.stats.commits_read.fetch_add(1, Ordering::Relaxed);
            self.check(&id, &key, &bytes)?;
            let envelope = read_commit_envelope(&bytes)
                .map_err(|e| CopyError::Missing(format!("commit {id} cannot be read: {e}")))?;
            frontier.extend(envelope.parents.into_iter().map(|p| (p, branch.clone())));
            // A commit is written after its transaction, or after the list
            // that names it, so one already in the destination needs
            // neither; its parents may not be there yet.
            if self.revisit && self.dst.exists(&key).await? {
                self.stats.objects_present.fetch_add(1, Ordering::Relaxed);
            } else {
                if let Some(transaction) = envelope.txn {
                    if !self.copy_transaction(&transaction, &key, chain).await? {
                        unlisted.push(Unlisted {
                            key,
                            commit: id,
                            branch,
                            transaction,
                        });
                        continue;
                    }
                }
                self.write(&key, &bytes).await?;
            }
            finished.push(key);
            if finished.len() >= self.segment_commits {
                sink.segment(Progress {
                    done: std::mem::take(&mut finished),
                    frontier: frontier
                        .iter()
                        .map(|(commit, branch)| (commit, branch))
                        .chain(unlisted.iter().map(|u| (&u.commit, &u.branch)))
                        .map(|(commit, branch)| Frontier {
                            commit: commit.to_string(),
                            branch: branch.clone(),
                        })
                        .collect(),
                })
                .await?;
            }
        }
        for commit in &unlisted {
            done.remove(&commit.key);
        }
        Ok(unlisted)
    }

    /// Copy the transaction of the commit at `commit`. `false` when the
    /// source does not hold it and it is not listed as missing.
    async fn copy_transaction(
        &self,
        id: &ContentId,
        commit: &str,
        chain: &[StorageNamespace],
    ) -> CopyResult<bool> {
        match self.copy(id, chain).await {
            Ok(_) => Ok(true),
            Err(CopyError::Missing(_)) => Ok(self.missing.lock().unwrap().contains_key(commit)),
            Err(e) => Err(e),
        }
    }

    /// Those of `commits` whose transactions the source still does not
    /// hold, or holds damaged.
    pub async fn still_missing(
        &self,
        commits: &[Unlisted],
        chains: &HashMap<String, Vec<StorageNamespace>>,
    ) -> CopyResult<Gaps> {
        stream::iter(commits.to_vec())
            .map(|commit| async move {
                let found =
                    find_in(&self.src, &commit.transaction, &chains[&commit.branch]).await?;
                let damaged = match &found {
                    None => false,
                    Some((_, bytes)) if matches(&commit.transaction, bytes) => return Ok(None),
                    Some(_) => true,
                };
                let gap = Gap {
                    commit: commit.commit.to_string(),
                    transaction: commit.transaction.to_string(),
                    damaged,
                };
                Ok(Some((commit.key, gap)))
            })
            .buffer_unordered(CONCURRENCY)
            .try_filter_map(|gap| std::future::ready(Ok(gap)))
            .try_collect()
            .await
    }

    /// Copy an index root and everything it reaches. With `prev`, the
    /// newest sealed root of the same branch, only what `prev` lacks is
    /// looked up.
    pub async fn copy_index(
        &self,
        root_id: &ContentId,
        chain: &[StorageNamespace],
        prev: Option<&PrevIndex>,
    ) -> crate::Result<IndexOutcome> {
        match self.copy_index_inner(root_id, chain, prev).await {
            Ok(outcome) => Ok(outcome),
            Err(CopyError::Missing(why)) => Ok(IndexOutcome::Uncovered(why)),
            Err(CopyError::Fatal(e)) => Err(e),
        }
    }

    async fn copy_index_inner(
        &self,
        root_id: &ContentId,
        chain: &[StorageNamespace],
        prev: Option<&PrevIndex>,
    ) -> CopyResult<IndexOutcome> {
        if self.sealed_key(root_id, chain).await?.is_some() {
            return Ok(IndexOutcome::Covered { seal: Vec::new() });
        }
        let (root_key, root_bytes) = self.find(root_id, chain).await?.ok_or_else(|| {
            CopyError::Missing(format!("index root {root_id} is not in the store"))
        })?;
        self.check(root_id, &root_key, &root_bytes)?;
        let root = IndexRoot::decode(&root_bytes)
            .map_err(|e| CopyError::Missing(format!("index root {root_id}: {e}")))?;

        let manifests: Vec<(String, ContentId)> = root
            .branches()
            .map(|(tree, order, cid)| (format!("{tree:?}/{order:?}"), cid.clone()))
            .collect();
        let manifest_ids: HashSet<&ContentId> = manifests.iter().map(|(_, id)| id).collect();
        let empty = HashSet::new();
        let prev_ids = prev.map_or(&empty, |p| &p.ids);
        let leaves: Vec<ContentId> = root
            .all_cas_ids()
            .into_iter()
            .filter(|id| !manifest_ids.contains(id) && !prev_ids.contains(id))
            .collect();
        self.ensure_all(leaves, chain).await?;

        if let Some(arena) = &root.legacy_annotation_arena {
            if arena.branches().any(|b| !prev_ids.contains(b)) {
                let store = ChainStore::new(self.src.clone(), chain.to_vec());
                let ids = legacy_annotation_arena_cids(&store, arena)
                    .await
                    .map_err(|e| CopyError::Missing(format!("legacy annotation arena: {e}")))?;
                self.ensure_all(ids, chain).await?;
            }
        }

        let mut seal = Vec::new();
        for (slot, manifest) in &manifests {
            if prev_ids.contains(manifest) {
                continue;
            }
            if self.sealed_key(manifest, chain).await?.is_some() {
                continue;
            }
            let (key, bytes) = self.find(manifest, chain).await?.ok_or_else(|| {
                CopyError::Missing(format!("index branch {manifest} is not in the store"))
            })?;
            self.check(manifest, &key, &bytes)?;
            let decoded = read_branch_from_bytes(&bytes)
                .map_err(|e| CopyError::Missing(format!("index branch {manifest}: {e}")))?;
            let before = match prev.and_then(|p| p.manifests.get(slot)) {
                Some(old) => self.prior_leaves(old, chain).await?,
                None => HashSet::new(),
            };
            let leaves = decoded
                .leaves
                .iter()
                .flat_map(|leaf| std::iter::once(&leaf.leaf_cid).chain(&leaf.sidecar_cid))
                .filter(|id| !before.contains(*id))
                .cloned()
                .collect::<Vec<_>>();
            self.ensure_all(leaves, chain).await?;
            self.write_last(&key, &bytes).await?;
            seal.push(key);
        }

        self.write_last(&root_key, &root_bytes).await?;
        seal.push(root_key);
        Ok(IndexOutcome::Covered { seal })
    }

    /// The leaves of a manifest the destination already holds, read from
    /// the destination. Empty when it cannot be read there.
    async fn prior_leaves(
        &self,
        manifest: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<HashSet<ContentId>> {
        for ns in chain {
            for key in candidate_keys(manifest, ns) {
                if let Some(bytes) = self.dst.get(&key).await? {
                    return Ok(read_branch_from_bytes(&bytes)
                        .map(|m| {
                            m.leaves
                                .into_iter()
                                .flat_map(|l| std::iter::once(l.leaf_cid).chain(l.sidecar_cid))
                                .collect()
                        })
                        .unwrap_or_default());
                }
            }
        }
        Ok(HashSet::new())
    }

    /// Read a sealed root from the destination, to diff a newer root of
    /// the same branch against.
    pub async fn prev_index(
        &self,
        root_id: &ContentId,
        chain: &[StorageNamespace],
    ) -> crate::Result<Option<PrevIndex>> {
        if self
            .sealed_key(root_id, chain)
            .await
            .map_err(fatal)?
            .is_none()
        {
            return Ok(None);
        }
        for ns in chain {
            for key in candidate_keys(root_id, ns) {
                if let Some(bytes) = self.dst.get(&key).await? {
                    let Ok(root) = IndexRoot::decode(&bytes) else {
                        return Ok(None);
                    };
                    return Ok(Some(PrevIndex {
                        ids: root.all_cas_ids().into_iter().collect(),
                        manifests: root
                            .branches()
                            .map(|(tree, order, cid)| (format!("{tree:?}/{order:?}"), cid.clone()))
                            .collect(),
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Copy a reasoning index's published generation.
    pub async fn copy_reasoning(
        &self,
        index_id: &str,
        head: &HeadPointer,
        chain: &[StorageNamespace],
    ) -> crate::Result<IndexOutcome> {
        let mut reasoning_chain = vec![chain[0].reasoning_index(index_id)];
        reasoning_chain.extend(chain.iter().cloned());
        match self.copy_reasoning_inner(head, &reasoning_chain).await {
            Ok(outcome) => Ok(outcome),
            Err(CopyError::Missing(why)) => Ok(IndexOutcome::Uncovered(why)),
            Err(CopyError::Fatal(e)) => Err(e),
        }
    }

    async fn copy_reasoning_inner(
        &self,
        head: &HeadPointer,
        chain: &[StorageNamespace],
    ) -> CopyResult<IndexOutcome> {
        if self.sealed_key(&head.manifest, chain).await?.is_some() {
            return Ok(IndexOutcome::Covered { seal: Vec::new() });
        }
        let store = ChainStore::new(self.src.clone(), chain.to_vec());
        let unreadable = |e: fluree_db_indexer::error::IndexerError| {
            CopyError::Missing(format!("reasoning index {}: {e}", head.manifest))
        };
        let generation =
            fluree_db_indexer::gc::reasoning_indexes::index_generations(&store, &head.manifest)
                .await
                .map_err(unreadable)?
                .into_iter()
                .next()
                .ok_or_else(|| CopyError::Missing(format!("reasoning index {}", head.manifest)))?;
        let mut reach =
            fluree_db_indexer::gc::reasoning_indexes::generation_reach(&store, &generation)
                .await
                .map_err(unreadable)?;
        reach.insert(head.settled.clone());
        reach.remove(&head.manifest);
        self.ensure_all(reach, chain).await?;
        let key = self.ensure(&head.manifest, chain).await?;
        Ok(IndexOutcome::Covered { seal: vec![key] })
    }

    /// Copy a branch's retention objects.
    pub async fn copy_retention(
        &self,
        roots: &RetentionRoots,
        chain: &[StorageNamespace],
    ) -> CopyResult<()> {
        for hash in &roots.chunks {
            self.copy_named(&fluree_db_api::retention::registry::chunk_key(hash), hash)
                .await?
                .ok_or_else(|| {
                    CopyError::Missing(format!("retention chunk {hash} is not in the store"))
                })?;
        }
        if let Some(schedule) = &roots.schedule {
            self.ensure(schedule, chain).await?;
        }
        if let Some(lineage) = &roots.lineage {
            self.copy_journal(lineage).await?;
        }
        Ok(())
    }

    /// Copy an object named by the SHA-256 of its bytes. `None` when it is
    /// not in the source.
    async fn copy_named(&self, key: &str, hash: &str) -> CopyResult<Option<()>> {
        if self.dst.exists(key).await? {
            self.stats.objects_present.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(()));
        }
        let Some(bytes) = self.src.get(key).await? else {
            return Ok(None);
        };
        self.stats.objects_read.fetch_add(1, Ordering::Relaxed);
        if sha256_hex(&bytes) != hash {
            if bytes.starts_with(ENVELOPE_MAGIC) {
                return Err(CopyError::Fatal(Error::Unsupported(format!(
                    "{key} is encrypted by the store; backups of encrypted stores are not supported yet"
                ))));
            }
            return Err(CopyError::Missing(format!(
                "{key} does not hold what its name says"
            )));
        }
        self.write(key, &bytes).await?;
        Ok(Some(()))
    }

    /// Copy a lineage's removal-journal checkpoint: every object listed
    /// under it. Objects are compacted away as others replace them, so a
    /// listing whose object is gone is taken again.
    async fn copy_journal(&self, lineage: &ContentId) -> CopyResult<()> {
        let prefix = fluree_db_api::retention::journal_key_prefix(lineage);
        'listing: for _ in 0..JOURNAL_LISTINGS {
            for key in self.src.list(&prefix).await? {
                let Some(hash) = key
                    .strip_prefix(&prefix)
                    .and_then(|name| name.strip_suffix(".json"))
                else {
                    continue;
                };
                if self.copy_named(&key, hash).await?.is_none() {
                    continue 'listing;
                }
            }
            return Ok(());
        }
        Err(CopyError::Missing(format!(
            "the removal journal {prefix} kept changing while it was copied"
        )))
    }
}

fn fatal(e: CopyError) -> Error {
    match e {
        CopyError::Fatal(e) => e,
        CopyError::Missing(why) => Error::NotFound(why),
    }
}

/// The newest sealed root of a branch, as a newer root is diffed against.
#[derive(Debug, Default)]
pub(crate) struct PrevIndex {
    pub ids: HashSet<ContentId>,
    /// Branch manifests by tree and order.
    pub manifests: HashMap<String, ContentId>,
}

/// The key and bytes of `id` in `area`, found through `chain`.
pub(crate) async fn find_in(
    area: &Area,
    id: &ContentId,
    chain: &[StorageNamespace],
) -> Result<Option<(String, Vec<u8>)>, StoreError> {
    for ns in chain {
        for key in candidate_keys(id, ns) {
            if let Some(bytes) = area.get(&key).await? {
                return Ok(Some((key, bytes)));
            }
        }
    }
    Ok(None)
}

/// An area as a read-only content store over a branch's namespaces, for
/// the index readers that take one. Every read is verified.
#[derive(Debug)]
pub(crate) struct ChainStore {
    area: Area,
    chain: Vec<StorageNamespace>,
}

impl ChainStore {
    pub fn new(area: Area, chain: Vec<StorageNamespace>) -> Self {
        Self { area, chain }
    }
}

impl std::fmt::Debug for Copier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Copier")
            .field("src", &self.src)
            .field("dst", &self.dst)
            .finish()
    }
}

#[async_trait]
impl ContentStore for ChainStore {
    async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
        Ok(self.get(id).await.is_ok())
    }

    async fn get(&self, id: &ContentId) -> fluree_db_core::Result<ContentBytes> {
        match find_in(&self.area, id, &self.chain).await {
            Ok(Some((key, bytes))) => {
                if matches(id, &bytes) {
                    Ok(bytes.into())
                } else {
                    Err(fluree_db_core::Error::storage(format!(
                        "{key} does not hold {id}"
                    )))
                }
            }
            Ok(None) => Err(fluree_db_core::Error::not_found(id.to_string())),
            Err(e) => Err(fluree_db_core::Error::storage(e.to_string())),
        }
    }

    async fn put(&self, _: ContentKind, _: &[u8]) -> fluree_db_core::Result<ContentId> {
        Err(fluree_db_core::Error::storage("read-only"))
    }

    async fn put_with_id(&self, _: &ContentId, _: &[u8]) -> fluree_db_core::Result<()> {
        Err(fluree_db_core::Error::storage("read-only"))
    }

    async fn release(&self, _: &ContentId) -> fluree_db_core::Result<()> {
        Err(fluree_db_core::Error::storage("read-only"))
    }
}
