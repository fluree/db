//! Copying what a checkpoint reaches from one store to another, verifying
//! every object against its id.
//!
//! A backup copies from the live store into the repository and stops at
//! seals; a restore copies from the repository into a new live store and
//! copies everything. Objects keep their key in both directions. Neither
//! looks in the destination for what it is about to copy: a job's progress
//! records say what it copied already, and writing an object again changes
//! nothing.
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
use fluree_db_core::commit::codec::commit_blob_matches;
use fluree_db_core::reasoning_index::HeadPointer;
use fluree_db_core::storage::candidate_addresses;
use fluree_db_core::{ContentBytes, ContentId, ContentKind, ContentStore, StorageNamespace};
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};

use crate::missing::{Gap, Gaps, Unlisted};
use crate::plan::{BranchPlan, GraphSourcePlan, RetentionRoots};
use crate::progress::Recorder;
use crate::provider::Within;
use crate::store::{key_of, Area, StoreError};
use crate::Error;

/// Objects in transfer at once, over every branch being copied: the
/// default of an S3 store's own limit on requests.
const TRANSFERS: usize = 32;

/// Objects of one index in transfer at once.
const INDEX_TRANSFERS: usize = 16;

/// MiB of objects of a listed size held at once.
const MEMORY_MIB: u32 = 512;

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
    /// The run's time limit is reached.
    OutOfTime,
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
    pub copied_by_provider: AtomicU64,
}

impl CopyStats {
    pub fn snapshot(&self) -> CopyCounts {
        CopyCounts {
            commits_read: self.commits_read.load(Ordering::Relaxed),
            objects_read: self.objects_read.load(Ordering::Relaxed),
            objects_written: self.objects_written.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            objects_present: self.objects_present.load(Ordering::Relaxed),
            copied_by_provider: self.copied_by_provider.load(Ordering::Relaxed),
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
    /// Those of them the storage provider copied itself.
    pub copied_by_provider: u64,
    /// Bytes this process wrote.
    pub bytes_written: u64,
    /// Objects the destination held already, those an earlier run of the
    /// job copied among them.
    pub objects_present: u64,
}

/// Run `work` on every item, `limit` at once, and collect what it returns
/// in no particular order. After a failure nothing more starts, but what is
/// running finishes, so what it copied is recorded.
///
/// Boxed, or the compiler cannot tell that a run which borrows what it
/// gathers over may be spawned.
pub(crate) fn gather<'a, T, R, F, I>(
    items: I,
    limit: usize,
    work: impl Fn(T) -> F + Send + 'a,
) -> BoxFuture<'a, CopyResult<Vec<R>>>
where
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'a,
    T: Send + 'a,
    R: Send + 'a,
    F: Future<Output = CopyResult<R>> + Send + 'a,
{
    let mut items = items.into_iter();
    Box::pin(async move {
        let mut running = FuturesUnordered::new();
        let mut done = Vec::new();
        let mut failed = None;
        loop {
            while failed.is_none() && running.len() < limit {
                match items.next() {
                    Some(item) => running.push(work(item)),
                    None => break,
                }
            }
            match running.next().await {
                Some(Ok(result)) => done.push(result),
                Some(Err(e)) => {
                    failed.get_or_insert(e);
                }
                None => return failed.map_or(Ok(done), Err),
            }
        }
    })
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

type Keys = Arc<HashSet<String>>;

pub(crate) struct Copier<'a> {
    pub src: Area,
    pub dst: Area,
    /// The repository's seals, when copying into it.
    pub seals: Option<Area>,
    pub recorder: Recorder<'a>,
    /// When to stop, leaving the rest to another run.
    pub deadline: Option<Instant>,
    /// Whether the destination may hold commits the checkpoint does not
    /// reach.
    pub strays: bool,
    pub within: Within,
    /// Transactions listed as missing: their commits are written without.
    pub missing: Mutex<Gaps>,
    commit_seals: Mutex<HashMap<String, Arc<OnceCell<Keys>>>>,
    transfers: Semaphore,
    memory: Semaphore,
    pub stats: CopyStats,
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

impl<'a> Copier<'a> {
    pub fn new(src: Area, dst: Area, seals: Option<Area>, recorder: Recorder<'a>) -> Self {
        Self {
            src,
            dst,
            seals,
            stats: CopyStats {
                objects_present: AtomicU64::new(recorder.loaded),
                ..CopyStats::default()
            },
            recorder,
            deadline: None,
            strays: false,
            within: Within::default(),
            missing: Mutex::default(),
            commit_seals: Mutex::new(HashMap::new()),
            transfers: Semaphore::new(TRANSFERS),
            memory: Semaphore::new(MEMORY_MIB as usize),
        }
    }

    /// Fails once the run is out of time. Asked before each piece of work.
    pub fn in_time(&self) -> CopyResult<()> {
        match self.deadline {
            Some(deadline) if Instant::now() >= deadline => Err(CopyError::OutOfTime),
            _ => Ok(()),
        }
    }

    pub async fn transfer(&self) -> SemaphorePermit<'_> {
        self.transfers.acquire().await.expect("never closed")
    }

    /// Room for an object of `size` bytes. One larger than all the room
    /// waits for all of it.
    pub async fn memory(&self, size: u64) -> SemaphorePermit<'_> {
        let mib = size.div_ceil(1024 * 1024).clamp(1, u64::from(MEMORY_MIB));
        self.memory
            .acquire_many(mib as u32)
            .await
            .expect("never closed")
    }

    pub fn check(&self, id: &ContentId, key: &str, bytes: &[u8]) -> CopyResult<()> {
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

    pub fn known_kind(id: &ContentId) -> CopyResult<()> {
        match id.content_kind() {
            Some(_) => Ok(()),
            None => Err(CopyError::Fatal(Error::Unsupported(format!(
                "object {id} is of a kind this release does not know"
            )))),
        }
    }

    /// The object's key and bytes in the source.
    pub async fn find(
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

    /// As [`Self::find`], but from the destination once the job copied the
    /// object there: the live system may have released it since.
    async fn find_again(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<Option<(String, Vec<u8>)>> {
        if self.copied(id, chain) {
            if let Some(found) = find_in(&self.dst, id, chain).await? {
                return Ok(Some(found));
            }
        }
        self.find(id, chain).await
    }

    pub async fn write(&self, key: &str, bytes: &[u8]) -> CopyResult<()> {
        self.dst.put(key, bytes).await?;
        self.stats.objects_written.fetch_add(1, Ordering::Relaxed);
        self.stats
            .bytes_written
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn present(&self) {
        self.stats.objects_present.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the job copied `id` already, into one of `chain`.
    fn copied(&self, id: &ContentId, chain: &[StorageNamespace]) -> bool {
        chain
            .iter()
            .flat_map(|ns| candidate_keys(id, ns))
            .any(|key| self.recorder.has_object(&key))
    }

    /// Make sure the destination holds `id`, an object with no
    /// dependencies that is likely there. One there was verified when it
    /// was written and is not read again.
    pub async fn ensure(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<()> {
        Self::known_kind(id)?;
        self.in_time()?;
        if self.copied(id, chain) {
            return Ok(());
        }
        let _transfer = self.transfer().await;
        for key in chain.iter().flat_map(|ns| candidate_keys(id, ns)) {
            if self.dst.exists(&key).await? {
                self.present();
                return Ok(self.recorder.copied_object(&key).await?);
            }
        }
        let key = self.copy_absent(id, chain).await?;
        Ok(self.recorder.copied_object(&key).await?)
    }

    /// Copy `id`, a part of an index the destination most likely lacks.
    async fn copy_part(&self, id: &ContentId, chain: &[StorageNamespace]) -> CopyResult<()> {
        self.in_time()?;
        if self.copied(id, chain) {
            return Ok(());
        }
        let _transfer = self.transfer().await;
        let key = match self.copy_within(id, chain).await? {
            Some(key) => key,
            None => self.copy_absent(id, chain).await?,
        };
        Ok(self.recorder.copied_object(&key).await?)
    }

    async fn copy_parts(&self, ids: Vec<ContentId>, chain: &[StorageNamespace]) -> CopyResult<()> {
        gather(ids, INDEX_TRANSFERS, |id| async move {
            self.copy_part(&id, chain).await
        })
        .await?;
        Ok(())
    }

    /// Write an object that depends on others, once they are written.
    async fn write_last(&self, key: &str, bytes: &[u8]) -> CopyResult<()> {
        if self.recorder.has_object(key) {
            return Ok(());
        }
        self.write(key, bytes).await?;
        Ok(self.recorder.copied_object(key).await?)
    }

    /// The key and verified bytes of `id` in the source.
    pub async fn read(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<(String, Vec<u8>)> {
        Self::known_kind(id)?;
        let (key, bytes) = self
            .find(id, chain)
            .await?
            .ok_or_else(|| CopyError::Missing(format!("{id} is not in the store")))?;
        self.check(id, &key, &bytes)?;
        Ok((key, bytes))
    }

    /// Copy `id` without looking for it first, and return its key.
    pub async fn copy_absent(
        &self,
        id: &ContentId,
        chain: &[StorageNamespace],
    ) -> CopyResult<String> {
        let (key, bytes) = self.read(id, chain).await?;
        self.write(&key, &bytes).await?;
        Ok(key)
    }

    /// Those of `commits` whose transactions the source still does not
    /// hold, or holds damaged. `chains` has each branch's namespaces.
    pub async fn still_missing(
        &self,
        commits: &[Unlisted],
        chains: &HashMap<&str, &[StorageNamespace]>,
    ) -> CopyResult<Gaps> {
        let found = gather(commits.to_vec(), TRANSFERS, |commit| async move {
            self.in_time()?;
            let _transfer = self.transfer().await;
            let chain = chains[commit.branch.as_str()];
            let damaged = match find_in(&self.src, &commit.transaction, chain).await? {
                None => false,
                Some((_, bytes)) if matches(&commit.transaction, &bytes) => return Ok(None),
                Some(_) => true,
            };
            let gap = Gap {
                commit: commit.commit.to_string(),
                transaction: commit.transaction.to_string(),
                damaged,
            };
            Ok(Some((commit.key, gap)))
        })
        .await?;
        Ok(found.into_iter().flatten().collect())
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

    /// The sealed commits of a commit folder, listed once a run: there is
    /// one per checkpoint whose head the commit was.
    pub async fn commit_seals(&self, dir: &str) -> CopyResult<Keys> {
        let Some(seals) = &self.seals else {
            return Ok(Keys::default());
        };
        let cell = Arc::clone(
            self.commit_seals
                .lock()
                .unwrap()
                .entry(dir.to_string())
                .or_default(),
        );
        let listed = cell
            .get_or_try_init(|| async {
                Ok::<_, StoreError>(Arc::new(seals.list(dir).await?.into_iter().collect()))
            })
            .await?;
        Ok(Arc::clone(listed))
    }

    /// Copy an index root and everything it reaches. With `prev`, the
    /// newest sealed root of the same branch, only what `prev` lacks is
    /// looked up.
    pub async fn copy_index(
        &self,
        root_id: &ContentId,
        chain: &[StorageNamespace],
        prev: Option<&PrevIndex>,
    ) -> CopyResult<IndexOutcome> {
        match self.copy_index_inner(root_id, chain, prev).await {
            Err(CopyError::Missing(why)) => Ok(IndexOutcome::Uncovered(why)),
            outcome => outcome,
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
        let (root_key, root_bytes) = self.find_again(root_id, chain).await?.ok_or_else(|| {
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
        self.copy_parts(leaves, chain).await?;

        if let Some(arena) = &root.legacy_annotation_arena {
            if arena.branches().any(|b| !prev_ids.contains(b)) {
                let store = ChainStore::new(self.src.clone(), chain.to_vec());
                let ids = legacy_annotation_arena_cids(&store, arena)
                    .await
                    .map_err(|e| CopyError::Missing(format!("legacy annotation arena: {e}")))?;
                self.copy_parts(ids, chain).await?;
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
            let (key, bytes) = self.find_again(manifest, chain).await?.ok_or_else(|| {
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
            self.copy_parts(leaves, chain).await?;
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
    ) -> CopyResult<Option<PrevIndex>> {
        if self.sealed_key(root_id, chain).await?.is_none() {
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
    ) -> CopyResult<IndexOutcome> {
        let mut reasoning_chain = vec![chain[0].reasoning_index(index_id)];
        reasoning_chain.extend(chain.iter().cloned());
        match self.copy_reasoning_inner(head, &reasoning_chain).await {
            Err(CopyError::Missing(why)) => Ok(IndexOutcome::Uncovered(why)),
            outcome => outcome,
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
        reach.remove(&head.manifest);
        // A generation shares most of its parts with the one before, which
        // is not at hand to compare with.
        gather(reach, INDEX_TRANSFERS, |id| async move {
            self.ensure(&id, chain).await
        })
        .await?;
        let (key, bytes) = self.find(&head.manifest, chain).await?.ok_or_else(|| {
            CopyError::Missing(format!("reasoning index {} has gone", head.manifest))
        })?;
        self.check(&head.manifest, &key, &bytes)?;
        self.write_last(&key, &bytes).await?;
        Ok(IndexOutcome::Covered { seal: vec![key] })
    }

    /// Copy the configs and retention objects a branch names.
    pub async fn copy_settings(&self, branch: &BranchPlan) -> CopyResult<()> {
        for config in &branch.configs {
            self.ensure(config, &branch.chain).await?;
        }
        match &branch.retention {
            Some(retention) => self.copy_retention(retention, &branch.chain).await,
            None => Ok(()),
        }
    }

    /// Copy the mappings graph sources name.
    pub async fn copy_mappings(&self, sources: &[&GraphSourcePlan]) -> CopyResult<()> {
        let mappings: Vec<_> = sources
            .iter()
            .flat_map(|source| source.mappings.iter().map(|id| (id, &source.namespace)))
            .collect();
        gather(mappings, INDEX_TRANSFERS, |(mapping, ns)| async move {
            self.ensure(mapping, std::slice::from_ref(ns)).await
        })
        .await?;
        Ok(())
    }

    /// Copy a branch's retention objects.
    async fn copy_retention(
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
        self.in_time()?;
        if self.dst.exists(key).await? {
            self.present();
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
    pub async fn copy_journal(&self, lineage: &ContentId) -> CopyResult<()> {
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

impl std::fmt::Debug for Copier<'_> {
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
