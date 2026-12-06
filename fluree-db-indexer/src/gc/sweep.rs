//! Storage sweep: find index artifacts no live index chain references.
//!
//! The garbage collector reclaims artifacts by *name* — a root's garbage
//! manifest lists what the previous version replaced, and the collector
//! releases exactly those CIDs. That only reaches artifacts some manifest
//! records. Artifacts orphaned another way are invisible to it:
//!
//! - a root published with no `prev_index` link severed the chain, leaving
//!   everything older unreachable from any walk,
//! - a root published with no garbage manifest leaves the artifacts it
//!   replaced unnameable, which [`clean_garbage`](super::clean_garbage) steps
//!   over and defers here.
//!
//! This module finds those by the opposite method: enumerate what storage
//! actually holds, subtract everything reachable from a live index chain, and
//! treat the remainder as orphaned.
//!
//! # Scope
//!
//! Only index artifacts — every branch's `index/` prefix plus the ledger's
//! shared dict namespace. Commits, transactions, and config blobs are
//! deliberately excluded: they are reachable through the commit chain, not the
//! index chain, so this sweep cannot prove them unreferenced, and being wrong
//! about them destroys the ledger rather than wasting space.
//!
//! # Safety
//!
//! Planning is strict. A root that cannot be read or expanded, a prefix that
//! cannot be listed, or a CID whose codec is unrecognised aborts the plan.
//! Under-counting the live set classifies live artifacts as orphans; the cost
//! of over-counting is only that reclamation waits for the next run.
//!
//! One case is an ending rather than a failure: a root storage no longer holds
//! at all. The chain stops there, which is what the collector truncating it
//! means. See [`chain_cas_ids`].

use crate::error::{IndexerError, Result};
use crate::gc::collector::PrevIndexChainWalk;
use fluree_db_binary_index::ChainCasIds;
use fluree_db_core::storage::{candidate_addresses, ContentStore};
use fluree_db_core::{ContentId, LedgerId, Storage, StorageBackend, StorageNamespace, StorageRoot};
use fluree_db_nameservice::NsRecord;
use std::collections::HashSet;

/// Addresses per batch delete. Matches the S3 `DeleteObjects` maximum, so
/// on an object store a batch is one request.
const RELEASE_BATCH: usize = 1000;

/// Batches in flight at once. Small on purpose: the S3 backend caps requests
/// process-wide, and a sweep that took most of that cap starved every
/// reader for as long as it ran.
const RELEASE_CONCURRENCY: usize = 4;

/// Concurrent branch chain walks during planning. A chain is a sequence of
/// dependent reads — each root names the next — so it cannot be walked in
/// parallel with itself, but separate branches are independent chains and
/// overlapping them costs the slowest branch rather than their sum.
const BRANCH_WALK_CONCURRENCY: usize = 8;

/// A branch's published index head, as the sweep needs it.
///
/// The caller selects which branches participate. Every branch of the ledger
/// must be included: dict blobs are shared across branches, so a live set
/// missing one branch would orphan dicts that branch still reads.
#[derive(Debug, Clone)]
pub struct BranchIndexHead {
    /// Full ledger id (`name:branch`).
    pub ledger_id: LedgerId,
    /// Where the branch's artifacts live.
    pub namespace: StorageNamespace,
    /// The branch's published index root, when it has one.
    pub index_head_id: Option<ContentId>,
}

impl BranchIndexHead {
    /// The branch as `record` describes it.
    pub fn of(record: &NsRecord) -> Self {
        Self {
            ledger_id: record.ledger_id.clone(),
            namespace: record.storage_namespace(),
            index_head_id: record.index_head_id.clone(),
        }
    }
}

/// Index artifacts a sweep would reclaim, and what it examined to decide.
#[derive(Debug, Default)]
pub struct SweepPlan {
    /// Addresses no branch's index chain references, sorted.
    pub orphans: Vec<String>,
    /// Distinct addresses found under the swept prefixes.
    pub scanned: usize,
    /// Distinct addresses reachable from a live index chain.
    pub live: usize,
}

/// Outcome of reclaiming a plan's orphans.
#[derive(Debug, Default)]
pub struct SweepResult {
    /// Number of orphaned artifacts released.
    pub reclaimed: usize,
    /// Artifacts that could not be released, each with the reason.
    pub failures: Vec<(String, String)>,
}

/// Determine which index artifacts under the ledger's `root` are orphaned.
///
/// Returns a plan; nothing is deleted. Callers that intend to reclaim must
/// hold the ledger's index build excluded for the whole span of planning and
/// deleting — a build publishes its artifacts before the root that references
/// them, so a concurrent build's output is indistinguishable from an orphan.
///
/// The chains are read through `backend`'s content stores, so a remote
/// backend fronted by the disk cache serves roots that builds and the
/// collector already populated as local hits. Cached roots outlive their blobs
/// in two cases — a crash between a release and its cache eviction, or a
/// release by another process — so a cached chain can run past where storage
/// ends it. The walk stops there anyway; see [`chain_cas_ids`]. `storage` is
/// what the sweep lists, and what its plan deletes from.
///
/// The sweep is also a bulk writer of that cache: every root in the chain is
/// written on its first read, into the directory the read path uses for
/// leaves. The cache evicts by write order rather than access order, so a
/// long chain that fills the budget evicts the longest-resident leaves first,
/// which are the hot ones. Query latency that dips after a sweep on a full
/// cache is that, not a fault in the sweep.
///
/// `nested` names the branches of other ledgers whose storage can sit under
/// this one's prefixes (see [`nested_namespaces`]); their files are never this
/// ledger's orphans.
pub async fn plan_sweep<S>(
    storage: &S,
    backend: &StorageBackend,
    root: &StorageRoot,
    branches: &[BranchIndexHead],
    nested: &[StorageNamespace],
) -> Result<SweepPlan>
where
    S: Storage + Clone,
{
    plan_sweep_with(storage, backend, root, branches, &[], nested).await
}

/// Files a namespace keeps outside its `index/` that a sweep also reclaims:
/// the folders to list, and the ids in them that are live.
#[derive(Clone, Debug)]
pub struct ExtraSweepFiles {
    pub namespace: StorageNamespace,
    pub folders: Vec<&'static str>,
    pub live: Vec<ContentId>,
}

/// [`plan_sweep`], also listing `extra`'s folders and keeping their live
/// files.
pub async fn plan_sweep_with<S>(
    storage: &S,
    backend: &StorageBackend,
    root: &StorageRoot,
    branches: &[BranchIndexHead],
    extra: &[ExtraSweepFiles],
    nested: &[StorageNamespace],
) -> Result<SweepPlan>
where
    S: Storage + Clone,
{
    let method = storage.storage_method().to_string();

    // Walking the chains and listing the prefixes touch disjoint storage and
    // neither informs the other, so planning waits for the slower of the two
    // rather than their sum.
    let (mut live, mut scanned) = futures::try_join!(
        live_addresses(backend, &method, branches),
        swept_addresses(storage, &method, root, branches, nested),
    )?;
    for files in extra {
        for id in &files.live {
            let candidates = candidate_addresses(&method, &files.namespace, id);
            if candidates.is_empty() {
                return Err(IndexerError::StorageRead(format!(
                    "cannot locate CID {id} (unrecognised codec {}); refusing to sweep",
                    id.codec()
                )));
            }
            live.extend(candidates);
        }
        for folder in &files.folders {
            let prefix = format!(
                "fluree:{method}://{}/{folder}/",
                files.namespace.branch_prefix()
            );
            let listed = storage.list_prefix(&prefix).await.map_err(|e| {
                IndexerError::StorageRead(format!("cannot list {prefix}: {e}; refusing to sweep"))
            })?;
            scanned.extend(listed);
        }
    }

    // The difference is only sound if the listing names files the way the
    // live set does. A listing in another form (a Windows path's `\` once)
    // matches no live address, so every file it holds, live ones included,
    // would read as an orphan. Each branch's head root, which the walk just
    // read, must be in it.
    for branch in branches {
        let Some(head) = branch.index_head_id.as_ref() else {
            continue;
        };
        let listed = candidate_addresses(&method, &branch.namespace, head)
            .iter()
            .any(|address| scanned.contains(address));
        if !listed {
            return Err(IndexerError::StorageRead(format!(
                "the storage listing does not include {}'s index root {head} at any address \
                 the index uses; refusing to sweep",
                branch.ledger_id
            )));
        }
    }

    let mut orphans: Vec<String> = scanned.difference(&live).cloned().collect();
    orphans.sort();

    tracing::debug!(
        root = %root,
        branches = branches.len(),
        scanned = scanned.len(),
        live = live.len(),
        orphans = orphans.len(),
        "sweep plan complete"
    );

    Ok(SweepPlan {
        orphans,
        scanned: scanned.len(),
        live: live.len(),
    })
}

/// Release the orphans a plan identified.
///
/// The caller must still hold the ledger's index build excluded. A plan
/// describes storage as it stood when planned, and a build that published in
/// between will have made some of those addresses live.
///
/// A delete that fails is recorded and the sweep moves on. Planning is strict
/// because partial information there misclassifies live artifacts, but a blob
/// that resists deletion is merely a blob that stays put, and the next run
/// retries it. Deletes are idempotent, so re-running a plan is safe.
pub async fn execute_sweep<S>(storage: &S, plan: &SweepPlan) -> SweepResult
where
    S: Storage,
{
    execute_sweep_while(storage, plan, &|| true).await
}

/// [`execute_sweep`], issuing each batch of deletes only while `held` says
/// the exclusion the plan relies on still stands — an index fence window can
/// lapse. Deletes not issued are recorded as failures, for the next run.
pub async fn execute_sweep_while<S>(
    storage: &S,
    plan: &SweepPlan,
    held: &(dyn Fn() -> bool + Sync),
) -> SweepResult
where
    S: Storage,
{
    use futures::stream::StreamExt;

    // A backlog is the whole reason a sweep runs, so the delete count is the
    // operation's dominant cost and every one of them is a storage round trip
    // taken while the ledger is held out of indexing.
    //
    // These are address deletes, not releases: the plan comes from a storage
    // listing and carries no CID, so nothing here evicts a cached copy. An
    // orphan is a blob no index chain reaches, so no later walk reads the
    // entry it leaves behind.
    let batches: Vec<_> = plan
        .orphans
        .chunks(RELEASE_BATCH)
        .map(|chunk| async move {
            if !held() {
                return chunk
                    .iter()
                    .map(|address| {
                        let lapsed = fluree_db_core::Error::io(
                            "the sweep's index fence window lapsed".to_string(),
                        );
                        (address.clone(), lapsed)
                    })
                    .collect();
            }
            storage.delete_many(chunk).await
        })
        .collect();
    let failed: Vec<Vec<(String, fluree_db_core::Error)>> = futures::stream::iter(batches)
        .buffer_unordered(RELEASE_CONCURRENCY)
        .collect()
        .await;

    let mut result = SweepResult::default();
    for (address, error) in failed.into_iter().flatten() {
        let error = error.to_string();
        tracing::warn!(
            address,
            error,
            "sweep could not release an orphaned artifact"
        );
        result.failures.push((address, error));
    }
    result.reclaimed = plan.orphans.len() - result.failures.len();
    result.failures.sort();

    tracing::info!(
        reclaimed = result.reclaimed,
        failed = result.failures.len(),
        "sweep complete"
    );

    result
}

/// Every address reachable from any branch's index chain.
///
/// Walks each branch's full chain rather than only its retained window: a root
/// past retention is still referenced until the collector truncates it, and
/// treating it as orphaned here would race that decision.
async fn live_addresses(
    backend: &StorageBackend,
    method: &str,
    branches: &[BranchIndexHead],
) -> Result<HashSet<String>> {
    use futures::stream::{StreamExt, TryStreamExt};

    let walks: Vec<_> = branches
        .iter()
        .map(|branch| branch_live_addresses(backend, method, branch))
        .collect();

    futures::stream::iter(walks)
        .buffer_unordered(BRANCH_WALK_CONCURRENCY)
        .try_fold(HashSet::new(), |mut live, addresses| async move {
            live.extend(addresses);
            Ok(live)
        })
        .await
}

/// Every address one branch's index chain reaches.
async fn branch_live_addresses(
    backend: &StorageBackend,
    method: &str,
    branch: &BranchIndexHead,
) -> Result<HashSet<String>> {
    let Some(head) = branch.index_head_id.as_ref() else {
        return Ok(HashSet::new());
    };
    let store = backend.content_store(&branch.namespace);
    let reachable = chain_cas_ids(store.as_ref(), head, &branch.ledger_id).await?;

    let mut addresses = HashSet::new();
    for id in &reachable {
        // An unrecognised codec is fatal rather than skipped: the sweep
        // cannot locate the blob, so it cannot establish that any address
        // is safe to delete.
        let candidates = candidate_addresses(method, &branch.namespace, id);
        if candidates.is_empty() {
            return Err(IndexerError::StorageRead(format!(
                "cannot locate CID {id} (unrecognised codec {}); refusing to sweep",
                id.codec()
            )));
        }
        addresses.extend(candidates);
    }

    Ok(addresses)
}

/// Every CAS id one branch's chain references, from its head back to the
/// oldest root the chain still reaches.
///
/// Accumulates the whole chain into one set rather than expanding each root on
/// its own: consecutive roots share nearly all of their branch manifests, and
/// [`ChainCasIds`] reads each one once instead of once per root. Deduping at
/// the CID level also keeps address derivation to one pass over the distinct
/// refs rather than one per root.
///
/// Reading roots through a cache can carry the walk past a root the collector
/// released, since the cached copy outlives the blob. Expanding such a root
/// fails — its manifests were released with it — and that failure is read as
/// the end of the chain rather than an error, because storage no longer holds
/// the root and an uncached walk would have stopped there too. The head is
/// the exception: a chain that ends before its first root has no live set,
/// and the plan refuses rather than orphan the branch, as an uncached walk
/// does when it cannot read the head.
///
/// The set that results is a superset of the uncached walk's, not a match: a
/// root contributes its direct refs before any manifest is read, so the
/// released root's own leave the accumulator holding refs the uncached walk
/// never saw. Whichever of those blobs still exist stay counted live and wait
/// for a later run, which is the direction that costs a deferral rather than
/// a live artifact. The roots beyond the ending were already unreachable and
/// contribute nothing either way.
async fn chain_cas_ids(
    store: &dyn ContentStore,
    head: &ContentId,
    ledger_id: &str,
) -> Result<HashSet<ContentId>> {
    let mut chain_ids = ChainCasIds::new();
    let mut walk = PrevIndexChainWalk::new(store, head);
    let mut expanded_any = false;

    // One root at a time: only the CIDs outlive each step, so a long chain
    // costs its distinct refs rather than every decoded root at once.
    while let Some(entry) = walk.next_entry().await? {
        if let Err(e) = chain_ids.add_root(store, &entry.root).await {
            // Absence is the whole test, and it is the same one the walk uses
            // to find the end of a chain. A root that *does* exist but cannot
            // be expanded is a different thing: its refs are unreadable rather
            // than gone, and a live set short of them would classify live
            // artifacts as orphans. If existence cannot be established either,
            // treat the root as present and refuse.
            //
            // The head is never an ending, for the same reason
            // `PrevIndexChainWalk::end_of_chain_or_error` refuses it: a chain
            // that ends before its first root leaves the live set holding
            // only the head's direct refs, and every retained root and
            // manifest behind it would be planned as an orphan. `add_root`
            // has already added those direct refs by the time it fails, so
            // the accumulator is not empty here, which is why the test is a
            // flag and not `chain_ids.is_empty()`.
            if expanded_any && !store.has(&entry.root_id).await.unwrap_or(true) {
                tracing::debug!(
                    root_id = %entry.root_id,
                    t = entry.t,
                    ledger_id,
                    "index root released by prior GC outlived its cache entry; chain ends here"
                );
                break;
            }

            return Err(IndexerError::StorageRead(format!(
                "cannot expand index root at t={} for {ledger_id}: {e}; refusing to sweep",
                entry.t
            )));
        }
        chain_ids.insert(entry.root_id);
        if let Some(garbage_id) = entry.garbage_id {
            chain_ids.insert(garbage_id);
        }
        expanded_any = true;
    }

    Ok(chain_ids.into_ids())
}

/// Every address under the swept prefixes that this ledger owns.
///
/// Index artifacts are per-branch, so each branch contributes its own `index/`
/// prefix. Dict blobs are shared across a ledger's branches and live in one
/// namespace, listed once. Files under a `nested` ledger's own prefixes are
/// excluded: ledger names may contain `/`, so `a/main/index/child:main` keeps
/// its commits inside `a:main`'s index directory.
async fn swept_addresses<S>(
    storage: &S,
    method: &str,
    root: &StorageRoot,
    branches: &[BranchIndexHead],
    nested: &[StorageNamespace],
) -> Result<HashSet<String>>
where
    S: Storage,
{
    let mut prefixes = Vec::with_capacity(branches.len() + 1);
    for branch in branches {
        prefixes.push(format!(
            "fluree:{method}://{}/index/",
            branch.namespace.branch_prefix()
        ));
    }
    prefixes.push(format!("fluree:{method}://{}/dicts/", root.shared_prefix()));
    let foreign = nested_prefixes(method, nested);

    let mut scanned = HashSet::new();
    for prefix in &prefixes {
        let listed = storage.list_prefix(prefix).await.map_err(|e| {
            IndexerError::StorageRead(format!("cannot list {prefix}: {e}; refusing to sweep"))
        })?;
        scanned.extend(
            listed
                .into_iter()
                .filter(|addr| !foreign.iter().any(|f| addr.starts_with(f.as_str()))),
        );
    }

    Ok(scanned)
}

/// Address prefixes that `nested` ledgers own: each branch's directory and
/// the ledger's `@shared/` namespace. Not the whole root: a root at the
/// name, for a ledger named `{parent}/{branch}`, is the parent branch's own
/// directory.
///
/// A branch an earlier release let begin with `/` has the prefix
/// `{root}//{branch}`. A backend that keeps keys verbatim lists it that way
/// and a filesystem lists `{root}/{branch}`, so both spellings are owned.
pub fn nested_prefixes(method: &str, nested: &[StorageNamespace]) -> Vec<String> {
    let mut prefixes: Vec<String> = nested
        .iter()
        .flat_map(|namespace| [namespace.branch_prefix(), namespace.shared_prefix()])
        .flat_map(|prefix| {
            let collapsed = prefix
                .split('/')
                .filter(|segment| !segment.is_empty())
                .collect::<Vec<_>>()
                .join("/");
            [collapsed, prefix.to_string()]
        })
        .map(|prefix| format!("fluree:{method}://{prefix}/"))
        .collect();
    prefixes.sort();
    prefixes.dedup();
    prefixes
}

/// Of `namespaces`, the branches of every ledger that keeps storage, those
/// that can nest under `root`: the ones whose root extends `root/`.
pub fn nested_namespaces(
    namespaces: &[StorageNamespace],
    root: &StorageRoot,
) -> Vec<StorageNamespace> {
    let prefix = format!("{root}/");
    let mut nested: Vec<StorageNamespace> = namespaces
        .iter()
        .filter(|namespace| namespace.root().as_str().starts_with(&prefix))
        .cloned()
        .collect();
    nested.sort_by(|a, b| a.branch_prefix().cmp(b.branch_prefix()));
    nested.dedup();
    nested
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend_of<S: Storage + Clone + 'static>(storage: &S) -> StorageBackend {
        StorageBackend::Managed(std::sync::Arc::new(storage.clone()))
    }

    /// `storage` fronted by the disk cache at `cache_dir`, as a remote
    /// storage is assembled.
    fn cached_backend<S: Storage + Clone + 'static>(
        storage: &S,
        cache_dir: &std::path::Path,
    ) -> StorageBackend {
        backend_of(storage).with_disk_cache(cache_dir)
    }
    use crate::gc::test_support::{cid_and_addr_for, minimal_fir6_for};
    use fluree_db_binary_index::BinaryPrevIndexRef;
    use fluree_db_core::content_kind::DictKind;
    use fluree_db_core::prelude::*;
    use fluree_db_core::storage::legacy_dict_address;
    use fluree_db_core::ContentKind;

    const NAME: &str = "mydb";

    fn root(s: &str) -> StorageRoot {
        StorageRoot::parse(s).unwrap()
    }
    const MAIN: &str = "mydb:main";

    fn dict_cid(label: &[u8]) -> ContentId {
        ContentId::new(
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            label,
        )
    }

    /// Write a linked chain of roots `t=1..=len` for one branch, each holding
    /// `dict_branch` as its only CAS reference. Returns the root CIDs.
    async fn write_chain(
        storage: &MemoryStorage,
        ledger_id: &str,
        len: i64,
        dict_branch: &ContentId,
    ) -> Vec<ContentId> {
        let mut roots: Vec<ContentId> = Vec::new();
        for t in 1..=len {
            let prev = roots.last().map(|id: &ContentId| BinaryPrevIndexRef {
                t: t - 1,
                id: id.clone(),
            });
            let (cid, addr) = cid_and_addr_for(
                ledger_id,
                ContentKind::IndexRoot,
                format!("{ledger_id}-root-{t}").as_bytes(),
            );
            let bytes = minimal_fir6_for(ledger_id, t, prev, None, dict_branch.clone());
            storage.write_bytes(&addr, &bytes).await.unwrap();
            roots.push(cid);
        }
        roots
    }

    /// Like [`write_chain`], but each root routes a named graph through a
    /// branch manifest of its own, so expanding a root reads that manifest and
    /// a build superseding one root's manifest leaves the others readable.
    ///
    /// Returns each root's CID paired with the address of the manifest it
    /// routes through.
    async fn write_named_graph_chain(
        storage: &MemoryStorage,
        ledger_id: &str,
        len: i64,
        dict_branch: &ContentId,
    ) -> Vec<(ContentId, String)> {
        let mut chain: Vec<(ContentId, String)> = Vec::new();
        for t in 1..=len {
            // Distinct `g_id` per root, so each manifest is distinct content
            // and lands at an address of its own.
            let manifest = fluree_db_binary_index::format::branch::build_branch_bytes(
                fluree_db_binary_index::RunSortOrder::Spot,
                t as fluree_db_core::GraphId,
                &[],
            );
            let (branch_cid, branch_addr) =
                cid_and_addr_for(ledger_id, ContentKind::IndexBranch, &manifest);
            storage.write_bytes(&branch_addr, &manifest).await.unwrap();

            let prev = chain.last().map(|(id, _)| BinaryPrevIndexRef {
                t: t - 1,
                id: id.clone(),
            });
            let (cid, addr) = cid_and_addr_for(
                ledger_id,
                ContentKind::IndexRoot,
                format!("{ledger_id}-ng-root-{t}").as_bytes(),
            );
            let bytes = crate::gc::test_support::fir6_with_named_graph_for(
                ledger_id,
                t,
                prev,
                None,
                dict_branch.clone(),
                Some(branch_cid),
            );
            storage.write_bytes(&addr, &bytes).await.unwrap();
            chain.push((cid, branch_addr));
        }
        chain
    }

    fn heads(pairs: &[(&str, Option<&ContentId>)]) -> Vec<BranchIndexHead> {
        pairs
            .iter()
            .map(|(ledger_id, head)| BranchIndexHead {
                ledger_id: LedgerId::parse(ledger_id).unwrap(),
                namespace: StorageNamespace::parse_legacy(ledger_id).unwrap(),
                index_head_id: (*head).cloned(),
            })
            .collect()
    }

    /// Ledger names may contain `/`, so `mydb/main/index/child:main` keeps its
    /// commits inside `mydb:main`'s index directory. They belong to that other
    /// ledger and must never be planned as this one's orphans.
    #[tokio::test]
    async fn a_nested_ledgers_files_are_never_orphans() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        let roots = write_chain(&storage, MAIN, 1, &dict).await;

        let child = LedgerId::parse("mydb/main/index/child:main").unwrap();
        let (_, child_commit) = cid_and_addr_for(&child, ContentKind::Commit, b"child commit");
        storage.write_bytes(&child_commit, b"commit").await.unwrap();
        // Its shared dictionaries sit beside its branches, not under them.
        let (_, child_dict) = cid_and_addr_for(
            &child,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"child dict",
        );
        storage.write_bytes(&child_dict, b"dict").await.unwrap();
        for addr in [&child_commit, &child_dict] {
            assert!(
                addr.contains("mydb/main/index/"),
                "fixture must sit under the swept prefix, or this test is vacuous: {addr}"
            );
        }

        let branches = heads(&[(MAIN, roots.last())]);
        let unaware = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        for addr in [&child_commit, &child_dict] {
            assert!(
                unaware.orphans.contains(addr),
                "without ownership the nested ledger's file reads as an orphan: {addr}"
            );
        }

        let namespaces = [
            StorageNamespace::parse_legacy(MAIN).unwrap(),
            StorageNamespace::legacy(&child),
        ];
        let nested = nested_namespaces(&namespaces, &root(NAME));
        assert_eq!(
            nested,
            [StorageNamespace::parse_legacy("mydb/main/index/child:main").unwrap()]
        );
        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &branches,
            &nested,
        )
        .await
        .unwrap();
        for addr in [&child_commit, &child_dict] {
            assert!(
                !plan.orphans.contains(addr),
                "another ledger's file was planned for deletion: {addr}"
            );
        }
    }

    /// A ledger named `mydb/main` owns `mydb/main/{branch}/`, not `mydb/main/`,
    /// which is `mydb:main`'s own directory: excluding the whole name would
    /// keep every orphan the parent branch has.
    #[tokio::test]
    async fn a_nested_ledger_named_like_a_branch_leaves_its_orphans_planned() {
        let storage = MemoryStorage::new();
        let roots = write_chain(&storage, MAIN, 1, &dict_cid(b"live-dict")).await;
        let (_, orphan) = cid_and_addr_for(MAIN, ContentKind::IndexLeaf, b"unreferenced");
        storage.write_bytes(&orphan, b"leaf").await.unwrap();
        let branches = heads(&[(MAIN, roots.last())]);

        let unaware = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        assert!(unaware.orphans.contains(&orphan), "fixture has no orphan");

        let namespaces = [
            StorageNamespace::parse_legacy(MAIN).unwrap(),
            StorageNamespace::parse_legacy("mydb/main:trunk").unwrap(),
        ];
        let nested = nested_namespaces(&namespaces, &root(NAME));
        assert_eq!(
            nested,
            [StorageNamespace::parse_legacy("mydb/main:trunk").unwrap()]
        );
        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &branches,
            &nested,
        )
        .await
        .unwrap();
        assert!(plan.orphans.contains(&orphan), "{:?}", plan.orphans);
    }

    /// Everything an intact chain references stays live, so a healthy ledger
    /// sweeps to nothing.
    #[tokio::test]
    async fn an_intact_chain_yields_no_orphans() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        let roots = write_chain(&storage, MAIN, 3, &dict).await;

        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await
        .unwrap();

        assert!(
            plan.orphans.is_empty(),
            "nothing is orphaned while the chain reaches it: {:?}",
            plan.orphans
        );
        assert_eq!(plan.scanned, 4, "3 roots plus the shared dict");
    }

    /// Fail rather than pass vacuously when nothing was cached.
    ///
    /// With disk caching disabled every read falls through to storage, so the
    /// cached and uncached paths become the same path and a test comparing
    /// them proves nothing.
    fn assert_cache_populated(cache_dir: &std::path::Path) {
        let populated = std::fs::read_dir(cache_dir)
            .map(|entries| entries.count() > 0)
            .unwrap_or(false);
        assert!(
            populated,
            "nothing was cached at {}; disk caching is disabled \
             (FLUREE_DISK_CACHE_BUDGET_BYTES?) and this test would prove nothing",
            cache_dir.display()
        );
    }

    /// A temp cache directory of this test's own, emptied before use so a
    /// previous run's entries cannot decide the outcome.
    fn empty_cache_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fluree-test-sweep-cache-{}-{}-{:?}",
            label,
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Reading roots through the cache does not change what a sweep plans
    /// while every root it walks is still in storage.
    #[tokio::test]
    async fn a_cached_plan_matches_an_uncached_one() {
        // Only remote storage gets a disk cache.
        let storage = MemoryStorage::new().simulating_remote();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        let roots = write_chain(&storage, MAIN, 3, &dict).await;
        let branches = heads(&[(MAIN, roots.last())]);
        let cache_dir = empty_cache_dir("parity");

        let uncached = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        let cached = plan_sweep(
            &storage,
            &cached_backend(&storage, &cache_dir),
            &root(NAME),
            &branches,
            &[],
        )
        .await
        .unwrap();
        assert_cache_populated(&cache_dir);

        assert_eq!(cached.orphans, uncached.orphans);
        assert_eq!(cached.live, uncached.live);
        assert_eq!(cached.scanned, uncached.scanned);
    }

    /// The case the cache introduces: a root whose blob is gone but whose
    /// cached copy remains — a crash between a release and its eviction. The
    /// chain must end there, as it would without the cache, rather than
    /// failing the plan on the manifests that were released with it.
    #[tokio::test]
    async fn a_released_root_ends_the_chain_even_when_its_cache_entry_survives() {
        // Only remote storage gets a disk cache.
        let storage = MemoryStorage::new().simulating_remote();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();

        // Roots that route a named graph, so expanding one reads its branch
        // manifest — the read that fails once the root has been released.
        let chain = write_named_graph_chain(&storage, MAIN, 3, &dict).await;
        let head = chain.last().map(|(cid, _)| cid);
        let branches = heads(&[(MAIN, head)]);
        let cache_dir = empty_cache_dir("released-root");

        // Prime the cache with the whole chain, then retire the oldest root
        // and the manifest it routed through the way the collector does —
        // but *without* evicting either from the cache, which is what a crash
        // between the two leaves behind.
        plan_sweep(
            &storage,
            &cached_backend(&storage, &cache_dir),
            &root(NAME),
            &branches,
            &[],
        )
        .await
        .unwrap();
        assert_cache_populated(&cache_dir);

        let (oldest_root, oldest_manifest_addr) = &chain[0];
        let oldest_addr = candidate_addresses(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            oldest_root,
        )[0]
        .clone();
        storage.delete(&oldest_addr).await.unwrap();
        storage.delete(oldest_manifest_addr).await.unwrap();

        let cached = plan_sweep(
            &storage,
            &cached_backend(&storage, &cache_dir),
            &root(NAME),
            &branches,
            &[],
        )
        .await
        .expect("a released root ends the chain rather than failing the plan");

        // The retained roots are still reachable, so nothing live is claimed.
        for (root, manifest_addr) in &chain[1..] {
            let root_addr = &candidate_addresses(
                "memory",
                &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
                root,
            )[0];
            assert!(
                !cached.orphans.contains(root_addr),
                "a root the chain still reaches must stay live"
            );
            assert!(
                !cached.orphans.contains(manifest_addr),
                "a manifest a live root routes through must stay live"
            );
        }
    }

    /// The same state at the head: its blob and manifest are gone but its
    /// cached copy survives. Ending the chain there would leave the live set
    /// holding only the head's direct refs and plan every retained root and
    /// manifest as an orphan, so the plan must refuse — as it does without
    /// the cache, pinned by `an_unreadable_head_aborts_the_plan`.
    #[tokio::test]
    async fn a_released_head_aborts_the_plan_even_when_its_cache_entry_survives() {
        // Only remote storage gets a disk cache.
        let storage = MemoryStorage::new().simulating_remote();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();

        let chain = write_named_graph_chain(&storage, MAIN, 3, &dict).await;
        let head = chain.last().map(|(cid, _)| cid);
        let branches = heads(&[(MAIN, head)]);
        let cache_dir = empty_cache_dir("released-head");

        plan_sweep(
            &storage,
            &cached_backend(&storage, &cache_dir),
            &root(NAME),
            &branches,
            &[],
        )
        .await
        .unwrap();
        assert_cache_populated(&cache_dir);

        // Release the head and the manifest it routes through, leaving the
        // cache entry behind. Nothing in-process does this under a normal
        // configuration; it is the shape a lifecycle rule, an operator
        // cleanup, or a partial restore leaves.
        let (head_root, head_manifest_addr) = chain.last().unwrap();
        let head_addr = candidate_addresses(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            head_root,
        )[0]
        .clone();
        storage.delete(&head_addr).await.unwrap();
        storage.delete(head_manifest_addr).await.unwrap();

        let result = plan_sweep(
            &storage,
            &cached_backend(&storage, &cache_dir),
            &root(NAME),
            &branches,
            &[],
        )
        .await;

        assert!(
            result.is_err(),
            "a released head must abort the plan rather than orphan every retained root"
        );
    }

    /// A root published with no `prev_index` severs the chain, and everything
    /// older becomes unreachable from any walk. Those roots are exactly what
    /// the collector can no longer see and the sweep exists to reclaim.
    #[tokio::test]
    async fn a_severed_chain_leaves_the_older_roots_orphaned() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        let stranded = write_chain(&storage, MAIN, 3, &dict).await;

        // The reindex shape before the prev-index link was restored.
        let (severed, severed_addr) =
            cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"severed-root");
        storage
            .write_bytes(
                &severed_addr,
                &minimal_fir6_for(MAIN, 4, None, None, dict.clone()),
            )
            .await
            .unwrap();

        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, Some(&severed))]),
            &[],
        )
        .await
        .unwrap();

        for (t, root) in stranded.iter().enumerate() {
            let addr = candidate_addresses(
                "memory",
                &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
                root,
            );
            assert!(
                plan.orphans.contains(&addr[0]),
                "pre-severance root t={} is unreachable and must be reclaimable",
                t + 1
            );
        }
        assert!(
            !plan.orphans.contains(&severed_addr),
            "the live head is never an orphan"
        );
        assert!(
            !plan.orphans.contains(&dict_addr),
            "the dict the live head references is never an orphan"
        );
    }

    /// Dict blobs are shared across a ledger's branches. A dict only the
    /// sibling branch references must survive, which is what makes the
    /// cross-branch union load-bearing rather than a nicety.
    #[tokio::test]
    async fn a_dict_only_a_sibling_branch_references_survives() {
        let storage = MemoryStorage::new();
        let feature = "mydb:feature";

        let main_dict = dict_cid(b"main-dict");
        let feature_dict = dict_cid(b"feature-dict");
        for label in [&b"main-dict"[..], &b"feature-dict"[..]] {
            let (_, addr) = cid_and_addr_for(
                MAIN,
                ContentKind::DictBlob {
                    dict: DictKind::Graphs,
                },
                label,
            );
            storage.write_bytes(&addr, b"dict").await.unwrap();
        }

        let main_roots = write_chain(&storage, MAIN, 1, &main_dict).await;
        let feature_roots = write_chain(&storage, feature, 1, &feature_dict).await;

        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, main_roots.last()), (feature, feature_roots.last())]),
            &[],
        )
        .await
        .unwrap();

        let feature_dict_addr = &candidate_addresses(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            &feature_dict,
        )[0];
        assert!(
            !plan.orphans.contains(feature_dict_addr),
            "a dict the feature branch still references must not be reclaimed"
        );
        assert!(plan.orphans.is_empty(), "nothing else is orphaned either");
    }

    /// The collector defers shared dictionary blobs rather than releasing
    /// them, because it cannot see sibling branches. The sweep is the other
    /// half of that division: a dictionary no branch references is reclaimed
    /// here, so the deferral completes rather than leaking (#1548).
    #[tokio::test]
    async fn a_dictionary_no_branch_references_is_reclaimed() {
        let storage = MemoryStorage::new();
        let live = dict_cid(b"live-dict");
        let (_, live_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&live_addr, b"dict").await.unwrap();

        // Superseded by an earlier build and left behind by the collector.
        let (_, stranded_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"stranded-dict",
        );
        storage.write_bytes(&stranded_addr, b"dict").await.unwrap();

        let roots = write_chain(&storage, MAIN, 2, &live).await;
        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await
        .unwrap();

        assert_eq!(
            plan.orphans,
            vec![stranded_addr.clone()],
            "exactly the unreferenced dictionary is reclaimable"
        );

        execute_sweep(&storage, &plan).await;
        assert!(!storage.exists(&stranded_addr).await.unwrap());
        assert!(
            storage.exists(&live_addr).await.unwrap(),
            "the referenced dictionary survives"
        );
    }

    /// On a ledger predating the `@shared` dict migration a live dict's only
    /// copy sits at the per-branch address, which reads still fall back to.
    /// The sweep must recognise it as the same blob.
    #[tokio::test]
    async fn a_live_dict_at_its_legacy_address_survives() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"legacy-dict");
        let legacy = legacy_dict_address(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            &dict,
        )
        .expect("dict CIDs carry a legacy address");
        // Written only at the pre-migration location.
        storage.write_bytes(&legacy, b"dict").await.unwrap();

        let roots = write_chain(&storage, MAIN, 1, &dict).await;

        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await
        .unwrap();

        assert!(
            plan.orphans.is_empty(),
            "a live dict at its legacy address must not be reclaimed: {:?}",
            plan.orphans
        );
    }

    /// Reclaiming a severed chain's orphans frees exactly those artifacts and
    /// leaves the live head intact, and a second plan then finds nothing —
    /// the property the whole sweep exists to provide.
    #[tokio::test]
    async fn reclaimed_orphans_leave_the_ledger_swept_clean() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        write_chain(&storage, MAIN, 3, &dict).await;

        let (severed, severed_addr) =
            cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"severed-root");
        storage
            .write_bytes(
                &severed_addr,
                &minimal_fir6_for(MAIN, 4, None, None, dict.clone()),
            )
            .await
            .unwrap();

        let branches = heads(&[(MAIN, Some(&severed))]);
        let plan = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        assert_eq!(plan.orphans.len(), 3, "the three stranded roots");

        let result = execute_sweep(&storage, &plan).await;
        assert_eq!(result.reclaimed, 3);
        assert!(result.failures.is_empty(), "{:?}", result.failures);

        assert!(
            storage.exists(&severed_addr).await.unwrap(),
            "the live head survives"
        );
        assert!(
            storage.exists(&dict_addr).await.unwrap(),
            "the dict it references survives"
        );

        let after = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        assert!(
            after.orphans.is_empty(),
            "a swept ledger has nothing left to reclaim: {:?}",
            after.orphans
        );
    }

    /// Deletes are idempotent, so replaying a plan against already-reclaimed
    /// storage neither fails nor double-counts real work.
    #[tokio::test]
    async fn replaying_a_plan_is_safe() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        write_chain(&storage, MAIN, 2, &dict).await;

        let (severed, severed_addr) =
            cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"severed-root");
        storage
            .write_bytes(&severed_addr, &minimal_fir6_for(MAIN, 3, None, None, dict))
            .await
            .unwrap();

        let branches = heads(&[(MAIN, Some(&severed))]);
        let plan = plan_sweep(&storage, &backend_of(&storage), &root(NAME), &branches, &[])
            .await
            .unwrap();
        assert!(!plan.orphans.is_empty());

        execute_sweep(&storage, &plan).await;
        let replay = execute_sweep(&storage, &plan).await;
        assert!(
            replay.failures.is_empty(),
            "replaying must not error: {:?}",
            replay.failures
        );
    }

    /// Storage that reports an address as present but fails to read it — the
    /// shape of a transient backend failure, which `MemoryStorage` alone
    /// cannot produce because `exists` and `read_bytes` consult one map.
    #[derive(Debug, Clone)]
    struct FailsToReadOne {
        inner: MemoryStorage,
        address: String,
    }

    #[async_trait::async_trait]
    impl fluree_db_core::StorageRead for FailsToReadOne {
        fn permits_plaintext_cache(&self) -> bool {
            self.inner.permits_plaintext_cache()
        }

        fn is_remote(&self) -> bool {
            self.inner.is_remote()
        }

        fn encryption_admin(&self) -> Option<std::sync::Arc<dyn fluree_db_core::EncryptionAdmin>> {
            self.inner.encryption_admin()
        }

        async fn read_bytes(&self, address: &str) -> fluree_db_core::Result<Vec<u8>> {
            if address == self.address {
                return Err(fluree_db_core::error::Error::storage("transient failure"));
            }
            self.inner.read_bytes(address).await
        }

        async fn exists(&self, address: &str) -> fluree_db_core::Result<bool> {
            self.inner.exists(address).await
        }

        async fn list_prefix(&self, prefix: &str) -> fluree_db_core::Result<Vec<String>> {
            self.inner.list_prefix(prefix).await
        }
    }

    #[async_trait::async_trait]
    impl fluree_db_core::StorageWrite for FailsToReadOne {
        async fn write_bytes(&self, address: &str, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.write_bytes(address, bytes).await
        }

        async fn delete(&self, address: &str) -> fluree_db_core::Result<()> {
            self.inner.delete(address).await
        }
    }

    #[async_trait::async_trait]
    impl fluree_db_core::ContentAddressedWrite for FailsToReadOne {
        async fn content_write_bytes_with_hash(
            &self,
            kind: ContentKind,
            namespace: &fluree_db_core::StorageNamespace,
            content_hash_hex: &str,
            bytes: &[u8],
        ) -> fluree_db_core::Result<fluree_db_core::ContentWriteResult> {
            self.inner
                .content_write_bytes_with_hash(kind, namespace, content_hash_hex, bytes)
                .await
        }
    }

    impl fluree_db_core::StorageMethod for FailsToReadOne {
        fn storage_method(&self) -> &str {
            self.inner.storage_method()
        }
    }

    /// Storage whose listing separates path segments with `\`, as file
    /// storage on Windows once did, while reads and the index use `/`.
    #[derive(Debug, Clone)]
    struct BackslashListing(MemoryStorage);

    #[async_trait::async_trait]
    impl fluree_db_core::StorageRead for BackslashListing {
        fn permits_plaintext_cache(&self) -> bool {
            self.0.permits_plaintext_cache()
        }

        fn is_remote(&self) -> bool {
            self.0.is_remote()
        }

        fn encryption_admin(&self) -> Option<std::sync::Arc<dyn fluree_db_core::EncryptionAdmin>> {
            self.0.encryption_admin()
        }

        async fn read_bytes(&self, address: &str) -> fluree_db_core::Result<Vec<u8>> {
            self.0.read_bytes(address).await
        }

        async fn exists(&self, address: &str) -> fluree_db_core::Result<bool> {
            self.0.exists(address).await
        }

        async fn list_prefix(&self, prefix: &str) -> fluree_db_core::Result<Vec<String>> {
            Ok(self
                .0
                .list_prefix(prefix)
                .await?
                .into_iter()
                .map(|address| match address.split_once("://") {
                    Some((scheme, path)) => format!("{scheme}://{}", path.replace('/', "\\")),
                    None => address,
                })
                .collect())
        }
    }

    #[async_trait::async_trait]
    impl fluree_db_core::StorageWrite for BackslashListing {
        async fn write_bytes(&self, address: &str, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.0.write_bytes(address, bytes).await
        }

        async fn delete(&self, address: &str) -> fluree_db_core::Result<()> {
            self.0.delete(address).await
        }
    }

    #[async_trait::async_trait]
    impl fluree_db_core::ContentAddressedWrite for BackslashListing {
        async fn content_write_bytes_with_hash(
            &self,
            kind: ContentKind,
            namespace: &StorageNamespace,
            content_hash_hex: &str,
            bytes: &[u8],
        ) -> fluree_db_core::Result<fluree_db_core::ContentWriteResult> {
            self.0
                .content_write_bytes_with_hash(kind, namespace, content_hash_hex, bytes)
                .await
        }
    }

    impl fluree_db_core::StorageMethod for BackslashListing {
        fn storage_method(&self) -> &str {
            self.0.storage_method()
        }
    }

    /// A listing that names files in another form than the index does
    /// matches no live address. Planned anyway, every file would be an
    /// orphan, the current index's included, so the plan refuses.
    #[tokio::test]
    async fn a_listing_in_another_address_form_aborts_the_plan() {
        let inner = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let roots = write_chain(&inner, MAIN, 2, &dict).await;

        let backend = backend_of(&inner);
        let result = plan_sweep(
            &BackslashListing(inner),
            &backend,
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await;

        assert!(
            result.is_err(),
            "a listing the live set cannot match must not plan: {:?}",
            result.map(|plan| plan.orphans)
        );
    }

    /// A root that still exists but cannot be read is not a chain ending. If
    /// the walk stopped there, the live set would be short by every root
    /// beyond it, and the difference would be reported as orphans and deleted.
    #[tokio::test]
    async fn a_root_that_exists_but_fails_to_read_aborts_the_plan() {
        let inner = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let roots = write_chain(&inner, MAIN, 3, &dict).await;

        let storage = FailsToReadOne {
            address: candidate_addresses(
                "memory",
                &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
                &roots[1],
            )[0]
            .clone(),
            inner,
        };

        let result = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await;

        assert!(
            result.is_err(),
            "a readable-but-failing root must abort, not truncate the live set"
        );
    }

    /// A prior GC truncates the chain from the oldest end, leaving the
    /// retained boundary's `prev_index` pointing at a root that no longer
    /// exists. That is the normal steady state of any collected ledger, so the
    /// walk must end there rather than fail — otherwise a sweep could never
    /// run on the ledgers it exists for.
    #[tokio::test]
    async fn a_chain_truncated_by_prior_gc_still_plans() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let (_, dict_addr) = cid_and_addr_for(
            MAIN,
            ContentKind::DictBlob {
                dict: DictKind::Graphs,
            },
            b"live-dict",
        );
        storage.write_bytes(&dict_addr, b"dict").await.unwrap();
        let roots = write_chain(&storage, MAIN, 3, &dict).await;

        // Simulate a prior GC having released the oldest root.
        let oldest = candidate_addresses(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            &roots[0],
        );
        storage.delete(&oldest[0]).await.unwrap();

        let plan = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await
        .expect("a collected chain still plans");

        assert!(
            !plan.orphans.contains(
                &candidate_addresses(
                    "memory",
                    &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
                    &roots[1]
                )[0]
            ),
            "roots still reachable above the truncation stay live"
        );
        assert!(
            !plan.orphans.contains(&dict_addr),
            "the dictionary the chain references stays live"
        );
    }

    /// A root that exists but cannot be decoded is not a chain ending. Ending
    /// there would shorten the live set, and every artifact beyond it would be
    /// reported as an orphan and deleted.
    #[tokio::test]
    async fn an_unreadable_mid_chain_root_aborts_the_plan() {
        let storage = MemoryStorage::new();
        let dict = dict_cid(b"live-dict");
        let roots = write_chain(&storage, MAIN, 3, &dict).await;

        // Corrupt the middle root in place: still present, no longer decodable.
        let middle = candidate_addresses(
            "memory",
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
            &roots[1],
        );
        storage
            .write_bytes(&middle[0], b"not a FIR6 root")
            .await
            .unwrap();

        let result = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, roots.last())]),
            &[],
        )
        .await;

        assert!(
            result.is_err(),
            "planning must fail rather than treat the roots beyond it as orphaned"
        );
    }

    /// An incomplete live set would classify live artifacts as orphans, so a
    /// root that cannot be read aborts planning rather than degrading.
    #[tokio::test]
    async fn an_unreadable_head_aborts_the_plan() {
        let storage = MemoryStorage::new();
        let (missing, _) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"never-written");

        let result = plan_sweep(
            &storage,
            &backend_of(&storage),
            &root(NAME),
            &heads(&[(MAIN, Some(&missing))]),
            &[],
        )
        .await;

        assert!(
            result.is_err(),
            "planning must fail rather than report every artifact as orphaned"
        );
    }
}
