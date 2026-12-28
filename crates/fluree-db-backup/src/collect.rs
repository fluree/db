//! Expiring checkpoints and collecting what no retained checkpoint needs.
//!
//! Collection runs only while no other job is registered, and no backup or
//! restore starts while it is registered, so nothing comes to rely on an
//! object between its mark and its deletion.
//!
//! What it removes:
//! - every object and seal of a ledger folder that no retained checkpoint
//!   names;
//! - in folders still named, index and reasoning artifacts no retained
//!   checkpoint's covered index reaches, seal first, and expiry schedules
//!   no retained checkpoint names;
//! - retention registration chunks no retained checkpoint names;
//! - expired and unpublished checkpoints' files, files of jobs no longer
//!   registered, and superseded lists of missing transactions and of
//!   erasure records;
//! - what was permanently erased ([`crate::purge`]), and in the folders an
//!   erasure reached, every index and expiry schedule no retained checkpoint
//!   needs, such as those of a backup that was given up.
//!
//! Commit history in a folder still named is kept, including commits a
//! rebase left behind, but for a ledger a permanent erasure reached: of
//! that, only what a retained checkpoint reaches ([`crate::unreached`]).
//!
//! What collection cannot read it keeps: everything beneath an index a
//! retained checkpoint covers but collection cannot walk, or may cover but
//! whose manifest cannot be read, and everything at all when a retained
//! checkpoint's file cannot be read or is not the file published. Of a
//! ledger's history it keeps all when a commit a checkpoint reaches cannot
//! be read, and looks again at the next collection. A
//! damaged index never stops a collection, so it never stands in the way of
//! a restore.

use fluree_db_api::retention::erasure::records::ErasureRecords;
use fluree_db_binary_index::{ChainCasIds, IndexRoot};
use fluree_db_consensus::raft::checkpoint::NameServiceCheckpoint;
use fluree_db_core::reasoning_index::HeadPointer;
use fluree_db_core::{ContentId, ContentStore, StorageNamespace};
use futures::stream::{self, StreamExt, TryStreamExt};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::copy::ChainStore;
use crate::erasures::{self, Erasures};
use crate::known::Known;
use crate::plan::{plan, BranchPlan, Plan};
use crate::purge;
use crate::repo::{
    checkpoint_file_key, ErasureState, Job, JobKind, LeaseKeeper, Manifest, Published, RepoState,
    Repository, CHECKPOINTS, ERASURES, JOBS, MISSING, OBJECTS, SEALS,
};
use crate::store::{Area, ObjectStore};
use crate::{now_ms, unreached, Error, Result};

/// Checkpoints read at once.
const CHECKPOINTS_READ: usize = 8;

/// Indexes walked at once.
const WALKS: usize = 16;

/// Folders listed at once.
const LISTS: usize = 16;

/// Objects deleted between two looks at the lease: one request of an S3
/// store.
const DELETES: usize = 1000;

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectReport {
    pub objects_deleted: u64,
    pub seals_deleted: u64,
    pub checkpoints_removed: Vec<String>,
    /// Permanently erased commits whose originals no checkpoint holds any
    /// more, and which this collection looked for.
    pub erased_commits: usize,
    /// What a retained checkpoint names that collection could not read;
    /// what it might reach was kept.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<String>,
}

/// Remove checkpoints past the policy's window from the published list.
///
/// A checkpoint is the restore point for every moment until the next one
/// was captured, however long backups found nothing new to publish, so it
/// expires once that next capture is older than the window. The newest and
/// pinned checkpoints stay. Returns the ids removed.
pub(crate) async fn expire(repo: &Repository) -> Result<Vec<String>> {
    repo.update(|state| {
        let Some(days) = state.policy.keep_days else {
            return Ok(Vec::new());
        };
        let cutoff = now_ms() - i64::from(days) * 24 * 60 * 60 * 1000;
        let pinned: HashSet<&str> = state.pins.iter().map(|p| p.checkpoint.as_str()).collect();
        let mut gone = Vec::new();
        let mut kept = Vec::new();
        for (i, c) in state.checkpoints.iter().enumerate() {
            let replaced_at = state.checkpoints.get(i + 1).map(|n| n.captured_at_ms);
            if replaced_at.is_some_and(|t| t < cutoff) && !pinned.contains(c.id.as_str()) {
                gone.push(c.clone());
            } else {
                kept.push(c.clone());
            }
        }
        let ids = gone.iter().map(|c: &Published| c.id.clone()).collect();
        state.checkpoints = kept;
        state.expired.extend(gone);
        Ok(ids)
    })
    .await
}

/// Finish a collection whose run stopped, before anything else uses the
/// repository.
pub(crate) async fn finish_abandoned(repo: &Repository, holder: &str) -> Result<()> {
    let state = repo.state().await?;
    let now = now_ms();
    if state
        .jobs
        .iter()
        .any(|j| j.kind == JobKind::Collect && !j.lease_live(now))
    {
        collect(repo, holder).await?;
    }
    Ok(())
}

/// Collect, when something expired or was erased, and no other job is
/// registered.
pub(crate) async fn collect(repo: &Repository, holder: &str) -> Result<Option<CollectReport>> {
    let claimed = repo
        .claim_job(JobKind::Collect, holder, |state, now| {
            let erased = state.erasures.as_ref().is_some_and(ErasureState::unpurged);
            if state.expired.is_empty() && !erased {
                return Err(Error::Busy("nothing expired".to_string()));
            }
            let holds =
                |j: &Job| j.kind != JobKind::Collect && (j.kind.resumes() || j.lease_live(now));
            if state.jobs.iter().any(holds) {
                return Err(Error::Busy("another job is registered".to_string()));
            }
            Ok(())
        })
        .await;
    let job = match claimed {
        Ok((job, _)) => job,
        Err(Error::Busy(why)) => {
            tracing::info!(%why, "not collecting");
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    let lease = LeaseKeeper::start(repo.clone(), job.clone());
    let state = repo
        .update(|state| {
            // What is left of them stopped: one that wakes finds it lost.
            state.jobs.retain(|j| j.kind.resumes());
            Ok(state.clone())
        })
        .await?;
    let Swept {
        report,
        expired,
        purged,
    } = sweep(repo, &state, &lease).await?;
    repo.update(|state| {
        if !state
            .jobs
            .iter()
            .any(|j| j.id == job.id && j.holder == job.holder)
        {
            return Err(Error::LeaseLost(job.id.clone()));
        }
        state.expired.retain(|c| !expired.contains(&c.id));
        if let (Some(erasures), Some(purged)) = (&mut state.erasures, &purged) {
            erasures.purged.clone_from(purged);
        }
        state.jobs.retain(|j| j.id != job.id);
        Ok(())
    })
    .await?;
    Ok(report)
}

/// What the retained checkpoints need.
#[derive(Default)]
struct Marks {
    roots: BTreeSet<String>,
    /// Address digests of index and reasoning artifacts, and of expiry
    /// schedules.
    digests: HashSet<String>,
    chunks: HashSet<String>,
    /// The swept prefixes of a branch with an index collection could not
    /// walk.
    kept_prefixes: BTreeSet<String>,
    /// A retained checkpoint could not be read, so what it names is
    /// unknown.
    keep_all: bool,
    unreadable: Vec<String>,
    /// The swept prefixes of the branches an erasure reached.
    erased_prefixes: BTreeSet<String>,
}

/// The prefixes a branch's index and reasoning artifacts, and its expiry
/// schedules, are swept from.
pub(crate) fn derived_prefixes(branch: &BranchPlan) -> impl Iterator<Item = String> + '_ {
    let reasoning = branch.reasoning.iter();
    let reasoning = reasoning.map(|(id, _)| branch.chain[0].reasoning_index(id));
    let folders = branch.chain.iter().cloned().chain(reasoning);
    folders.flat_map(|ns| swept_prefixes(&ns))
}

impl Marks {
    /// Keep every index and reasoning artifact `branch` could reach.
    fn keep_indexes(&mut self, branch: &BranchPlan, why: String) {
        self.unreadable.push(why);
        self.kept_prefixes.extend(derived_prefixes(branch));
    }

    /// The store keys of what `area` holds under each prefix and nothing
    /// needs.
    async fn dead(&self, area: &Area, swept: &[(String, Dead)]) -> Result<Vec<String>> {
        let mut dead: Vec<String> = stream::iter(swept.to_vec())
            .map(|(prefix, dead)| async move {
                let mut keys = area.list(&prefix).await?;
                keys.retain(|key| match dead {
                    Dead::Folder => !in_kept_folder(key, &prefix, &self.roots),
                    Dead::Unmarked => !self.digests.contains(stem(key)),
                    Dead::Chunk => !self.chunks.contains(stem(key)),
                });
                Ok::<_, Error>(keys.iter().map(|key| area.key(key)).collect::<Vec<_>>())
            })
            .buffer_unordered(LISTS)
            .try_concat()
            .await?;
        // One prefix may lie within another.
        dead.sort_unstable();
        dead.dedup();
        Ok(dead)
    }
}

/// Which of the keys under a prefix nothing needs.
#[derive(Clone, Copy)]
enum Dead {
    /// All but those in another folder still named.
    Folder,
    /// Index and reasoning artifacts no covered index reaches, and expiry
    /// schedules no checkpoint names.
    Unmarked,
    /// Retention registration chunks no checkpoint names.
    Chunk,
}

/// The prefixes collection sweeps index and reasoning artifacts, and expiry
/// schedules, from in a namespace whose folder is still named.
fn swept_prefixes(ns: &StorageNamespace) -> [String; 4] {
    [
        format!("{}/index/", ns.branch_prefix()),
        format!("{}/@reasoning/", ns.branch_prefix()),
        format!("{}/retention/", ns.branch_prefix()),
        format!("{}/dicts/", ns.shared_prefix()),
    ]
}

/// Whether `e` says something about the object read rather than the store.
fn unreadable(e: &Error) -> bool {
    !matches!(e, Error::Store(_))
}

/// A checkpoint's plan, from its file once the file is the one published.
async fn load_plan(repo: &Repository, published: &Published) -> Result<Plan> {
    let bytes = repo
        .checkpoint_file(&published.id, &published.digest)
        .await?;
    let checkpoint = NameServiceCheckpoint::from_json(&bytes).map_err(|e| Error::Corrupt {
        key: checkpoint_file_key(&published.id),
        message: e.to_string(),
    })?;
    plan(&checkpoint)
}

/// An index a retained checkpoint covers.
struct Covered {
    /// Its root, or its generation's manifest.
    head: ContentId,
    /// A reasoning index's id and head.
    reasoning: Option<(String, HeadPointer)>,
    branch: BranchPlan,
    checkpoint: String,
}

impl Covered {
    /// The digests of every object of the index.
    async fn walk(&self, objects: &Area) -> Result<HashSet<String>> {
        let mut chain = self.branch.chain.clone();
        match &self.reasoning {
            None => mark_index(&ChainStore::new(objects.clone(), chain), &self.head).await,
            Some((index_id, head)) => {
                chain.insert(0, self.branch.chain[0].reasoning_index(index_id));
                mark_reasoning(&ChainStore::new(objects.clone(), chain), head).await
            }
        }
    }

    fn describe(&self) -> String {
        let which = match &self.reasoning {
            None => format!("index {}", self.head),
            Some((index_id, _)) => format!("reasoning index {index_id}"),
        };
        format!(
            "checkpoint {}, {}: {which}",
            self.checkpoint, self.branch.key
        )
    }
}

/// A checkpoint as a collection reads it, or why a part of it cannot be
/// read.
pub(crate) struct Loaded {
    pub published: Published,
    pub plan: std::result::Result<Plan, String>,
    pub manifest: std::result::Result<Manifest, String>,
}

async fn load(repo: &Repository, checkpoints: &[Published]) -> Result<Vec<Loaded>> {
    let loaded = stream::iter(checkpoints.to_vec()).map(|published| async move {
        let mut plan = readable(load_plan(repo, &published).await)?;
        let manifest = readable(repo.manifest(&published).await)?;
        if let (Ok(plan), Ok(manifest)) = (&mut plan, &manifest) {
            plan.recall(&manifest.purged);
        }
        Ok(Loaded {
            published,
            plan,
            manifest,
        })
    });
    loaded.buffered(CHECKPOINTS_READ).try_collect().await
}

/// `read`, but for a failure of the store.
fn readable<T>(read: Result<T>) -> Result<std::result::Result<T, String>> {
    match read {
        Ok(read) => Ok(Ok(read)),
        Err(e) if unreadable(&e) => Ok(Err(e.to_string())),
        Err(e) => Err(e),
    }
}

/// What `checkpoints` need, but for the indexes that were deleted for the
/// erasures in `settled`, or that are to be, when those are `fresh`.
async fn mark(
    repo: &Repository,
    checkpoints: &[Loaded],
    settled: &Erasures,
    fresh: bool,
) -> Result<Marks> {
    let mut marks = Marks::default();
    // Checkpoints share most indexes. One is walked once for each folder
    // it is looked up from.
    let mut indexes: HashMap<(ContentId, String), Covered> = HashMap::new();
    for Loaded {
        published,
        plan,
        manifest,
    } in checkpoints
    {
        let id = &published.id;
        let plan = match plan {
            Ok(plan) => plan,
            Err(e) => {
                marks.keep_all = true;
                marks.unreadable.push(format!("checkpoint {id}: {e}"));
                continue;
            }
        };
        for branch in &plan.branches {
            for ns in &branch.chain {
                marks.roots.insert(ns.root().to_string());
            }
            if let Some(retention) = &branch.retention {
                marks.chunks.extend(retention.chunks.iter().cloned());
            }
            if fresh && settled.reaching(branch).next().is_some() {
                marks.erased_prefixes.extend(derived_prefixes(branch));
            }
            if settled.taints(plan, branch) {
                continue;
            }
            let schedule = branch.retention.as_ref().and_then(|r| r.schedule.as_ref());
            marks
                .digests
                .extend(schedule.map(ContentId::address_digest));
            let coverage = match manifest {
                Ok(manifest) => manifest.coverage(branch),
                Err(why) => Err(why.clone()),
            };
            let coverage = match coverage {
                Ok(coverage) => coverage,
                Err(why) => {
                    marks.keep_indexes(branch, format!("checkpoint {id}, {}: {why}", branch.key));
                    continue;
                }
            };
            let index = branch.index.as_ref().filter(|_| coverage.index);
            let index = index.map(|(root, _)| (root, None));
            let reasoning = branch
                .reasoning
                .iter()
                .filter(|(index_id, _)| coverage.reasoning.contains(index_id))
                .map(|(index_id, head)| (&head.manifest, Some((index_id.clone(), head.clone()))));
            for (head, reasoning) in index.into_iter().chain(reasoning) {
                let folder = branch.chain[0].branch_prefix().to_string();
                indexes
                    .entry((head.clone(), folder))
                    .or_insert_with(|| Covered {
                        head: head.clone(),
                        reasoning,
                        branch: branch.clone(),
                        checkpoint: id.clone(),
                    });
            }
        }
    }

    let objects = Area::new(Arc::clone(repo.store()), OBJECTS);
    let objects = &objects;
    let mut walked = stream::iter(indexes.into_values())
        .map(|index| async move {
            let digests = index.walk(objects).await;
            (index, digests)
        })
        .buffer_unordered(WALKS);
    while let Some((index, digests)) = walked.next().await {
        match digests {
            Ok(digests) => marks.digests.extend(digests),
            Err(e) => marks.keep_indexes(&index.branch, format!("{}: {e}", index.describe())),
        }
    }
    Ok(marks)
}

fn corrupt(what: impl std::fmt::Display, e: impl std::fmt::Display) -> Error {
    Error::Corrupt {
        key: what.to_string(),
        message: e.to_string(),
    }
}

async fn mark_index(store: &ChainStore, root_id: &ContentId) -> Result<HashSet<String>> {
    let bytes = store.get(root_id).await.map_err(|e| corrupt(root_id, e))?;
    let root = IndexRoot::decode(&bytes).map_err(|e| corrupt(root_id, e))?;
    let mut ids = ChainCasIds::new();
    ids.add_root(store, &root)
        .await
        .map_err(|e| corrupt(root_id, e))?;
    let mut digests: HashSet<String> = ids
        .into_ids()
        .iter()
        .map(ContentId::address_digest)
        .collect();
    digests.insert(root_id.address_digest());
    Ok(digests)
}

async fn mark_reasoning(store: &ChainStore, head: &HeadPointer) -> Result<HashSet<String>> {
    use fluree_db_indexer::gc::reasoning_indexes::{generation_reach, index_generations};
    let generation = index_generations(store, &head.manifest)
        .await
        .map_err(|e| corrupt(&head.manifest, e))?
        .into_iter()
        .next()
        .ok_or_else(|| corrupt(&head.manifest, "no generation"))?;
    let reach = generation_reach(store, &generation)
        .await
        .map_err(|e| corrupt(&head.manifest, e))?;
    let mut digests: HashSet<String> = reach.iter().map(ContentId::address_digest).collect();
    digests.insert(head.manifest.address_digest());
    Ok(digests)
}

/// The name of an object without its folder and extension: the address
/// digest for content-addressed objects.
pub(crate) fn stem(key: &str) -> &str {
    let name = key.rsplit_once('/').map_or(key, |(_, name)| name);
    name.split_once('.').map_or(name, |(stem, _)| stem)
}

/// Whether `key`, listed under a folder's `prefix`, belongs to a kept
/// folder nested in it (a ledger named `a/b` beside one named `a`).
pub(crate) fn in_kept_folder(key: &str, prefix: &str, kept: &BTreeSet<String>) -> bool {
    kept.iter().any(|other| {
        other.starts_with(prefix)
            && key
                .strip_prefix(other.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// What a sweep came to.
#[derive(Debug, Default)]
struct Swept {
    /// `None` when there was nothing to do yet: the deployment has not
    /// purged what the repository is to delete.
    report: Option<CollectReport>,
    /// The expired checkpoints it looked at. The others stay listed for a
    /// later collection.
    expired: HashSet<String>,
    /// What [`ErasureState::purged`] is to be, when that changes.
    purged: Option<Option<String>>,
}

/// Delete what no retained checkpoint needs, and what was erased.
async fn sweep(repo: &Repository, state: &RepoState, lease: &LeaseKeeper) -> Result<Swept> {
    let store = repo.store();
    let objects = Area::new(Arc::clone(store), OBJECTS);
    let seals = Area::new(Arc::clone(store), SEALS);
    // A pinned checkpoint never expires, so the state lists it too.
    let retained = load(repo, &state.checkpoints).await?;
    let plans: Vec<&Plan> = retained
        .iter()
        .filter_map(|loaded| loaded.plan.as_ref().ok())
        .collect();
    let readable = plans.len() == retained.len();
    let known = match &state.erasures {
        Some(erasures) if erasures.commits > 0 => {
            let known = Known::read(repo).await;
            known.map_err(erasures::failure)?.records
        }
        _ => ErasureRecords::default(),
    };
    let expired = load(repo, &state.expired).await?;
    let unpurged = state.erasures.as_ref().filter(|e| e.unpurged());
    let purge = match unpurged {
        Some(erasures) if readable => {
            let expired = expired.iter().filter_map(|gone| gone.plan.as_ref().ok());
            let expired: Vec<&Plan> = expired.collect();
            let done = erasures.purged.as_deref();
            let purge = purge::prepare(repo, &known, &plans, &expired, done).await;
            purge.map_err(erasures::failure)?
        }
        _ => None,
    };
    let fresh = purge.as_ref().is_some_and(|purge| purge.fresh);
    if !fresh && expired.is_empty() && readable {
        let report = purge.map(|purge| CollectReport {
            unreadable: purge.unverified,
            ..CollectReport::default()
        });
        return Ok(Swept {
            report,
            ..Swept::default()
        });
    }
    let known = Erasures::new(known);
    let none = Erasures::default();
    // The erasures whose originals and older indexes are gone, or go now.
    let settled = match &purge {
        Some(purge) => &purge.erasures,
        None if unpurged.is_none() => &known,
        None => &none,
    };
    let marks = mark(repo, &retained, settled, fresh).await?;
    let mut report = CollectReport {
        unreadable: marks.unreadable.clone(),
        ..CollectReport::default()
    };
    if marks.keep_all {
        tracing::warn!(unreadable = ?report.unreadable, "collection deleted nothing");
        return Ok(Swept {
            report: Some(report),
            ..Swept::default()
        });
    }
    let mut doomed = Vec::new();
    if let Some(purge) = &purge {
        report.unreadable.extend(purge.unverified.iter().cloned());
        report.erased_commits = purge.placed.len();
        purge.record(repo).await?;
        doomed.extend(purge.doomed.iter().map(|key| objects.key(key)));
    }

    let mut roots = unreached::left_behind(
        &unreached::erased_roots(&known, &marks.roots),
        &retained,
        &expired,
    );
    if fresh {
        roots.extend(unreached::erased_roots(settled, &marks.roots));
    }
    let mut dead_seals = Vec::new();
    let mut looked = true;
    for root in &roots {
        let kept = &marks.roots;
        let found = unreached::find(&objects, &seals, root, kept, &plans, &known, settled).await;
        match found.map_err(erasures::failure)? {
            Ok(unreached) => {
                dead_seals.extend(unreached.seals.iter().map(|key| seals.key(key)));
                doomed.extend(unreached.objects.iter().map(|key| objects.key(key)));
            }
            Err(why) => {
                report.unreadable.push(why);
                looked = false;
            }
        }
    }
    let purged = if !looked {
        // Named no longer, they are looked at again by the next collection.
        Some(None)
    } else if fresh && marks.erased_prefixes.is_disjoint(&marks.kept_prefixes) {
        purge.as_ref().map(|purge| purge.name.clone())
    } else {
        None
    };

    // Folders the expired checkpoints named.
    let mut folders: BTreeSet<String> = BTreeSet::new();
    let mut prefixes: BTreeSet<String> = marks.erased_prefixes.clone();
    for gone in &expired {
        let plan = match &gone.plan {
            Ok(plan) => plan,
            Err(e) => {
                let id = &gone.published.id;
                report
                    .unreadable
                    .push(format!("expired checkpoint {id}: {e}"));
                continue;
            }
        };
        for branch in &plan.branches {
            let reasoning = branch
                .reasoning
                .iter()
                .map(|(index_id, _)| branch.chain[0].reasoning_index(index_id));
            for ns in branch.chain.iter().cloned().chain(reasoning) {
                if marks.roots.contains(&ns.root().to_string()) {
                    prefixes.extend(swept_prefixes(&ns));
                } else {
                    folders.insert(ns.root().to_string());
                }
            }
        }
    }

    let mut swept: Vec<(String, Dead)> = Vec::new();
    swept.extend(
        folders
            .iter()
            .map(|root| (format!("{root}/"), Dead::Folder)),
    );
    let prefixes = prefixes.difference(&marks.kept_prefixes);
    swept.extend(prefixes.map(|prefix| (prefix.clone(), Dead::Unmarked)));
    let chunks = fluree_db_api::retention::registry::OBJECTS_DIR;
    swept.push((format!("{chunks}/"), Dead::Chunk));
    // Seals first: one says that all beneath its object is there.
    dead_seals.extend(marks.dead(&seals, &swept).await?);
    doomed.extend(marks.dead(&objects, &swept).await?);
    for keys in [&mut dead_seals, &mut doomed] {
        keys.sort_unstable();
        keys.dedup();
    }
    report.seals_deleted = delete(store, lease, dead_seals).await?;
    report.objects_deleted = delete(store, lease, doomed).await?;

    let published: HashSet<&str> = state
        .checkpoints
        .iter()
        .map(|c| c.id.as_str())
        .chain(state.pins.iter().map(|p| p.checkpoint.as_str()))
        .collect();
    let mut removed = BTreeSet::new();
    let mut files = store.list(CHECKPOINTS).await?;
    files.retain(|key| {
        let id = key
            .strip_prefix(CHECKPOINTS)
            .and_then(|rest| rest.split_once('/'))
            .map(|(id, _)| id);
        match id {
            Some(id) if !published.contains(id) => {
                removed.insert(id.to_string());
                true
            }
            _ => false,
        }
    });
    report.checkpoints_removed = removed.into_iter().collect();

    let registered: HashSet<&str> = state.jobs.iter().map(|j| j.id.as_str()).collect();
    let mut records = store.list(JOBS).await?;
    records.retain(|key| {
        key.strip_prefix(JOBS).is_some_and(|rest| {
            let id = rest
                .split_once('/')
                .map_or_else(|| rest.trim_end_matches(".json"), |(id, _)| id);
            !registered.contains(id)
        })
    });
    files.extend(records);
    let mut lists = store.list(ERASURES).await?;
    lists.retain(|key| state.erasure_list() != Some(stem(key)));
    files.extend(lists);
    let mut lists = store.list(MISSING).await?;
    lists.retain(|key| state.missing_transactions.as_deref() != Some(stem(key)));
    files.extend(lists);
    delete(store, lease, files).await?;
    Ok(Swept {
        report: Some(report),
        expired: state.expired.iter().map(|c| c.id.clone()).collect(),
        purged,
    })
}

/// Delete `keys`, confirming the lease before each request's worth.
/// Returns how many there were.
async fn delete(
    store: &Arc<dyn ObjectStore>,
    lease: &LeaseKeeper,
    keys: Vec<String>,
) -> Result<u64> {
    for batch in keys.chunks(DELETES) {
        lease.confirm().await?;
        store.delete_all(batch).await?;
    }
    Ok(keys.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::{Pin, Policy, Source};
    use crate::store::tests::memory;

    const DAY: i64 = 24 * 60 * 60 * 1000;

    fn published(id: &str, captured_at_ms: i64) -> Published {
        Published {
            id: id.to_string(),
            source: Source::Raft { term: 1, index: 1 },
            digest: id.to_string(),
            manifest: id.to_string(),
            captured_at_ms,
            published_at_ms: captured_at_ms,
        }
    }

    #[tokio::test]
    async fn a_checkpoint_expires_once_the_one_after_it_leaves_the_window() {
        let repo = Repository::init(memory(), Policy { keep_days: Some(7) })
            .await
            .unwrap();
        let now = now_ms();
        repo.update(|state| {
            state.checkpoints = vec![
                published("x", now - 40 * DAY),
                published("y", now - 30 * DAY),
                // Unchanged for 19 days, until a drop changed the deployment.
                published("a", now - 19 * DAY),
                published("b", now - 1000),
            ];
            state.pins.push(Pin {
                job: "j".to_string(),
                checkpoint: "y".to_string(),
            });
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(expire(&repo).await.unwrap(), ["x"]);
        let kept: Vec<String> = repo
            .state()
            .await
            .unwrap()
            .checkpoints
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(
            kept,
            ["y", "a", "b"],
            "a still restores the moment before b"
        );
    }

    #[tokio::test]
    async fn a_sync_that_stopped_holds_up_no_collection_and_writes_nothing_after() {
        let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
            .await
            .unwrap();
        let admit = |_: &RepoState, _: i64| Ok(());
        let (sync, _) = repo.claim_job(JobKind::Sync, "run-a", admit).await.unwrap();
        let sync = LeaseKeeper::start(repo.clone(), sync);
        repo.update(|state| {
            state.expired.push(published("gone", 0));
            Ok(())
        })
        .await
        .unwrap();
        assert!(collect(&repo, "run-b").await.unwrap().is_none(), "it runs");
        repo.update(|state| {
            state.jobs[0].lease_until_ms = 0;
            Ok(())
        })
        .await
        .unwrap();
        assert!(collect(&repo, "run-b").await.unwrap().is_some());
        sync.forget_confirmation();
        let written = sync.confirm().await;
        assert!(matches!(written, Err(Error::LeaseLost(_))), "{written:?}");
        assert!(repo.state().await.unwrap().jobs.is_empty());
    }

    #[tokio::test]
    async fn a_collection_whose_job_was_taken_over_deletes_nothing() {
        let repo = Repository::init(memory(), Policy { keep_days: Some(0) })
            .await
            .unwrap();
        let leftovers = ["checkpoints/gone/manifest.json", "jobs/old.json"];
        for key in leftovers {
            repo.store().put(key, b"{}").await.unwrap();
        }
        let admit = |_: &RepoState, _: i64| Ok(());
        let (stale, _) = repo
            .claim_job(JobKind::Collect, "run-a", admit)
            .await
            .unwrap();
        let stale = LeaseKeeper::start(repo.clone(), stale);
        repo.update(|state| {
            state.expired.push(published("gone", 0));
            state.jobs[0].lease_until_ms = 0;
            Ok(())
        })
        .await
        .unwrap();
        let (current, _) = repo
            .claim_job(JobKind::Collect, "run-b", admit)
            .await
            .unwrap();
        let state = repo.state().await.unwrap();

        stale.forget_confirmation();
        let swept = sweep(&repo, &state, &stale).await;
        assert!(matches!(swept, Err(Error::LeaseLost(_))), "{swept:?}");
        for key in leftovers {
            assert!(repo.store().exists(key).await.unwrap(), "{key}");
        }

        let current = LeaseKeeper::start(repo.clone(), current);
        sweep(&repo, &state, &current).await.unwrap();
        for key in leftovers {
            assert!(!repo.store().exists(key).await.unwrap(), "{key}");
        }
    }
}
