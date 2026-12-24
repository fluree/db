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
//!   checkpoint's covered index reaches, seal first;
//! - retention registration chunks no retained checkpoint names;
//! - expired and unpublished checkpoints' files, files of jobs no longer
//!   registered, and superseded lists of missing transactions.
//!
//! Commit history in a folder still named is kept, including commits a
//! rebase left behind.
//!
//! What collection cannot read it keeps: everything beneath an index a
//! retained checkpoint covers but collection cannot walk or whose coverage
//! record cannot be trusted, and everything at all when a retained
//! checkpoint's file cannot be read or is not the file published. A
//! damaged index never stops a collection, so it never stands in the way of
//! a restore.

use fluree_db_binary_index::{ChainCasIds, IndexRoot};
use fluree_db_consensus::raft::checkpoint::NameServiceCheckpoint;
use fluree_db_core::{ContentId, ContentStore, StorageNamespace};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::copy::ChainStore;
use crate::plan::{plan, BranchPlan, Plan};
use crate::repo::{
    checkpoint_file_key, JobKind, LeaseKeeper, RepoState, Repository, Vouched, CHECKPOINTS, JOBS,
    MISSING, OBJECTS, SEALS,
};
use crate::store::Area;
use crate::{now_ms, Error, Result};

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectReport {
    pub objects_deleted: u64,
    pub seals_deleted: u64,
    pub checkpoints_removed: Vec<String>,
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
                gone.push(c.id.clone());
            } else {
                kept.push(c.clone());
            }
        }
        state.checkpoints = kept;
        state.expired.extend(gone.iter().cloned());
        Ok(gone)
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

/// Collect, when something expired and no other job is registered.
pub(crate) async fn collect(repo: &Repository, holder: &str) -> Result<Option<CollectReport>> {
    let claimed = repo
        .claim_job(JobKind::Collect, holder, |state, _| {
            if state.expired.is_empty() {
                return Err(Error::Busy("nothing expired".to_string()));
            }
            if state.jobs.iter().any(|j| j.kind != JobKind::Collect) {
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
    let state = repo.state().await?;
    let (report, swept) = sweep(repo, &state, &lease).await?;
    let expired: HashSet<String> = if swept {
        state.expired.iter().cloned().collect()
    } else {
        HashSet::new()
    };
    repo.update(|state| {
        if !state
            .jobs
            .iter()
            .any(|j| j.id == job.id && j.holder == job.holder)
        {
            return Err(Error::LeaseLost(job.id.clone()));
        }
        state.expired.retain(|id| !expired.contains(id));
        state.jobs.retain(|j| j.id != job.id);
        Ok(())
    })
    .await?;
    Ok(Some(report))
}

/// What the retained checkpoints need.
#[derive(Default)]
struct Marks {
    roots: BTreeSet<String>,
    /// Address digests of index and reasoning artifacts.
    digests: HashSet<String>,
    chunks: HashSet<String>,
    /// Index and reasoning prefixes beneath an index collection could not
    /// walk.
    kept_prefixes: BTreeSet<String>,
    /// A retained checkpoint could not be read, so what it names is
    /// unknown.
    keep_all: bool,
    unreadable: Vec<String>,
}

impl Marks {
    /// Keep every index and reasoning artifact `branch` could reach.
    fn keep_indexes(&mut self, branch: &BranchPlan, why: String) {
        self.unreadable.push(why);
        for ns in &branch.chain {
            self.kept_prefixes.extend(swept_prefixes(ns));
        }
        for (index_id, _) in &branch.reasoning {
            self.kept_prefixes
                .extend(swept_prefixes(&branch.chain[0].reasoning_index(index_id)));
        }
    }
}

/// The prefixes collection sweeps index and reasoning artifacts from in a
/// namespace whose folder is still named.
fn swept_prefixes(ns: &StorageNamespace) -> [String; 3] {
    [
        format!("{}/index/", ns.branch_prefix()),
        format!("{}/@reasoning/", ns.branch_prefix()),
        format!("{}/dicts/", ns.shared_prefix()),
    ]
}

/// Whether `e` says something about the object read rather than the store.
fn unreadable(e: &Error) -> bool {
    !matches!(e, Error::Store(_))
}

/// Checkpoint `id`'s plan, from its file once the file is the one
/// published: its digest is `digest`, or, for a checkpoint the state no
/// longer lists, the one its manifest records.
async fn load_plan(repo: &Repository, id: &str, digest: Option<&str>) -> Result<Plan> {
    let digest = match digest {
        Some(digest) => digest.to_string(),
        None => repo.manifest(id).await?.checkpoint.digest,
    };
    let bytes = repo.checkpoint_file(id, &digest).await?;
    let checkpoint = NameServiceCheckpoint::from_json(&bytes).map_err(|e| Error::Corrupt {
        key: checkpoint_file_key(id),
        message: e.to_string(),
    })?;
    plan(&checkpoint)
}

async fn mark(repo: &Repository, state: &RepoState) -> Result<Marks> {
    let objects = Area::new(Arc::clone(repo.store()), OBJECTS);
    let retained: BTreeSet<&str> = state
        .checkpoints
        .iter()
        .map(|c| c.id.as_str())
        .chain(state.pins.iter().map(|p| p.checkpoint.as_str()))
        .collect();
    let digests: HashMap<&str, &str> = state
        .checkpoints
        .iter()
        .map(|c| (c.id.as_str(), c.digest.as_str()))
        .collect();
    let mut marks = Marks::default();
    let mut roots_read: HashSet<ContentId> = HashSet::new();
    for id in retained {
        let plan = match load_plan(repo, id, digests.get(id).copied()).await {
            Ok(plan) => plan,
            Err(e) if unreadable(&e) => {
                marks.keep_all = true;
                marks.unreadable.push(format!("checkpoint {id}: {e}"));
                continue;
            }
            Err(e) => return Err(e),
        };
        for branch in &plan.branches {
            for ns in &branch.chain {
                marks.roots.insert(ns.root().to_string());
            }
            if let Some(retention) = &branch.retention {
                marks.chunks.extend(retention.chunks.iter().cloned());
            }
            let root = branch.index.as_ref().map(|(root, _)| root);
            let reasoning = match repo.vouched(id, &branch.key, root).await? {
                Vouched::Nothing => continue,
                Vouched::Untrusted(why) => {
                    marks.keep_indexes(branch, format!("checkpoint {id}, {}: {why}", branch.key));
                    continue;
                }
                Vouched::Covered { index, reasoning } => {
                    if let Some(root) = root.filter(|_| index) {
                        if !roots_read.contains(root) {
                            let store = ChainStore::new(objects.clone(), branch.chain.clone());
                            match mark_index(&store, root, &mut marks.digests).await {
                                Ok(()) => {
                                    roots_read.insert(root.clone());
                                }
                                Err(e) => marks.keep_indexes(
                                    branch,
                                    format!("checkpoint {id}, {}: index {root}: {e}", branch.key),
                                ),
                            }
                        }
                    }
                    reasoning
                }
            };
            for index_id in &reasoning {
                let Some((_, head)) = branch.reasoning.iter().find(|(i, _)| i == index_id) else {
                    continue;
                };
                let mut chain = vec![branch.chain[0].reasoning_index(index_id)];
                chain.extend(branch.chain.iter().cloned());
                let store = ChainStore::new(objects.clone(), chain);
                if let Err(e) = mark_reasoning(&store, head, &mut marks.digests).await {
                    marks.keep_indexes(
                        branch,
                        format!(
                            "checkpoint {id}, {}: reasoning index {index_id}: {e}",
                            branch.key
                        ),
                    );
                }
            }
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

async fn mark_index(
    store: &ChainStore,
    root_id: &ContentId,
    digests: &mut HashSet<String>,
) -> Result<()> {
    let bytes = store.get(root_id).await.map_err(|e| corrupt(root_id, e))?;
    let root = IndexRoot::decode(&bytes).map_err(|e| corrupt(root_id, e))?;
    let mut ids = ChainCasIds::new();
    ids.add_root(store, &root)
        .await
        .map_err(|e| corrupt(root_id, e))?;
    digests.insert(root_id.address_digest());
    digests.extend(ids.into_ids().iter().map(ContentId::address_digest));
    Ok(())
}

async fn mark_reasoning(
    store: &ChainStore,
    head: &fluree_db_core::reasoning_index::HeadPointer,
    digests: &mut HashSet<String>,
) -> Result<()> {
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
    digests.extend(reach.iter().map(ContentId::address_digest));
    digests.insert(head.settled.address_digest());
    digests.insert(head.manifest.address_digest());
    Ok(())
}

/// The name of an object without its folder and extension: the address
/// digest for content-addressed objects.
fn stem(key: &str) -> &str {
    let name = key.rsplit_once('/').map_or(key, |(_, name)| name);
    name.split_once('.').map_or(name, |(stem, _)| stem)
}

/// Whether `key`, under `root`, belongs to a different kept folder nested
/// under it (a ledger named `a/b` beside one named `a`).
fn in_kept_folder(key: &str, root: &str, kept: &BTreeSet<String>) -> bool {
    kept.iter().any(|other| {
        other != root
            && other.starts_with(&format!("{root}/"))
            && key.starts_with(&format!("{other}/"))
    })
}

/// Delete what no retained checkpoint needs. Returns whether the expired
/// checkpoints were looked at; when not, they stay listed for a later
/// collection.
async fn sweep(
    repo: &Repository,
    state: &RepoState,
    lease: &LeaseKeeper,
) -> Result<(CollectReport, bool)> {
    let store = repo.store();
    let objects = Area::new(Arc::clone(store), OBJECTS);
    let seals = Area::new(Arc::clone(store), SEALS);
    let marks = mark(repo, state).await?;
    let mut report = CollectReport {
        unreadable: marks.unreadable.clone(),
        ..CollectReport::default()
    };
    if marks.keep_all {
        tracing::warn!(unreadable = ?report.unreadable, "collection deleted nothing");
        return Ok((report, false));
    }

    // Folders the expired checkpoints named.
    let mut folders: BTreeSet<String> = BTreeSet::new();
    let mut namespaces: Vec<StorageNamespace> = Vec::new();
    for id in &state.expired {
        let plan = match load_plan(repo, id, None).await {
            Ok(plan) => Some(plan),
            Err(e) if unreadable(&e) => {
                report
                    .unreadable
                    .push(format!("expired checkpoint {id}: {e}"));
                None
            }
            Err(e) => return Err(e),
        };
        if let Some(plan) = plan {
            for branch in &plan.branches {
                for ns in &branch.chain {
                    folders.insert(ns.root().to_string());
                    namespaces.push(ns.clone());
                }
                for (index_id, _) in &branch.reasoning {
                    namespaces.push(branch.chain[0].reasoning_index(index_id));
                }
            }
        }
    }

    for folder in &folders {
        if marks.roots.contains(folder) {
            continue;
        }
        for (area, count) in [
            (&seals, &mut report.seals_deleted),
            (&objects, &mut report.objects_deleted),
        ] {
            for key in area.list(&format!("{folder}/")).await? {
                if in_kept_folder(&key, folder, &marks.roots) {
                    continue;
                }
                lease.confirm().await?;
                store.delete(&area.key(&key)).await?;
                *count += 1;
            }
        }
    }

    let mut prefixes: BTreeSet<String> = BTreeSet::new();
    for ns in &namespaces {
        if !marks.roots.contains(&ns.root().to_string()) {
            continue;
        }
        prefixes.extend(swept_prefixes(ns));
    }
    for prefix in prefixes.difference(&marks.kept_prefixes) {
        for key in objects.list(prefix).await? {
            if marks.digests.contains(stem(&key)) {
                continue;
            }
            lease.confirm().await?;
            if seals.exists(&key).await? {
                store.delete(&seals.key(&key)).await?;
                report.seals_deleted += 1;
            }
            store.delete(&objects.key(&key)).await?;
            report.objects_deleted += 1;
        }
    }

    let chunk_dir = format!("{}/", fluree_db_api::retention::registry::OBJECTS_DIR);
    for key in objects.list(&chunk_dir).await? {
        if !marks.chunks.contains(stem(&key)) {
            lease.confirm().await?;
            store.delete(&objects.key(&key)).await?;
            report.objects_deleted += 1;
        }
    }

    let published: HashSet<&str> = state
        .checkpoints
        .iter()
        .map(|c| c.id.as_str())
        .chain(state.pins.iter().map(|p| p.checkpoint.as_str()))
        .collect();
    let mut removed = BTreeSet::new();
    for key in store.list(CHECKPOINTS).await? {
        let Some(id) = key
            .strip_prefix(CHECKPOINTS)
            .and_then(|rest| rest.split_once('/'))
            .map(|(id, _)| id)
        else {
            continue;
        };
        if published.contains(id) {
            continue;
        }
        lease.confirm().await?;
        store.delete(&key).await?;
        removed.insert(id.to_string());
    }
    report.checkpoints_removed = removed.into_iter().collect();

    let registered: HashSet<&str> = state.jobs.iter().map(|j| j.id.as_str()).collect();
    for key in store.list(JOBS).await? {
        let Some(id) = key.strip_prefix(JOBS).map(|rest| {
            rest.split_once('/')
                .map_or_else(|| rest.trim_end_matches(".json"), |(id, _)| id)
        }) else {
            continue;
        };
        if !registered.contains(id) {
            lease.confirm().await?;
            store.delete(&key).await?;
        }
    }

    for key in store.list(MISSING).await? {
        if state.missing_transactions.as_deref() != Some(stem(&key)) {
            lease.confirm().await?;
            store.delete(&key).await?;
        }
    }
    Ok((report, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::{Pin, Policy, Published};
    use crate::store::tests::memory;

    const DAY: i64 = 24 * 60 * 60 * 1000;

    fn published(id: &str, captured_at_ms: i64) -> Published {
        Published {
            id: id.to_string(),
            term: 1,
            index: 1,
            digest: id.to_string(),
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
            state.expired.push("gone".to_string());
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
