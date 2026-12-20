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
//! - expired and unpublished checkpoints' files, and files of jobs no longer
//!   registered.
//!
//! Commit history in a folder still named is kept, including commits a
//! rebase left behind.

use fluree_db_binary_index::{ChainCasIds, IndexRoot};
use fluree_db_consensus::raft::checkpoint::NameServiceCheckpoint;
use fluree_db_core::{ContentId, ContentStore, StorageNamespace};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use crate::copy::ChainStore;
use crate::plan::{plan, Plan};
use crate::repo::{
    checkpoint_file_key, JobKind, RepoState, Repository, CHECKPOINTS, JOBS, OBJECTS, SEALS,
};
use crate::store::Area;
use crate::{now_ms, Error, Result};

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectReport {
    pub objects_deleted: u64,
    pub seals_deleted: u64,
    pub checkpoints_removed: Vec<String>,
}

/// Remove checkpoints past the policy's window from the published list.
/// The newest and pinned checkpoints stay. Returns the ids removed.
pub(crate) async fn expire(repo: &Repository) -> Result<Vec<String>> {
    repo.update(|state| {
        let Some(days) = state.policy.keep_days else {
            return Ok(Vec::new());
        };
        let cutoff = now_ms() - i64::from(days) * 24 * 60 * 60 * 1000;
        let newest = state.checkpoints.last().map(|c| c.id.clone());
        let pinned: HashSet<&str> = state.pins.iter().map(|p| p.checkpoint.as_str()).collect();
        let (gone, kept): (Vec<_>, Vec<_>) = state.checkpoints.iter().cloned().partition(|c| {
            c.published_at_ms < cutoff
                && Some(&c.id) != newest.as_ref()
                && !pinned.contains(c.id.as_str())
        });
        let gone: Vec<String> = gone.into_iter().map(|c| c.id).collect();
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
    let lease = crate::repo::LeaseKeeper::start(repo.clone(), job.clone());
    let state = repo.state().await?;
    let report = sweep(repo, &state).await?;
    lease.check()?;
    let expired: HashSet<String> = state.expired.iter().cloned().collect();
    repo.update(|state| {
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
}

async fn load_plan(repo: &Repository, id: &str) -> Result<Option<Plan>> {
    let key = checkpoint_file_key(id);
    let Some(bytes) = repo.store().get(&key).await? else {
        return Ok(None);
    };
    let checkpoint = NameServiceCheckpoint::from_json(&bytes).map_err(|e| Error::Corrupt {
        key: key.clone(),
        message: e.to_string(),
    })?;
    Ok(Some(plan(&checkpoint)?))
}

async fn mark(repo: &Repository, state: &RepoState) -> Result<Marks> {
    let objects = Area::new(Arc::clone(repo.store()), OBJECTS);
    let retained: BTreeSet<&str> = state
        .checkpoints
        .iter()
        .map(|c| c.id.as_str())
        .chain(state.pins.iter().map(|p| p.checkpoint.as_str()))
        .collect();
    let mut marks = Marks::default();
    let mut roots_read: HashSet<ContentId> = HashSet::new();
    for id in retained {
        let plan = load_plan(repo, id).await?.ok_or_else(|| Error::Corrupt {
            key: checkpoint_file_key(id),
            message: "a retained checkpoint's file is missing".to_string(),
        })?;
        for branch in &plan.branches {
            for ns in &branch.chain {
                marks.roots.insert(ns.root().to_string());
            }
            if let Some(retention) = &branch.retention {
                marks.chunks.extend(retention.chunks.iter().cloned());
            }
            let Some(coverage) = repo.coverage(id, &branch.key).await? else {
                continue;
            };
            let store = ChainStore::new(objects.clone(), branch.chain.clone());
            if let Some(root) = coverage.index.and_then(|r| r.parse::<ContentId>().ok()) {
                if roots_read.insert(root.clone()) {
                    mark_index(&store, &root, &mut marks.digests).await?;
                }
            }
            for index_id in &coverage.reasoning {
                let Some((_, head)) = branch.reasoning.iter().find(|(i, _)| i == index_id) else {
                    continue;
                };
                let mut chain = vec![branch.chain[0].reasoning_index(index_id)];
                chain.extend(branch.chain.iter().cloned());
                let store = ChainStore::new(objects.clone(), chain);
                mark_reasoning(&store, head, &mut marks.digests).await?;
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

async fn sweep(repo: &Repository, state: &RepoState) -> Result<CollectReport> {
    let store = repo.store();
    let objects = Area::new(Arc::clone(store), OBJECTS);
    let seals = Area::new(Arc::clone(store), SEALS);
    let marks = mark(repo, state).await?;
    let mut report = CollectReport::default();

    // Folders the expired checkpoints named.
    let mut folders: BTreeSet<String> = BTreeSet::new();
    let mut namespaces: Vec<StorageNamespace> = Vec::new();
    for id in &state.expired {
        if let Some(plan) = load_plan(repo, id).await? {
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
        prefixes.insert(format!("{}/index/", ns.branch_prefix()));
        prefixes.insert(format!("{}/@reasoning/", ns.branch_prefix()));
        prefixes.insert(format!("{}/dicts/", ns.shared_prefix()));
    }
    for prefix in &prefixes {
        for key in objects.list(prefix).await? {
            if marks.digests.contains(stem(&key)) {
                continue;
            }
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
            store.delete(&key).await?;
        }
    }
    Ok(report)
}
