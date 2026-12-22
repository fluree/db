//! Restore of a published checkpoint into a deployment that holds no data.
//!
//! The restore pins its checkpoint, copies the checkpoint's objects into the
//! new deployment's store key to key, verifying each again, and installs the
//! nameservice state through the cluster's restore route. A branch whose
//! index the repository does not cover restores without one and is rebuilt
//! from its commits; full-text and vector graph sources are rebuilt from
//! their ledgers.
//!
//! A restore that stops can be run again: it resumes the same job and
//! installs under the same operation, and the deployment answers a repeated
//! install with the log index of the first.

use fluree_db_consensus::raft::checkpoint::{NameServiceCheckpoint, RestoreAbort};
use fluree_db_core::reasoning_index::ReasoningIndexes;
use fluree_db_nameservice::DroppedLedger;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::backup::LEDGERS;
use crate::copy::{gather, Copier, CopyCounts, CopyError, CopyResult, IndexOutcome};
use crate::history::Head;
use crate::plan::{by_ledger, index_recovery, plan, BranchPlan, IndexRecovery, Plan};
use crate::progress::{Recorder, SEGMENT};
use crate::repo::{
    checkpoint_file_key, job_key, progress_prefix, Job, JobKind, JobRecord, LeaseKeeper, Manifest,
    Repository, OBJECTS,
};
use crate::store::{Area, ObjectStore};
use crate::{Cluster, Error, Result};

/// The marker a restore leaves in the target store while it runs, so a
/// resumed restore recognises the objects it copied.
pub(crate) const MARKER_KEY: &str = "@backup/restore.json";

#[derive(Debug, Clone)]
pub struct RestoreOptions {
    /// The checkpoint to restore; the newest when `None`.
    pub checkpoint: Option<String>,
    pub wait_for_collection: Duration,
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            checkpoint: None,
            wait_for_collection: Duration::from_secs(30 * 60),
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreReport {
    pub checkpoint: String,
    pub operation: String,
    /// The log index of the install in the new deployment.
    pub log_index: u64,
    pub copied: CopyCounts,
    /// Branches restored without their index, to reindex.
    pub reindex: Vec<String>,
    /// Graph sources restored without their index, to resynchronise from
    /// their ledgers.
    pub resync: Vec<GraphSourceRef>,
    /// Graph sources restored without their index that this release cannot
    /// rebuild.
    pub cannot_rebuild: Vec<GraphSourceRef>,
    /// What the checkpoint names that the repository does not hold.
    pub not_copied: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphSourceRef {
    pub id: String,
    pub source_type: String,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Marker {
    operation: String,
    checkpoint: String,
}

/// Restore a checkpoint from `repo` into the deployment `cluster` runs over
/// `target`.
pub async fn run_restore(
    repo: &Repository,
    target: Arc<dyn ObjectStore>,
    cluster: &dyn Cluster,
    options: &RestoreOptions,
) -> Result<RestoreReport> {
    let holder = ulid::Ulid::new().to_string().to_lowercase();
    crate::collect::finish_abandoned(repo, &holder).await?;
    let (job, resumed) = claim_restore(repo, &holder, options.wait_for_collection).await?;
    let lease = LeaseKeeper::start(repo.clone(), job.clone());
    // A job that wrote to its target stays registered when it fails, so a
    // later run resumes it there.
    let mut touched = resumed;
    let restored = restore(repo, &target, cluster, options, &lease, &mut touched).await;
    if let Err(e) = &restored {
        if !touched && !matches!(e, Error::Store(_) | Error::LeaseLost(_)) {
            drop(lease);
            repo.finish_job(&job).await?;
        }
    }
    restored
}

/// Abort a registered job no run holds, such as a restore into a cluster
/// that is being given up. Refuses a job whose lease is live.
///
/// A restore is aborted in `cluster`, the cluster it restores into, before
/// it leaves the repository, so the cluster drops what the job staged and
/// takes another restore. A cluster that installed the restore keeps the
/// job, for a restore run to finish, and the abort fails with
/// [`Error::Installed`]. With no cluster, a restore only leaves the
/// repository and whether it installed stays unknown: for a cluster that
/// is being discarded.
pub async fn abort_job(repo: &Repository, id: &str, cluster: Option<&dyn Cluster>) -> Result<Job> {
    let now = crate::now_ms();
    let job = repo
        .state()
        .await?
        .jobs
        .into_iter()
        .find(|j| j.id == id)
        .ok_or_else(|| Error::NotFound(format!("no job {id} is registered")))?;
    if job.lease_live(now) {
        return Err(Error::Busy(format!(
            "job {id} is running; its lease ends in {} s",
            (job.lease_until_ms - now) / 1000
        )));
    }
    if let (JobKind::Restore, Some(cluster)) = (job.kind, cluster) {
        let operation = match repo.get_json::<JobRecord>(&job_key(id)).await {
            Ok(record) => record.and_then(|r| r.operation),
            Err(e @ Error::Store(_)) => return Err(e),
            Err(_) => None,
        }
        .unwrap_or_else(|| id.to_string());
        if let RestoreAbort::Installed { log_index } = cluster.abort_restore(&operation).await? {
            return Err(Error::Installed {
                job: id.to_string(),
                log_index,
            });
        }
    }
    repo.remove_unheld_job(id).await
}

async fn restore(
    repo: &Repository,
    target: &Arc<dyn ObjectStore>,
    cluster: &dyn Cluster,
    options: &RestoreOptions,
    lease: &LeaseKeeper,
    touched: &mut bool,
) -> Result<RestoreReport> {
    let job = lease.job().clone();
    let mut record: JobRecord = match repo.get_json(&job_key(&job.id)).await? {
        Some(record) => record,
        None => {
            let state = repo.state().await?;
            let chosen = match &options.checkpoint {
                Some(id) => state.checkpoints.iter().find(|c| &c.id == id),
                None => state.checkpoints.last(),
            }
            .ok_or_else(|| {
                Error::NotFound(match &options.checkpoint {
                    Some(id) => format!("checkpoint {id} is not published in this repository"),
                    None => "the repository has no published checkpoint".to_string(),
                })
            })?;
            let record = JobRecord {
                id: job.id.clone(),
                kind: JobKind::Restore,
                checkpoint: Some(chosen.checkpoint()),
                recaptures: 0,
                operation: Some(job.id.clone()),
                installed_at_index: None,
            };
            lease.put_json(&job_key(&job.id), &record).await?;
            record
        }
    };
    let checkpoint_ref = record.checkpoint.clone().ok_or_else(|| Error::Corrupt {
        key: job_key(&job.id),
        message: "the restore job names no checkpoint".to_string(),
    })?;
    if options
        .checkpoint
        .as_ref()
        .is_some_and(|id| *id != checkpoint_ref.id)
    {
        return Err(Error::Busy(format!(
            "a restore of checkpoint {} is in progress; run it to completion first",
            checkpoint_ref.id
        )));
    }
    let operation = record.operation.clone().unwrap_or_else(|| job.id.clone());

    repo.pin(&job, &checkpoint_ref.id).await?;

    let bytes = repo
        .checkpoint_file(&checkpoint_ref.id, &checkpoint_ref.digest)
        .await?;
    let checkpoint = NameServiceCheckpoint::from_json(&bytes).map_err(|e| Error::Corrupt {
        key: checkpoint_file_key(&checkpoint_ref.id),
        message: e.to_string(),
    })?;
    let plan = plan(&checkpoint)?;
    // The checkpoint restores without its manifest, by rebuilding indexes.
    let published = repo
        .state()
        .await?
        .checkpoints
        .into_iter()
        .find(|c| c.id == checkpoint_ref.id)
        .ok_or_else(|| Error::NotFound(format!("checkpoint {}", checkpoint_ref.id)))?;
    let manifest = match repo.manifest(&published).await {
        Ok(manifest) => Some(manifest),
        Err(e @ Error::Store(_)) => return Err(e),
        Err(e) => {
            tracing::warn!(error = %e, "indexes not restored; they will be rebuilt");
            None
        }
    };

    let fresh = claim_target(target, &operation, &checkpoint_ref.id).await?;
    *touched = true;
    if fresh {
        // Records of what an earlier run copied into a store since emptied.
        let records = repo.store().list(&progress_prefix(&job.id)).await?;
        repo.store().delete_all(&records).await?;
    }
    let copier = Copier::new(
        Area::new(Arc::clone(repo.store()), OBJECTS),
        Area::new(Arc::clone(target), ""),
        None,
        Recorder::load(repo, lease, Arc::clone(target), SEGMENT).await?,
    );
    let copied = copy(manifest.as_ref(), &plan, &copier, lease).await;
    let recorded = copier.recorder.flush().await;
    let covered = copied.map_err(|e| match e {
        CopyError::Missing(why) => Error::Restore(format!(
            "the repository cannot restore this checkpoint: {why}"
        )),
        CopyError::OutOfTime => unreachable!("a restore has no time limit"),
        CopyError::Fatal(e) => e,
    })?;
    recorded?;

    target.sync().await?;
    let installing = install_file(checkpoint, &covered)?;
    lease.confirm().await?;
    let log_index = cluster.restore(&operation, &installing.file).await?;
    record.installed_at_index = Some(log_index);
    lease.put_json(&job_key(&job.id), &record).await?;

    repo.finish_job(&job).await?;
    target.delete(MARKER_KEY).await?;
    Ok(RestoreReport {
        checkpoint: checkpoint_ref.id,
        operation,
        log_index,
        copied: copier.stats.snapshot(),
        reindex: installing.reindex,
        resync: installing.resync,
        cannot_rebuild: installing.cannot_rebuild,
        not_copied: plan.not_copied,
    })
}

async fn claim_restore(
    repo: &Repository,
    holder: &str,
    wait: Duration,
) -> Result<(crate::repo::Job, bool)> {
    let deadline = std::time::Instant::now() + wait;
    loop {
        let claimed = repo
            .claim_job(JobKind::Restore, holder, |state, _| {
                if state.jobs.iter().any(|j| j.kind == JobKind::Collect) {
                    return Err(Error::Busy("the repository is being collected".to_string()));
                }
                Ok(())
            })
            .await;
        match claimed {
            Err(Error::Busy(why)) if why.contains("collected") => {
                if std::time::Instant::now() >= deadline {
                    return Err(Error::Busy(why));
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            other => return other,
        }
    }
}

/// Take the target for `operation`: it must be empty, or hold this
/// operation's marker. Returns whether it was empty.
async fn claim_target(
    target: &Arc<dyn ObjectStore>,
    operation: &str,
    checkpoint: &str,
) -> Result<bool> {
    let marker = Marker {
        operation: operation.to_string(),
        checkpoint: checkpoint.to_string(),
    };
    if let Some(bytes) = target.get(MARKER_KEY).await? {
        let found: Marker = crate::repo::from_json(MARKER_KEY, &bytes)?;
        if found == marker {
            return Ok(false);
        }
        return Err(Error::Restore(format!(
            "the target store holds another restore ({} of checkpoint {})",
            found.operation, found.checkpoint
        )));
    }
    if !target.list("").await?.is_empty() {
        return Err(Error::Restore(
            "the target store is not empty; a restore needs an empty store".to_string(),
        ));
    }
    let bytes = crate::repo::to_json(&marker);
    target.put(MARKER_KEY, &bytes).await?;
    if target.get(MARKER_KEY).await?.as_deref() != Some(&bytes[..]) {
        return Err(Error::Restore(
            "another restore took the target store".to_string(),
        ));
    }
    Ok(true)
}

/// What the restore copied of each branch's indexes.
#[derive(Debug, Default)]
struct Covered {
    indexes: HashSet<String>,
    /// Reasoning indexes copied, by branch key.
    reasoning: BTreeMap<String, BTreeSet<String>>,
}

async fn copy(
    manifest: Option<&Manifest>,
    plan: &Plan,
    copier: &Copier<'_>,
    lease: &LeaseKeeper,
) -> CopyResult<Covered> {
    let heads: Vec<Head> = plan
        .branches
        .iter()
        .map(|branch| Head {
            branch,
            gained: branch.t,
        })
        .collect();
    copier.copy_history(&heads).await?;
    copier.copy_mappings(&plan.graph_sources).await?;
    let ledgers = gather(by_ledger(&plan.branches), LEDGERS, |branches| async move {
        let mut covered = Covered::default();
        for branch in branches {
            lease.confirm().await?;
            copier.copy_settings(branch).await?;
            copy_indexes(manifest, branch, copier, &mut covered).await?;
        }
        Ok(covered)
    })
    .await?;
    let mut covered = Covered::default();
    for ledger in ledgers {
        covered.indexes.extend(ledger.indexes);
        covered.reasoning.extend(ledger.reasoning);
    }
    Ok(covered)
}

/// Copy the indexes the repository covers of `branch`.
async fn copy_indexes(
    manifest: Option<&Manifest>,
    branch: &BranchPlan,
    copier: &Copier<'_>,
    covered: &mut Covered,
) -> CopyResult<()> {
    let coverage = match manifest.map(|m| m.coverage(branch)) {
        None => return Ok(()),
        Some(Ok(coverage)) => coverage,
        Some(Err(why)) => {
            tracing::warn!(branch = %branch.key, %why, "indexes not restored; they will be rebuilt");
            return Ok(());
        }
    };
    if let Some((root, _)) = branch.index.as_ref().filter(|_| coverage.index) {
        match copier.copy_index(root, &branch.chain, None).await? {
            IndexOutcome::Covered { .. } => {
                covered.indexes.insert(branch.key.clone());
            }
            IndexOutcome::Uncovered(why) => {
                tracing::warn!(branch = %branch.key, %why, "index not restored; it will be rebuilt");
            }
        }
    }
    for (index_id, head) in &branch.reasoning {
        if !coverage.reasoning.contains(index_id) {
            continue;
        }
        match copier.copy_reasoning(index_id, head, &branch.chain).await? {
            IndexOutcome::Covered { .. } => {
                covered
                    .reasoning
                    .entry(branch.key.clone())
                    .or_default()
                    .insert(index_id.clone());
            }
            IndexOutcome::Uncovered(why) => {
                tracing::warn!(branch = %branch.key, %index_id, %why, "reasoning index not restored");
            }
        }
    }
    Ok(())
}

/// The checkpoint file to install, and what it leaves to rebuild.
struct Installing {
    file: Vec<u8>,
    reindex: Vec<String>,
    resync: Vec<GraphSourceRef>,
    cannot_rebuild: Vec<GraphSourceRef>,
}

/// The checkpoint file to install: the captured one, less the indexes the
/// restore did not bring. Deterministic, so a resumed restore installs the
/// same bytes.
fn install_file(mut checkpoint: NameServiceCheckpoint, covered: &Covered) -> Result<Installing> {
    let corrupt = |what: String| Error::Corrupt {
        key: "checkpoint".to_string(),
        message: what,
    };
    let mut reindex = Vec::new();
    for (key, entry) in &mut checkpoint.data.refs {
        let id = key.ledger_id();
        if entry.index.is_some() && !covered.indexes.contains(&id) {
            entry.index = None;
            reindex.push(id);
        }
    }
    for (id, stored) in &mut checkpoint.data.reasoning_indexes {
        let mut indexes: ReasoningIndexes =
            serde_json::from_str(&stored.json).map_err(|e| corrupt(e.to_string()))?;
        if strip_reasoning(&mut indexes, covered.reasoning.get(id.as_str())) {
            stored.json = serde_json::to_string(&indexes).map_err(|e| corrupt(e.to_string()))?;
        }
    }
    for (_, versioned) in &mut checkpoint.data.dropped {
        let Some(json) = &versioned.json else {
            continue;
        };
        let mut dropped: DroppedLedger =
            serde_json::from_str(json).map_err(|e| corrupt(e.to_string()))?;
        let instance = dropped.instance.to_string();
        let mut changed = false;
        for record in &mut dropped.branches {
            let key = format!("{}:{}@{instance}", dropped.name, record.branch);
            if record.index_head_id.is_some() && !covered.indexes.contains(&key) {
                record.index_head_id = None;
                record.index_t = 0;
                changed = true;
            }
        }
        for (branch, indexes) in &mut dropped.reasoning_indexes {
            let key = format!("{}:{branch}@{instance}", dropped.name);
            changed |= strip_reasoning(indexes, covered.reasoning.get(&key));
        }
        if changed {
            versioned.json =
                Some(serde_json::to_string(&dropped).map_err(|e| corrupt(e.to_string()))?);
        }
    }
    let mut resync = Vec::new();
    let mut cannot_rebuild = Vec::new();
    for (id, record) in &mut checkpoint.data.graph_sources {
        if record.index_id.take().is_some() {
            record.index_t = 0;
            let source = GraphSourceRef {
                id: id.clone(),
                source_type: format!("{:?}", record.source_type),
            };
            match index_recovery(&record.source_type) {
                IndexRecovery::Resync => resync.push(source),
                IndexRecovery::None => cannot_rebuild.push(source),
                IndexRecovery::NotNeeded => {}
            }
        }
    }
    Ok(Installing {
        file: checkpoint.to_json(),
        reindex,
        resync,
        cannot_rebuild,
    })
}

/// Drop the published generation of every reasoning index not in `kept`.
/// Returns whether anything changed.
fn strip_reasoning(indexes: &mut ReasoningIndexes, kept: Option<&BTreeSet<String>>) -> bool {
    let mut changed = false;
    for (id, entry) in &mut indexes.indexes {
        if entry.head.is_some() && !kept.is_some_and(|k| k.contains(id.as_str())) {
            entry.head = None;
            changed = true;
        }
    }
    changed
}
