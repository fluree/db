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

use fluree_db_api::retention::registry::EXTRA_KEY;
use fluree_db_consensus::raft::checkpoint::{NameServiceCheckpoint, RestoreAbort};
use fluree_db_consensus::raft::state_machine::{CanonicalValue, StoredConfig, StoredConfigPayload};
use fluree_db_core::reasoning_index::ReasoningIndexes;
use fluree_db_nameservice::{ConfigValue, DroppedLedger};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::backup::LEDGERS;
use crate::copy::{gather, Copier, CopyCounts, CopyError, CopyResult, IndexOutcome};
use crate::erasures::{self, Erasures};
use crate::history::Head;
use crate::plan::{by_ledger, index_recovery, plan, BranchPlan, IndexRecovery, Plan};
use crate::progress::{Recorder, SEGMENT};
use crate::repo::{
    checkpoint_file_key, install_key, job_key, progress_into, Job, JobKind, JobRecord, LeaseKeeper,
    Manifest, Repository,
};
use crate::rewind::{self, CurrentAgain, Registrations};
use crate::store::{Area, ObjectStore};
use crate::{keep_encrypted, Cluster, Error, Result};

/// The marker a restore leaves in the target store while it runs, so a
/// resumed restore recognises the objects it copied.
pub(crate) const MARKER_KEY: &str = "@backup/restore.json";

const NEEDS_FILES: &str = "the checkpoint holds permanently erased commits, which a server reads \
     only over file storage; restore it into a cluster whose members share file storage";

#[derive(Debug, Clone)]
pub struct RestoreOptions {
    /// The checkpoint to restore; the newest when `None`.
    pub checkpoint: Option<String>,
    pub wait_for_collection: Duration,
    /// Restore an encrypted repository into a store that is not.
    pub allow_plaintext: bool,
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            checkpoint: None,
            wait_for_collection: Duration::from_secs(30 * 60),
            allow_plaintext: false,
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
    /// Commits of the restored history that are permanently erased, and
    /// read as their replacements.
    pub erased_commits: usize,
    /// Every erasure and removal the deployment made before this is
    /// applied. A later one is not known to the repository. `None` when it
    /// has never looked for them.
    pub erasures_synced_at_ms: Option<i64>,
    /// Branches that hold as current state what a removal after the
    /// checkpoint took out: remove it again.
    pub current_again: Vec<CurrentAgain>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphSourceRef {
    pub id: String,
    pub source_type: String,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Marker {
    operation: String,
    checkpoint: String,
    /// Names the store, from when the restore first found it empty. What
    /// the job copied is recorded under it, so records of another store, or
    /// of this one before it was emptied, are never taken for it.
    store: String,
}

/// Restore a checkpoint from `repo` into the deployment `cluster` runs over
/// `target`.
pub async fn run_restore(
    repo: &Repository,
    target: Arc<dyn ObjectStore>,
    cluster: &dyn Cluster,
    options: &RestoreOptions,
) -> Result<RestoreReport> {
    if !options.allow_plaintext {
        keep_encrypted(("the repository", &**repo.store()), ("the store", &*target))?;
    }
    let holder = ulid::Ulid::new().to_string().to_lowercase();
    crate::collect::finish_abandoned(repo, &holder).await?;
    let until = Instant::now() + options.wait_for_collection;
    let (job, resumed) = repo
        .claim_after_collection(JobKind::Restore, &holder, until)
        .await?;
    let lease = LeaseKeeper::start(repo.clone(), job.clone());
    // A job that wrote to its target stays registered when it fails, so a
    // later run resumes it there.
    let mut touched = resumed;
    let restored = restore(repo, &target, cluster, options, &lease, &mut touched).await;
    if let Err(e) = &restored {
        if !touched && !matches!(e, Error::Store(_) | Error::LeaseLost(_)) {
            drop(lease);
            repo.finish_job(&job, |_| ()).await?;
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

    let synced = repo.state().await?.erasures.map(|e| e.synced_at_ms);
    let known = erasures::read_records(&erasures::objects(repo)).await;
    let erasures = Erasures::new(known.map_err(cannot_restore)?);
    let erased = |branch| erasures.reaching(branch).next().is_some();
    if !target.holds_erasures() && plan.branches.iter().any(erased) {
        return Err(Error::Restore(NEEDS_FILES.to_string()));
    }

    let store = claim_target(target, &operation, &checkpoint_ref.id).await?;
    *touched = true;
    let records = progress_into(&job.id, &store);
    let mut copier = Copier::new(
        erasures::objects(repo),
        Area::new(Arc::clone(target), ""),
        None,
        Recorder::load(repo, lease, Arc::clone(target), records, SEGMENT).await?,
    );
    copier.erasures = erasures;
    let copied = copy(manifest.as_ref(), &plan, &mut copier, lease).await;
    let recorded = copier.recorder.flush().await;
    let (covered, erased_commits) = copied.map_err(cannot_restore)?;
    recorded?;

    target.sync().await?;
    let installing = install_file(checkpoint, &covered)?;
    let log_index = install(repo, lease, cluster, &operation, &installing.file).await?;
    record.installed_at_index = Some(log_index);
    lease.put_json(&job_key(&job.id), &record).await?;

    repo.finish_job(&job, |_| ()).await?;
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
        erased_commits,
        erasures_synced_at_ms: synced,
        current_again: covered.registrations.current_again,
    })
}

fn cannot_restore(e: CopyError) -> Error {
    match e {
        CopyError::Missing(why) => Error::Restore(format!(
            "the repository cannot restore this checkpoint: {why}"
        )),
        CopyError::OutOfTime => unreachable!("a restore has no time limit"),
        CopyError::Fatal(e) => e,
    }
}

/// Install `file` as restore `operation`, and return the log index. An
/// earlier run of the job may have staged another file, from before the
/// repository learned of an erasure: the group drops it first.
async fn install(
    repo: &Repository,
    lease: &LeaseKeeper,
    cluster: &dyn Cluster,
    operation: &str,
    file: &[u8],
) -> Result<u64> {
    let key = install_key(&lease.job().id);
    lease.confirm().await?;
    if repo
        .store()
        .get(&key)
        .await?
        .is_some_and(|staged| staged != file)
    {
        if let RestoreAbort::Installed { log_index } = cluster.abort_restore(operation).await? {
            return Ok(log_index);
        }
    }
    lease.put(&key, file).await?;
    cluster.restore(operation, file).await
}

/// Take the target for `operation`: it must be empty, or hold this
/// operation's marker. Returns the marker's name for it.
async fn claim_target(
    target: &Arc<dyn ObjectStore>,
    operation: &str,
    checkpoint: &str,
) -> Result<String> {
    if let Some(bytes) = target.get(MARKER_KEY).await? {
        let found: Marker = crate::repo::from_json(MARKER_KEY, &bytes)?;
        if found.operation == operation && found.checkpoint == checkpoint {
            return Ok(found.store);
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
    let marker = Marker {
        operation: operation.to_string(),
        checkpoint: checkpoint.to_string(),
        store: ulid::Ulid::new().to_string().to_lowercase(),
    };
    let bytes = crate::repo::to_json(&marker);
    target.put(MARKER_KEY, &bytes).await?;
    if target.get(MARKER_KEY).await?.as_deref() != Some(&bytes[..]) {
        return Err(Error::Restore(
            "another restore took the target store".to_string(),
        ));
    }
    Ok(marker.store)
}

/// What the restore copied of each branch's indexes, and changed of its
/// registration.
#[derive(Debug, Default)]
struct Covered {
    indexes: HashSet<String>,
    /// Reasoning indexes copied, by branch key.
    reasoning: BTreeMap<String, BTreeSet<String>>,
    registrations: Registrations,
}

/// Returns with it how many commits of the history are erased.
async fn copy(
    manifest: Option<&Manifest>,
    plan: &Plan,
    copier: &mut Copier<'_>,
    lease: &LeaseKeeper,
) -> CopyResult<(Covered, usize)> {
    let heads: Vec<Head> = plan
        .branches
        .iter()
        .map(|branch| Head {
            branch,
            gained: branch.t,
        })
        .collect();
    let history = copier.copy_history(&heads).await?;
    let erased = copier
        .erasures
        .place(history.walked.iter().map(AsRef::as_ref));
    let copier = &*copier;
    if erased > 0 && !copier.dst.store.holds_erasures() {
        return Err(Error::Restore(NEEDS_FILES.to_string()).into());
    }
    rewind::take_back(copier, plan).await?;
    rewind::write_erasures(copier, plan, &history).await?;
    copier.copy_mappings(&plan.graph_sources).await?;
    let ledgers = gather(by_ledger(&plan.branches), LEDGERS, |branches| async move {
        let mut covered = Covered::default();
        for branch in branches {
            lease.confirm().await?;
            let tainted = copier.erasures.taints(plan, branch);
            copier.copy_settings(branch, !tainted).await?;
            if !tainted {
                copy_indexes(manifest, branch, copier, &mut covered).await?;
            }
        }
        Ok(covered)
    })
    .await?;
    let mut covered = Covered::default();
    for ledger in ledgers {
        covered.indexes.extend(ledger.indexes);
        covered.reasoning.extend(ledger.reasoning);
    }
    covered.registrations = rewind::registrations(copier, plan, &history).await?;
    Ok((covered, erased))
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
/// restore did not bring, and with the registrations it changed.
/// Deterministic, so a resumed restore installs the same bytes.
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
    let registrations = &covered.registrations;
    for (key, stored) in &registrations.live {
        register(&mut checkpoint.data.config, key, stored);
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
        for record in &dropped.branches {
            let key = format!("{}:{}@{instance}", dropped.name, record.branch);
            if let Some(stored) = registrations.dropped.get(&key) {
                let configs = dropped.configs.get_or_insert_default();
                let config = configs
                    .entry(record.branch.clone())
                    .or_insert_with(|| ConfigValue::new(1, None));
                let payload = config.payload.get_or_insert_default();
                payload.extra.insert(EXTRA_KEY.to_string(), stored.clone());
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

/// Set branch `key`'s registration, among configuration records in key
/// order.
fn register(configs: &mut Vec<(String, StoredConfig)>, key: &str, stored: &serde_json::Value) {
    let at = match configs.binary_search_by(|(id, _)| id.as_str().cmp(key)) {
        Ok(at) => at,
        Err(at) => {
            let unborn = StoredConfig {
                v: 1,
                payload: None,
            };
            configs.insert(at, (key.to_string(), unborn));
            at
        }
    };
    let payload = configs[at].1.payload.get_or_insert(StoredConfigPayload {
        default_context: None,
        config_id: None,
        extra: BTreeMap::new(),
    });
    payload
        .extra
        .insert(EXTRA_KEY.to_string(), CanonicalValue::from(stored));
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
