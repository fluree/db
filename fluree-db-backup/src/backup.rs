//! One backup run: take a checkpoint, copy what it reaches, publish it.
//!
//! A run registers a job in the repository and keeps it while it works. A
//! run that stops leaves the job behind; the next run takes it over once
//! its lease runs out and continues from the job's checkpoint and walk
//! progress. A required object that is gone from the live store makes the
//! run take a new checkpoint instead, keeping what it copied.

use fluree_db_consensus::raft::checkpoint::{checkpoint_digest, NameServiceCheckpoint};
use fluree_db_core::{ContentId, StorageNamespace};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::collect::{self, CollectReport};
use crate::copy::{Copier, CopyCounts, CopyError, IndexOutcome, ProgressSink};
use crate::missing::{self, MissingTransaction, Unlisted};
use crate::plan::{plan, Plan};
use crate::repo::{
    checkpoint_file_key, coverage_key, job_key, manifest_key, progress_key, progress_prefix,
    seal_key, BranchEntry, CheckpointRef, Coverage, GraphSourceEntry, JobKind, JobRecord,
    LeaseKeeper, Manifest, Progress, Published, Repository, Vouched, FORMAT, OBJECTS, SEALS,
};
use crate::store::{Area, ObjectStore};
use crate::{now_ms, Cluster, Error, Result};

#[derive(Debug, Clone)]
pub struct BackupOptions {
    /// New checkpoints a run may take before it gives up.
    pub max_recaptures: u32,
    /// How long to wait for a collection in progress to finish.
    pub wait_for_collection: Duration,
    /// Expire checkpoints and collect after publishing.
    pub collect: bool,
    /// Commits a walk finishes between two progress records.
    pub segment_commits: usize,
}

impl Default for BackupOptions {
    fn default() -> Self {
        Self {
            max_recaptures: 5,
            wait_for_collection: Duration::from_secs(30 * 60),
            collect: true,
            segment_commits: crate::copy::SEGMENT_COMMITS,
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupReport {
    /// The checkpoint published, `None` when the deployment had not changed
    /// since the newest one.
    pub published: Option<CheckpointRef>,
    /// The run continued a job an earlier run left.
    pub resumed: bool,
    pub recaptures: u32,
    pub branches: usize,
    /// Indexes that were not copied. Their branches restore without them,
    /// to rebuild.
    pub uncovered: Vec<UncoveredIndex>,
    pub not_copied: Vec<String>,
    /// Transactions the store did not hold, now or in an earlier backup.
    /// Their commits are in the backup without them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing_transactions: Vec<MissingTransaction>,
    pub copied: CopyCounts,
    pub expired: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collected: Option<CollectReport>,
}

/// An index of a branch that was not copied, and why.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UncoveredIndex {
    pub branch: String,
    /// The reasoning index it is; `None` for the branch's own index.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_index: Option<String>,
    pub why: String,
}

/// Back up the deployment `cluster` checkpoints, whose objects are in
/// `live`, into `repo`.
pub async fn run_backup(
    live: Arc<dyn ObjectStore>,
    repo: &Repository,
    cluster: &dyn Cluster,
    options: &BackupOptions,
) -> Result<BackupReport> {
    let holder = ulid::Ulid::new().to_string().to_lowercase();
    collect::finish_abandoned(repo, &holder).await?;
    let (job, resumed) = claim_backup(repo, &holder, options.wait_for_collection).await?;
    let lease = LeaseKeeper::start(repo.clone(), job);
    let mut report = BackupReport {
        resumed,
        ..BackupReport::default()
    };
    let outcome = run(live, repo, cluster, options, &lease, &mut report).await;
    match outcome {
        Ok(()) => {}
        // A store that failed may work on the next run, which resumes.
        Err(e @ (Error::Store(_) | Error::LeaseLost(_))) => return Err(e),
        Err(e) => {
            repo.finish_job(lease.job()).await?;
            return Err(e);
        }
    }
    drop(lease);
    if options.collect {
        report.expired = collect::expire(repo).await?;
        report.collected = collect::collect(repo, &holder).await?;
    }
    Ok(report)
}

/// Register the run's backup job, or take over one a stopped run left,
/// once no collection is registered.
async fn claim_backup(
    repo: &Repository,
    holder: &str,
    wait: Duration,
) -> Result<(crate::repo::Job, bool)> {
    let deadline = std::time::Instant::now() + wait;
    loop {
        let claimed = repo
            .claim_job(JobKind::Backup, holder, |state, _| {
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

async fn run(
    live: Arc<dyn ObjectStore>,
    repo: &Repository,
    cluster: &dyn Cluster,
    options: &BackupOptions,
    lease: &LeaseKeeper,
    report: &mut BackupReport,
) -> Result<()> {
    let job = lease.job().clone();
    let mut record: JobRecord =
        repo.get_json(&job_key(&job.id))
            .await?
            .unwrap_or_else(|| JobRecord {
                id: job.id.clone(),
                kind: JobKind::Backup,
                checkpoint: None,
                recaptures: 0,
                operation: None,
                installed_at_index: None,
            });
    let state = repo.state().await?;
    let mut gaps = missing::listed(repo, state.missing_transactions.as_deref()).await?;
    let newest = state.checkpoints.last().cloned();
    let mut recaptures = 0;
    loop {
        lease.confirm().await?;
        let (checkpoint_ref, bytes) = match &record.checkpoint {
            Some(checkpoint_ref) => match repo
                .checkpoint_file(&checkpoint_ref.id, &checkpoint_ref.digest)
                .await
            {
                Ok(bytes) => (checkpoint_ref.clone(), bytes),
                Err(e @ Error::Store(_)) => return Err(e),
                // The job's own checkpoint is gone or damaged: take another.
                Err(e) => {
                    tracing::warn!(error = %e, "taking a new checkpoint");
                    record.checkpoint = None;
                    lease.put_json(&job_key(&job.id), &record).await?;
                    continue;
                }
            },
            None => {
                let bytes = cluster.checkpoint().await?;
                let digest = checkpoint_digest(&bytes);
                let checkpoint = parse(&bytes)?;
                if newest.as_ref().is_some_and(|n| n.digest == digest) {
                    let plan = plan(&checkpoint)?;
                    report.branches = plan.branches.len();
                    report.missing_transactions = missing::of(&plan, &gaps);
                    report.not_copied = plan.not_copied;
                    repo.finish_job(&job).await?;
                    return Ok(());
                }
                let checkpoint_ref = CheckpointRef::new(
                    checkpoint.source.term,
                    checkpoint.source.index,
                    digest,
                    now_ms(),
                );
                let key = checkpoint_file_key(&checkpoint_ref.id);
                match repo.store().get(&key).await? {
                    None => repo.store().put(&key, &bytes).await?,
                    Some(stored) if stored == bytes => {}
                    Some(_) => {
                        return Err(Error::Corrupt {
                            key,
                            message: "holds another checkpoint".to_string(),
                        })
                    }
                }
                record.checkpoint = Some(checkpoint_ref.clone());
                lease.put_json(&job_key(&job.id), &record).await?;
                (checkpoint_ref, bytes)
            }
        };
        let checkpoint = parse(&bytes)?;
        let plan = plan(&checkpoint)?;

        let mut copier = Copier::new(
            Area::new(Arc::clone(&live), ""),
            Area::new(Arc::clone(repo.store()), OBJECTS),
            Some(Area::new(Arc::clone(repo.store()), SEALS)),
        );
        copier.segment_commits = options.segment_commits.max(1);
        copier.revisit = report.resumed || recaptures > 0;
        copier.missing = Mutex::new(std::mem::take(&mut gaps));
        let copied = copy_checkpoint(
            repo,
            cluster,
            &checkpoint_ref,
            &plan,
            newest.as_ref(),
            &copier,
            lease,
        )
        .await;
        gaps = std::mem::take(&mut *copier.missing.lock().unwrap());
        match copied {
            Ok(copied) => {
                report.copied = copier.stats.snapshot();
                report.recaptures = recaptures;
                report.branches = plan.branches.len();
                report.not_copied = plan.not_copied.clone();
                report.missing_transactions = missing::of(&plan, &gaps);
                report.uncovered = copied.uncovered.clone();
                publish(repo, lease, &checkpoint_ref, &plan, copied).await?;
                report.published = Some(checkpoint_ref);
                return Ok(());
            }
            Err(CopyError::Missing(cause)) => {
                recaptures += 1;
                tracing::info!(%cause, recaptures, "taking a new checkpoint");
                if recaptures > options.max_recaptures {
                    return Err(Error::NoConsistentCheckpoint {
                        attempts: recaptures,
                        cause,
                    });
                }
                record.checkpoint = None;
                record.recaptures += 1;
                lease.put_json(&job_key(&job.id), &record).await?;
            }
            Err(CopyError::Fatal(e)) => return Err(e),
        }
    }
}

fn parse(bytes: &[u8]) -> Result<NameServiceCheckpoint> {
    NameServiceCheckpoint::from_json(bytes)
        .map_err(|e| Error::Cluster(format!("the checkpoint cannot be read: {e}")))
}

/// What a copy leaves to publish.
pub(crate) struct Copied {
    /// Keys to seal, dependencies first.
    seal: Vec<String>,
    coverage: Vec<Coverage>,
    uncovered: Vec<UncoveredIndex>,
}

pub(crate) fn chains(plan: &Plan) -> HashMap<String, Vec<StorageNamespace>> {
    plan.branches
        .iter()
        .map(|b| (b.key.clone(), b.chain.clone()))
        .collect()
}

async fn copy_checkpoint(
    repo: &Repository,
    cluster: &dyn Cluster,
    checkpoint: &CheckpointRef,
    plan: &Plan,
    newest: Option<&Published>,
    copier: &Copier,
    lease: &LeaseKeeper,
) -> std::result::Result<Copied, CopyError> {
    // The newest checkpoint's indexes, to copy only what changed since.
    let previous = match newest {
        Some(newest) => match repo.manifest(&newest.id).await {
            Ok(manifest) => Some(manifest),
            Err(e @ Error::Store(_)) => return Err(e.into()),
            Err(e) => {
                tracing::warn!(checkpoint = %newest.id, error = %e, "copying indexes in full");
                None
            }
        },
        None => None,
    };
    let mut copied = Copied {
        seal: Vec::new(),
        coverage: Vec::new(),
        uncovered: Vec::new(),
    };

    // Indexes first: the live system releases superseded ones.
    for branch in &plan.branches {
        lease.confirm().await?;
        let mut coverage = Coverage {
            key: branch.key.clone(),
            index: None,
            reasoning: Vec::new(),
        };
        if let Some((root, _)) = &branch.index {
            let prev = match &previous {
                Some(previous) => {
                    prev_root(repo, previous, &branch.key, copier, &branch.chain).await?
                }
                None => None,
            };
            match copier
                .copy_index(root, &branch.chain, prev.as_ref())
                .await?
            {
                IndexOutcome::Covered { seal } => {
                    copied.seal.extend(seal);
                    coverage.index = Some(root.to_string());
                }
                IndexOutcome::Uncovered(why) => {
                    tracing::warn!(branch = %branch.key, %why, "index not copied");
                    copied.uncovered.push(UncoveredIndex {
                        branch: branch.key.clone(),
                        reasoning_index: None,
                        why,
                    });
                }
            }
        }
        for (index_id, head) in &branch.reasoning {
            match copier.copy_reasoning(index_id, head, &branch.chain).await? {
                IndexOutcome::Covered { seal } => {
                    copied.seal.extend(seal);
                    coverage.reasoning.push(index_id.clone());
                }
                IndexOutcome::Uncovered(why) => {
                    tracing::warn!(branch = %branch.key, %index_id, %why, "reasoning index not copied");
                    copied.uncovered.push(UncoveredIndex {
                        branch: branch.key.clone(),
                        reasoning_index: Some(index_id.clone()),
                        why,
                    });
                }
            }
        }
        if coverage.index.is_some() || !coverage.reasoning.is_empty() {
            copied.coverage.push(coverage);
        }
    }

    // Commit history, resuming from the job's progress.
    let mut sink = JobProgress {
        repo,
        lease,
        job: &lease.job().id,
        checkpoint: &checkpoint.id,
        next: 0,
    };
    let (mut frontier, mut done) = match sink.load().await? {
        Some(resumed) => resumed,
        None => (plan.heads(), HashSet::new()),
    };
    let chains = chains(plan);
    loop {
        let unlisted = copier
            .walk_commits(frontier, &chains, &mut done, &mut sink)
            .await?;
        if unlisted.is_empty() {
            break;
        }
        list_missing(repo, cluster, copier, lease, &chains, &unlisted).await?;
        frontier = unlisted.into_iter().map(|u| (u.commit, u.branch)).collect();
    }

    for branch in &plan.branches {
        lease.confirm().await?;
        for config in &branch.configs {
            copier.ensure(config, &branch.chain).await?;
        }
        if let Some(retention) = &branch.retention {
            copier.copy_retention(retention, &branch.chain).await?;
        }
        if let Some(commit) = &branch.commit {
            copied
                .seal
                .push(copier.ensure(commit, &branch.chain).await?);
        }
    }
    for source in &plan.graph_sources {
        for mapping in &source.mappings {
            copier
                .ensure(mapping, std::slice::from_ref(&source.namespace))
                .await?;
        }
    }
    Ok(copied)
}

/// List the transactions of `unlisted` that the live store does not hold,
/// so a walk writes their commits without them.
///
/// A drop under way takes transactions from the store too. A checkpoint
/// taken now tells the two apart: while it still has the branch, nothing is
/// deleting its history.
async fn list_missing(
    repo: &Repository,
    cluster: &dyn Cluster,
    copier: &Copier,
    lease: &LeaseKeeper,
    chains: &HashMap<String, Vec<StorageNamespace>>,
    unlisted: &[Unlisted],
) -> std::result::Result<(), CopyError> {
    let now = self::chains(&plan(&parse(&cluster.checkpoint().await?)?)?);
    if let Some(gone) = unlisted
        .iter()
        .find(|u| now.get(&u.branch) != chains.get(&u.branch))
    {
        return Err(CopyError::Missing(gone.to_string()));
    }
    let found = copier.still_missing(unlisted, chains).await?;
    if found.is_empty() {
        // They are back, so the store changed under the walk. Walking again
        // here would have no end over a store that keeps changing its answer.
        return Err(CopyError::Missing(unlisted[0].to_string()));
    }
    tracing::warn!(
        transactions = found.len(),
        first = %unlisted[0],
        "backing up commits without their transactions"
    );
    let mut gaps = copier.missing.lock().unwrap().clone();
    gaps.extend(found);
    missing::list(repo, lease, &gaps).await?;
    *copier.missing.lock().unwrap() = gaps;
    Ok(())
}

/// The sealed root `previous` holds for `branch`, to diff against: the
/// root its manifest names, when its coverage vouches for it.
async fn prev_root(
    repo: &Repository,
    previous: &Manifest,
    branch: &str,
    copier: &Copier,
    chain: &[StorageNamespace],
) -> Result<Option<crate::copy::PrevIndex>> {
    let Some(root) = previous
        .branches
        .iter()
        .find(|b| b.key == branch)
        .and_then(|b| b.index.as_deref())
        .and_then(|r| r.parse::<ContentId>().ok())
    else {
        return Ok(None);
    };
    match repo
        .vouched(&previous.checkpoint.id, branch, Some(&root))
        .await?
    {
        Vouched::Covered { index: true, .. } => copier.prev_index(&root, chain).await,
        _ => Ok(None),
    }
}

/// Seal what the run copied, record its coverage and manifest, and list
/// the checkpoint. Each write waits on the lease, so a run that was taken
/// over writes nothing more.
async fn publish(
    repo: &Repository,
    lease: &LeaseKeeper,
    checkpoint: &CheckpointRef,
    plan: &Plan,
    copied: Copied,
) -> Result<()> {
    let job = lease.job();
    for key in &copied.seal {
        lease.confirm().await?;
        repo.store().put(&seal_key(key), b"{}").await?;
    }
    for coverage in &copied.coverage {
        lease
            .put_json(&coverage_key(&checkpoint.id, &coverage.key), coverage)
            .await?;
    }
    lease.confirm().await?;
    repo.create_json(&manifest_key(&checkpoint.id), &manifest(checkpoint, plan))
        .await?;
    repo.store().sync().await?;
    let published = Published {
        id: checkpoint.id.clone(),
        term: checkpoint.term,
        index: checkpoint.index,
        digest: checkpoint.digest.clone(),
        captured_at_ms: checkpoint.captured_at_ms,
        published_at_ms: now_ms(),
    };
    repo.update(|state| {
        state.check_held(job)?;
        state.jobs.retain(|j| j.id != job.id);
        if !state.checkpoints.iter().any(|c| c.id == published.id) {
            state.checkpoints.push(published.clone());
        }
        Ok(())
    })
    .await?;
    repo.remove_job_files(&job.id).await
}

fn manifest(checkpoint: &CheckpointRef, plan: &Plan) -> Manifest {
    Manifest {
        format: FORMAT,
        checkpoint: checkpoint.clone(),
        written_by: format!("fluree {}", env!("CARGO_PKG_VERSION")),
        branches: plan
            .branches
            .iter()
            .map(|b| BranchEntry {
                key: b.key.clone(),
                ledger: b.ledger.clone(),
                branch: b.branch.clone(),
                dropped: b.dropped.clone(),
                root: b.chain[0].root().to_string(),
                namespace: b.chain[0].branch_prefix().to_string(),
                commit: b.commit.as_ref().map(ToString::to_string),
                t: b.t,
                index: b.index.as_ref().map(|(id, _)| id.to_string()),
                index_t: b.index.as_ref().map(|(_, t)| *t),
            })
            .collect(),
        graph_sources: plan
            .graph_sources
            .iter()
            .map(|g| GraphSourceEntry {
                id: g.id.clone(),
                source_type: g.source_type.clone(),
                mappings: g.mappings.iter().map(ToString::to_string).collect(),
            })
            .collect(),
        not_copied: plan.not_copied.clone(),
    }
}

/// A backup job's walk progress, as segments in the repository.
struct JobProgress<'a> {
    repo: &'a Repository,
    lease: &'a LeaseKeeper,
    job: &'a str,
    checkpoint: &'a str,
    next: u32,
}

impl JobProgress<'_> {
    /// The frontier and finished commits the job's segments record.
    async fn load(&mut self) -> Result<Option<(Vec<(ContentId, String)>, HashSet<String>)>> {
        let mut keys = self
            .repo
            .store()
            .list(&progress_prefix(self.job, self.checkpoint))
            .await?;
        keys.sort();
        let mut done = HashSet::new();
        let mut frontier = None;
        for key in &keys {
            let Some(progress) = self.repo.get_json::<Progress>(key).await? else {
                continue;
            };
            let parse = |id: &str| {
                id.parse::<ContentId>().map_err(|_| Error::Corrupt {
                    key: key.clone(),
                    message: format!("{id} is not an id"),
                })
            };
            done.extend(progress.done);
            frontier = Some(
                progress
                    .frontier
                    .iter()
                    .map(|f| Ok((parse(&f.commit)?, f.branch.clone())))
                    .collect::<Result<Vec<_>>>()?,
            );
            self.next += 1;
        }
        Ok(frontier.map(|f| (f, done)))
    }
}

#[async_trait::async_trait]
impl ProgressSink for JobProgress<'_> {
    async fn segment(&mut self, progress: Progress) -> Result<()> {
        let key = progress_key(self.job, self.checkpoint, self.next);
        self.lease.put_json(&key, &progress).await?;
        self.next += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::Policy;
    use crate::store::tests::memory;
    use fluree_db_consensus::raft::checkpoint::CHECKPOINT_FORMAT;
    use fluree_db_consensus::raft::state_machine::{
        CheckpointData, CheckpointSource, NameServiceState,
    };

    #[tokio::test]
    async fn a_run_taken_over_before_it_publishes_writes_nothing() {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let (job, _) = repo
            .claim_job(JobKind::Backup, "run-a", |_, _| Ok(()))
            .await
            .unwrap();
        let lease = LeaseKeeper::start(repo.clone(), job);
        repo.update(|state| {
            state.jobs[0].holder = "run-b".to_string();
            Ok(())
        })
        .await
        .unwrap();

        let checkpoint = NameServiceCheckpoint {
            format: CHECKPOINT_FORMAT,
            source: CheckpointSource { term: 1, index: 1 },
            data: CheckpointData::capture(NameServiceState::default()).unwrap(),
        };
        let checkpoint_ref =
            CheckpointRef::new(1, 1, checkpoint_digest(&checkpoint.to_json()), now_ms());
        let copied = Copied {
            seal: vec!["bk/main/commit/a.fcv2".to_string()],
            coverage: vec![Coverage {
                key: "bk:main".to_string(),
                index: None,
                reasoning: vec!["r".to_string()],
            }],
            uncovered: Vec::new(),
        };
        // The run wakes after the takeover, before its lease was confirmed.
        lease.forget_confirmation();
        let published = publish(
            &repo,
            &lease,
            &checkpoint_ref,
            &plan(&checkpoint).unwrap(),
            copied,
        )
        .await;
        assert!(
            matches!(published, Err(Error::LeaseLost(_))),
            "{published:?}"
        );
        assert!(repo.store().list(SEALS).await.unwrap().is_empty());
        assert!(repo.store().list("checkpoints/").await.unwrap().is_empty());
        assert!(repo.state().await.unwrap().checkpoints.is_empty());
    }
}
