//! One backup run: take a checkpoint, copy what it reaches, publish it.
//!
//! A run registers a job in the repository and keeps it while it works. A
//! run that stops leaves the job behind; the next run takes it over once
//! its lease runs out and continues with the job's checkpoint, skipping
//! what the job's progress records say was copied. A required object that
//! is gone from the live store makes the run take a new checkpoint instead,
//! keeping what it copied.
//!
//! A branch the checkpoint describes as the newest published one did costs
//! nothing: its entry is carried over.
//!
//! Each run also brings the deployment's erasures up to date
//! ([`crate::erasures`]). Until the deployment has purged an erasure from a
//! branch's index, the index is left out: it may hold what was erased.

use fluree_db_api::retention::erasure::ErasedCommit;
use fluree_db_consensus::raft::checkpoint::{checkpoint_digest, NameServiceCheckpoint};
use fluree_db_core::{ContentId, StorageNamespace};
use futures::stream::{self, StreamExt, TryStreamExt};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::collect::{self, CollectReport};
use crate::copy::{gather, Copier, CopyCounts, CopyError, CopyResult, IndexOutcome};
use crate::erasures::{self, Erasures};
use crate::history::{Head, History};
use crate::missing::{self, MissingTransaction, Unlisted};
use crate::plan::{by_ledger, plan, BranchPlan, GraphSourcePlan, Plan};
use crate::progress::{Recorder, SEGMENT};
use crate::repo::{
    checkpoint_file_key, job_key, progress_prefix, seal_key, BranchEntry, CheckpointRef, Coverage,
    GraphSourceEntry, JobKind, JobRecord, LeaseKeeper, Manifest, Published, Repository, Source,
    FORMAT, OBJECTS, SEALS,
};
use crate::store::{Area, ObjectStore};
use crate::{keep_encrypted, now_ms, Cluster, Error, Result};

/// Ledgers copied side by side. Their objects share the copier's own limit
/// on transfers.
pub(crate) const LEDGERS: usize = 8;

/// Seals written at once.
const SEAL_WRITES: usize = 16;

#[derive(Debug, Clone)]
pub struct BackupOptions {
    /// New checkpoints a run may take before it gives up.
    pub max_recaptures: u32,
    /// How long to wait for a collection in progress to finish.
    pub wait_for_collection: Duration,
    /// Expire checkpoints and collect after publishing.
    pub collect: bool,
    /// Objects copied between two progress records.
    pub segment: usize,
    /// Stop copying after this long, with [`Error::TimeLimit`], and leave
    /// the job for the next run to continue at once. The run still
    /// finishes the transfers it has begun, so allow for those.
    pub time_limit: Option<Duration>,
    /// Back up an encrypted store into a repository that is not.
    pub allow_plaintext: bool,
}

impl Default for BackupOptions {
    fn default() -> Self {
        Self {
            max_recaptures: 5,
            wait_for_collection: Duration::from_secs(30 * 60),
            collect: true,
            segment: SEGMENT,
            time_limit: None,
            allow_plaintext: false,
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
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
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
    if !options.allow_plaintext {
        keep_encrypted(("the store", &*live), ("the repository", &**repo.store()))?;
    }
    let deadline = options.time_limit.map(|limit| Instant::now() + limit);
    let holder = ulid::Ulid::new().to_string().to_lowercase();
    collect::finish_abandoned(repo, &holder).await?;
    let patience = Instant::now() + options.wait_for_collection;
    let until = deadline.map_or(patience, |deadline| deadline.min(patience));
    let claimed = repo
        .claim_after_collection(JobKind::Backup, &holder, until)
        .await;
    let (job, resumed) = match claimed {
        Err(Error::Collecting) if is_past(deadline) => {
            return Err(Error::TimeLimit {
                job: None,
                objects: 0,
            })
        }
        claimed => claimed?,
    };
    let lease = LeaseKeeper::start(repo.clone(), job);
    let mut report = BackupReport {
        resumed,
        ..BackupReport::default()
    };
    let outcome = run(live, repo, cluster, options, deadline, &lease, &mut report).await;
    match outcome {
        Ok(()) => {}
        Err(e @ Error::TimeLimit { .. }) => {
            lease.release().await?;
            return Err(e);
        }
        // A store that failed may work on the next run, which resumes.
        Err(e @ (Error::Store(_) | Error::LeaseLost(_))) => return Err(e),
        Err(e) => {
            repo.finish_job(lease.job()).await?;
            return Err(e);
        }
    }
    drop(lease);
    if options.collect && !is_past(deadline) {
        report.expired = collect::expire(repo).await?;
        report.collected = collect::collect(repo, &holder).await?;
    }
    Ok(report)
}

fn is_past(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

async fn run(
    live: Arc<dyn ObjectStore>,
    repo: &Repository,
    cluster: &dyn Cluster,
    options: &BackupOptions,
    deadline: Option<Instant>,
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
                installing: None,
            });
    let state = repo.state().await?;
    let gaps = missing::listed(repo, state.missing_transactions.as_deref()).await?;
    let newest = state.checkpoints.last().cloned();
    let manifest = match &newest {
        Some(newest) => match repo.manifest(newest).await {
            Ok(manifest) => Some(manifest),
            Err(e @ Error::Store(_)) => return Err(e),
            Err(e) => {
                tracing::warn!(checkpoint = %newest.id, error = %e, "comparing with no checkpoint");
                None
            }
        },
        None => None,
    };
    let previous = Previous::of(manifest.as_ref());
    let recorder = Recorder::load(
        repo,
        lease,
        Arc::clone(repo.store()),
        progress_prefix(&job.id),
        options.segment,
    )
    .await?;
    // Nothing is sealed before the first checkpoint publishes.
    let seals = newest
        .as_ref()
        .map(|_| Area::new(Arc::clone(repo.store()), SEALS));
    let mut copier = Copier::new(
        Area::new(live, ""),
        Area::new(Arc::clone(repo.store()), OBJECTS),
        seals,
        recorder,
    );
    copier.deadline = deadline;
    copier.strays = true;
    copier.missing = Mutex::new(gaps);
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
                    report.missing_transactions = copier.missing_of(&plan);
                    report.not_copied = plan.not_copied;
                    let synced = erasures::sync(&copier.src, repo, &[], lease).await;
                    synced.map_err(erasures::failure)?;
                    repo.finish_job(&job).await?;
                    return Ok(());
                }
                let source = Source::Raft {
                    term: checkpoint.source.term,
                    index: checkpoint.source.index,
                };
                let checkpoint_ref = CheckpointRef::new(source, digest, now_ms());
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
        let mut plan = plan(&checkpoint)?;
        plan.recall(manifest.as_ref().map_or(&[], |m| &m.purged));

        // After the checkpoint, so what was erased of it by then is here.
        let copied = match follow_erasures(repo, &plan, &mut copier, lease).await {
            Ok(()) => copy_checkpoint(repo, cluster, &plan, &previous, &copier, lease).await,
            Err(e) => Err(e),
        };
        // Whatever ended the copy, the next one starts from what it did.
        let recorded = copier.recorder.flush().await;
        // Publishing runs to its end once begun, so it is not begun late.
        let copied = copied.and_then(|copied| copier.in_time().map(|()| copied));
        match copied {
            Ok(copied) => {
                report.copied = copier.stats.snapshot();
                report.recaptures = recaptures;
                report.branches = plan.branches.len();
                report.not_copied = plan.not_copied.clone();
                report.uncovered = copied.uncovered.clone();
                report.missing_transactions = copier.missing_of(&plan);
                recorded?;
                let manifest = Manifest {
                    previous: manifest.as_ref().map(|m| m.checkpoint.id.clone()),
                    purged: purged_requests(&plan, &copier.erasures),
                    ..manifest_of(&checkpoint_ref, &plan, copied.coverage, &copied.continues)
                };
                publish(repo, lease, &checkpoint_ref, copied.seal, &manifest).await?;
                report.published = Some(checkpoint_ref);
                return Ok(());
            }
            Err(CopyError::Missing(cause)) => {
                recorded?;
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
            Err(CopyError::OutOfTime) => {
                recorded?;
                return Err(Error::TimeLimit {
                    job: Some(job.id),
                    objects: copier.stats.snapshot().objects_written,
                });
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
#[derive(Default)]
struct Copied {
    /// Keys to seal.
    seal: Vec<String>,
    /// Which of each branch's indexes were copied, by branch key.
    coverage: HashMap<String, Coverage>,
    uncovered: Vec<UncoveredIndex>,
    /// Branches whose history goes on from the newest checkpoint's.
    continues: HashSet<String>,
}

/// Bring the repository's erasures up to date, for the copy to follow.
async fn follow_erasures(
    repo: &Repository,
    plan: &Plan,
    copier: &mut Copier<'_>,
    lease: &LeaseKeeper,
) -> CopyResult<()> {
    let known = erasures::sync(&copier.src, repo, &plan.activations, lease).await?;
    let unplaced: Vec<ErasedCommit> = known
        .chains()
        .filter(|chain| !chain.locations_known)
        .cloned()
        .collect();
    copier.erasures = Erasures::new(known);
    copier
        .erasures
        .locate(&copier.src, &unplaced, &plan.branches)
        .await
}

async fn copy_checkpoint(
    repo: &Repository,
    cluster: &dyn Cluster,
    plan: &Plan,
    previous: &Previous<'_>,
    copier: &Copier<'_>,
    lease: &LeaseKeeper,
) -> CopyResult<Copied> {
    let tainted: HashSet<&str> = plan
        .branches
        .iter()
        .filter(|branch| copier.erasures.taints(plan, branch))
        .map(|branch| branch.key.as_str())
        .collect();
    let tainted = &tainted;
    let (unchanged, changed): (Vec<&BranchPlan>, Vec<&BranchPlan>) = plan
        .branches
        .iter()
        .partition(|b| previous.holds(b) && !tainted.contains(b.key.as_str()));

    // Indexes first: the live system releases superseded ones.
    let mut copied = Copied::default();
    let ledgers = by_ledger(changed.iter().copied());
    let indexes = gather(&ledgers, LEDGERS, |branches| async move {
        let mut copied = Vec::new();
        for branch in branches {
            lease.confirm().await?;
            let indexes = if tainted.contains(branch.key.as_str()) {
                Indexes::left_out(branch, previous)
            } else {
                copy_indexes(branch, previous, copier).await?
            };
            copied.push((branch.key.as_str(), indexes));
        }
        Ok(copied)
    })
    .await?;
    for (key, indexes) in indexes.into_iter().flatten() {
        copied.seal.extend(indexes.seal);
        copied.coverage.insert(key.to_string(), indexes.coverage);
        copied.uncovered.extend(indexes.uncovered);
    }
    copied.uncovered.sort();

    let heads: Vec<Head> = changed
        .iter()
        .map(|branch| Head {
            branch,
            gained: branch.t - previous.t_of(branch),
        })
        .collect();
    let history = loop {
        let history = copier.copy_history(&heads).await?;
        if history.unlisted.is_empty() {
            break history;
        }
        // Walked again, what was copied costs no request.
        list_missing(repo, cluster, copier, lease, plan, &history.unlisted).await?;
    };
    copied
        .seal
        .extend(history.heads.values().map(ToString::to_string));
    let continues = changed
        .iter()
        .filter(|branch| previous.leads_to(branch, &history))
        .chain(&unchanged);
    copied
        .continues
        .extend(continues.map(|branch| branch.key.clone()));

    gather(&ledgers, LEDGERS, |branches| async move {
        lease.confirm().await?;
        for branch in branches {
            let schedule = !tainted.contains(branch.key.as_str());
            copier.copy_settings(branch, schedule).await?;
        }
        Ok(())
    })
    .await?;
    for branch in unchanged {
        let entry = previous.branches[branch.key.as_str()];
        copied
            .coverage
            .insert(branch.key.clone(), entry.coverage.clone());
    }

    let sources: Vec<&GraphSourcePlan> = plan
        .graph_sources
        .iter()
        .filter(|source| !previous.graph_sources.contains(&graph_source_entry(source)))
        .collect();
    copier.copy_mappings(&sources).await?;
    Ok(copied)
}

/// List the transactions of `unlisted` that the live store does not hold,
/// so a walk writes their commits without them.
///
/// A drop under way takes transactions from the store too, and so does the
/// purge of an erasure made since. A checkpoint taken now tells them apart:
/// while it still has the branch, and no other erasures, nothing is
/// deleting its history.
async fn list_missing(
    repo: &Repository,
    cluster: &dyn Cluster,
    copier: &Copier<'_>,
    lease: &LeaseKeeper,
    plan: &Plan,
    unlisted: &[Unlisted],
) -> CopyResult<()> {
    let now = self::plan(&parse(&cluster.checkpoint().await?)?)?;
    if now.activations != plan.activations {
        return Err(CopyError::Missing(unlisted[0].to_string()));
    }
    let (now, chains) = (chains(&now), chains(plan));
    if let Some(gone) = unlisted
        .iter()
        .find(|u| now.get(u.branch.as_str()) != chains.get(u.branch.as_str()))
    {
        return Err(CopyError::Missing(gone.to_string()));
    }
    let found = copier.still_missing(unlisted, &chains).await?;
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

/// Each branch's namespaces, by the branch's key.
fn chains(plan: &Plan) -> HashMap<&str, &[StorageNamespace]> {
    let branches = plan.branches.iter();
    branches
        .map(|b| (b.key.as_str(), b.chain.as_slice()))
        .collect()
}

/// What copying a branch's indexes came to.
#[derive(Default)]
struct Indexes {
    seal: Vec<String>,
    coverage: Coverage,
    uncovered: Vec<UncoveredIndex>,
}

impl Indexes {
    /// Of a branch whose indexes may hold what an erasure removed.
    fn left_out(branch: &BranchPlan, previous: &Previous<'_>) -> Self {
        let why = "an erasure reached it, and no checkpoint has shown it purged from the \
                   index: the cluster is not done, or the branch it was requested on is gone";
        let index = branch.index.iter().map(|_| None);
        let reasoning = branch.reasoning.iter().map(|(id, _)| Some(id.clone()));
        let uncovered = index
            .chain(reasoning)
            .map(|reasoning_index| UncoveredIndex {
                branch: branch.key.clone(),
                reasoning_index,
                why: why.to_string(),
            });
        Self {
            uncovered: uncovered.collect(),
            coverage: Coverage {
                base: previous.index_of(branch).map(|(base, _)| base.to_string()),
                ..Coverage::default()
            },
            ..Self::default()
        }
    }
}

async fn copy_indexes(
    branch: &BranchPlan,
    previous: &Previous<'_>,
    copier: &Copier<'_>,
) -> CopyResult<Indexes> {
    let mut copied = Indexes::default();
    let uncovered = |reasoning_index: Option<&String>, why| UncoveredIndex {
        branch: branch.key.clone(),
        reasoning_index: reasoning_index.cloned(),
        why,
    };
    if let Some((root, _)) = &branch.index {
        let base = previous.index_of(branch);
        if base == Some((root.to_string().as_str(), true)) {
            copied.coverage.index = true;
        } else {
            let prev = match base.and_then(|(base, _)| base.parse::<ContentId>().ok()) {
                Some(base) => copier.prev_index(&base, &branch.chain).await?,
                None => None,
            };
            match copier
                .copy_index(root, &branch.chain, prev.as_ref())
                .await?
            {
                IndexOutcome::Covered { seal } => {
                    copied.seal.extend(seal);
                    copied.coverage.index = true;
                }
                IndexOutcome::Uncovered(why) => {
                    tracing::warn!(branch = %branch.key, %why, "index not copied");
                    copied.uncovered.push(uncovered(None, why));
                    copied.coverage.base = base.map(|(base, _)| base.to_string());
                }
            }
        }
    }
    for (index_id, head) in &branch.reasoning {
        match copier.copy_reasoning(index_id, head, &branch.chain).await? {
            IndexOutcome::Covered { seal } => {
                copied.seal.extend(seal);
                copied.coverage.reasoning.push(index_id.clone());
            }
            IndexOutcome::Uncovered(why) => {
                tracing::warn!(branch = %branch.key, %index_id, %why, "reasoning index not copied");
                copied.uncovered.push(uncovered(Some(index_id), why));
            }
        }
    }
    Ok(copied)
}

/// The newest checkpoint, as the next one is compared with it.
#[derive(Default)]
struct Previous<'a> {
    branches: HashMap<&'a str, &'a BranchEntry>,
    /// The same entries, by the folder their objects are in.
    folders: HashMap<&'a str, &'a BranchEntry>,
    graph_sources: &'a [GraphSourceEntry],
}

impl<'a> Previous<'a> {
    fn of(manifest: Option<&'a Manifest>) -> Self {
        let Some(manifest) = manifest else {
            return Self::default();
        };
        let by = |name: fn(&BranchEntry) -> &str| {
            manifest.branches.iter().map(|b| (name(b), b)).collect()
        };
        Self {
            branches: by(|b| &b.key),
            folders: by(|b| &b.namespace),
            graph_sources: &manifest.graph_sources,
        }
    }

    /// Whether the repository already holds all of `branch`.
    fn holds(&self, branch: &BranchPlan) -> bool {
        self.branches.get(branch.key.as_str()).is_some_and(|entry| {
            branch.covered_by(&entry.coverage) && entry.fingerprint == branch.fingerprint()
        })
    }

    /// Whether `branch`, whose history is `walked`, goes on from the commit
    /// this checkpoint has for it.
    fn leads_to(&self, branch: &BranchPlan, walked: &History) -> bool {
        let Some(entry) = self.branches.get(branch.key.as_str()) else {
            return false;
        };
        let Some(commit) = &entry.commit else {
            return true;
        };
        entry.namespace == branch.chain[0].branch_prefix()
            && commit.parse().is_ok_and(|id: ContentId| {
                branch.commit.as_ref() == Some(&id)
                    || walked.sealed.contains(&id)
                    || walked.holds(&id, &branch.chain)
            })
    }

    /// Up to which commit the repository holds the branch's history, or
    /// that of the branch it came from.
    fn t_of(&self, branch: &BranchPlan) -> i64 {
        branch
            .chain
            .iter()
            .find_map(|ns| self.folders.get(ns.branch_prefix()))
            .map_or(0, |entry| entry.t)
    }

    /// The index root nearest `branch`'s that was copied, its own or the
    /// branch's it came from, and whether the newest checkpoint itself
    /// covers it. An older one may have been collected since.
    fn index_of(&self, branch: &BranchPlan) -> Option<(&'a str, bool)> {
        branch.chain.iter().find_map(|ns| {
            let entry = self.folders.get(ns.branch_prefix())?;
            match (&entry.index, &entry.coverage) {
                (Some(root), Coverage { index: true, .. }) => Some((root.as_str(), true)),
                (_, Coverage { base, .. }) => base.as_deref().map(|base| (base, false)),
            }
        })
    }
}

/// Seal what the run copied, write its manifest, and list the checkpoint.
/// Each write waits on the lease, so a run that was taken over writes
/// nothing more.
async fn publish(
    repo: &Repository,
    lease: &LeaseKeeper,
    checkpoint: &CheckpointRef,
    seal: Vec<String>,
    manifest: &Manifest,
) -> Result<()> {
    let job = lease.job();
    stream::iter(seal)
        .map(|key| async move {
            lease.confirm().await?;
            Ok::<_, Error>(repo.store().put(&seal_key(&key), b"{}").await?)
        })
        .buffer_unordered(SEAL_WRITES)
        .try_collect::<()>()
        .await?;
    lease.confirm().await?;
    let manifest = repo.put_manifest(manifest).await?;
    repo.store().sync().await?;
    let published = Published {
        id: checkpoint.id.clone(),
        source: checkpoint.source,
        digest: checkpoint.digest.clone(),
        manifest,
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

/// The erasure requests `plan` has as purged, of those that erased what
/// `erasures` holds.
fn purged_requests(plan: &Plan, erasures: &Erasures) -> Vec<String> {
    let steps = erasures.records.chains().flat_map(|chain| &chain.steps);
    let requests: BTreeSet<&String> = steps.map(|step| &step.request_id).collect();
    let purged = |request: &&String| plan.erasures.get(*request) == Some(&true);
    requests.into_iter().filter(purged).cloned().collect()
}

fn manifest_of(
    checkpoint: &CheckpointRef,
    plan: &Plan,
    mut coverage: HashMap<String, Coverage>,
    continues: &HashSet<String>,
) -> Manifest {
    Manifest {
        format: FORMAT,
        checkpoint: checkpoint.clone(),
        previous: None,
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
                continues: continues.contains(&b.key),
                index: b.index.as_ref().map(|(id, _)| id.to_string()),
                index_t: b.index.as_ref().map(|(_, t)| *t),
                fingerprint: b.fingerprint(),
                coverage: coverage.remove(&b.key).unwrap_or_default(),
            })
            .collect(),
        graph_sources: plan.graph_sources.iter().map(graph_source_entry).collect(),
        not_copied: plan.not_copied.clone(),
        purged: Vec::new(),
    }
}

fn graph_source_entry(source: &GraphSourcePlan) -> GraphSourceEntry {
    GraphSourceEntry {
        id: source.id.clone(),
        source_type: source.source_type.clone(),
        namespace: source.namespace.branch_prefix().to_string(),
        mappings: source.mappings.iter().map(ToString::to_string).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::Policy;
    use crate::store::tests::memory;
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

        let checkpoint = NameServiceCheckpoint::new(
            CheckpointSource { term: 1, index: 1 },
            CheckpointData::capture(NameServiceState::default()).unwrap(),
        );
        let checkpoint_ref = CheckpointRef::new(
            Source::Raft { term: 1, index: 1 },
            checkpoint_digest(&checkpoint.to_json()),
            now_ms(),
        );
        let plan = plan(&checkpoint).unwrap();
        let manifest = manifest_of(&checkpoint_ref, &plan, HashMap::new(), &HashSet::new());
        let seal = vec!["bk/main/commit/a.fcv2".to_string()];
        // The run wakes after the takeover, before its lease was confirmed.
        lease.forget_confirmation();
        let published = publish(&repo, &lease, &checkpoint_ref, seal, &manifest).await;
        assert!(
            matches!(published, Err(Error::LeaseLost(_))),
            "{published:?}"
        );
        assert!(repo.store().list(SEALS).await.unwrap().is_empty());
        assert!(repo.store().list("checkpoints/").await.unwrap().is_empty());
        assert!(repo.state().await.unwrap().checkpoints.is_empty());
    }
}
