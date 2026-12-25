//! The backup repository: its layout, and the state object that decides
//! what is published.
//!
//! | Key | Holds |
//! |---|---|
//! | `state.json` | Policy, published checkpoints, pins, registered jobs. Changed only by conditional replace. |
//! | `objects/<live key>` | Objects, at their live key, their bytes checked against the content id. |
//! | `seals/<live key>` | Seal of a checkpoint head: everything beneath it is present and verified. |
//! | `checkpoints/<id>/checkpoint.json` | The checkpoint file as captured. |
//! | `checkpoints/<id>/manifest-<digest>.json` | What the checkpoint holds, per branch, and which of its indexes were copied and verified. |
//! | `missing/<digest>.json` | The transactions the live store did not hold, by commit. |
//! | `erasures/<digest>.json` | The objects that hold the erasures and removals known here; see [`crate::known`]. |
//! | `jobs/<id>.json`, `jobs/<id>/progress/...` | A job in progress and its walk progress. |
//!
//! A checkpoint is published when `state.json` lists it; nothing else
//! publishes it. The state names the checkpoint's file and manifest, and the
//! list of what holds the erasures, by digest, so none is trusted further
//! than its bytes.
//!
//! A repository with a key encrypts everything in it, `state.json` included.

use crate::known::Known;
use crate::plan::BranchPlan;
use crate::restore::RestoreReport;
use crate::store::ObjectStore;
use crate::{now_ms, Error, Result};
use fluree_db_api::retention::erasure::{records::ErasureRecords, ErasedCommit, Verifier};
use fluree_db_consensus::raft::checkpoint::checkpoint_digest;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The repository format this release reads and writes.
pub const FORMAT: u32 = 2;

pub(crate) const STATE_KEY: &str = "state.json";
pub(crate) const OBJECTS: &str = "objects/";
pub(crate) const SEALS: &str = "seals/";
pub(crate) const CHECKPOINTS: &str = "checkpoints/";
pub(crate) const JOBS: &str = "jobs/";
pub(crate) const ERASURES: &str = "erasures/";
pub(crate) const MISSING: &str = "missing/";

/// How long a job's holder may go without renewing before another run may
/// take the job over.
pub(crate) const LEASE: Duration = Duration::from_secs(10 * 60);

/// How often a holder renews its lease.
pub(crate) const RENEW_EVERY: Duration = Duration::from_secs(2 * 60);

/// How long a holder acts on its lease before confirming it again: before
/// it deletes or writes job state.
pub(crate) const CONFIRM_AFTER: Duration = Duration::from_secs(30);

/// How many lost races a state update retries.
const UPDATE_ATTEMPTS: usize = 32;

/// How often a job waiting for a collection looks whether it has finished.
const COLLECTION_POLL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Policy {
    /// How many days back a restore can reach: a checkpoint expires once
    /// the checkpoint after it was captured longer ago than this. `None`
    /// keeps every checkpoint. The newest checkpoint never expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_days: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoState {
    pub format: u32,
    /// Advanced by every update.
    pub generation: u64,
    pub policy: Policy,
    /// Published checkpoints, oldest first.
    pub checkpoints: Vec<Published>,
    /// Checkpoints a restore is reading, which cannot expire.
    pub pins: Vec<Pin>,
    pub jobs: Vec<Job>,
    /// Checkpoints that expired, whose objects collection has not yet
    /// looked at.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expired: Vec<Published>,
    /// `None` until a run has looked for erasures and removals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub erasures: Option<ErasureState>,
    /// Digest of the list of transactions the live store did not hold;
    /// see [`crate::missing`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_transactions: Option<String>,
}

/// How far the repository follows the deployment's erasures and removals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErasureState {
    /// Everything the deployment erased or removed before this is known
    /// here, and applied to every restore.
    pub synced_at_ms: i64,
    /// Erased commits known here.
    pub commits: usize,
    /// Names every erasure known here; `None` when there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<String>,
    /// Digest of the list of the objects that hold them, and the removals.
    /// `None` when there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<String>,
    /// Names the erasures that nothing was left here to delete of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purged: Option<String>,
}

/// A name for every chain `records` holds, wherever their originals are.
/// `None` when there is none.
pub(crate) fn name_of(records: &ErasureRecords) -> Option<String> {
    let mut chains: Vec<String> = records.chains().map(ErasedCommit::digest).collect();
    chains.sort();
    (!chains.is_empty()).then(|| hex::encode(Sha256::digest(chains.join("\n"))))
}

impl ErasureState {
    /// Whether the repository may still hold something erased.
    pub(crate) fn unpurged(&self) -> bool {
        self.known != self.purged
    }
}

impl RepoState {
    /// The list of what holds the erasures and removals; see
    /// [`ErasureState::records`].
    pub(crate) fn erasure_list(&self) -> Option<&str> {
        self.erasures.as_ref()?.records.as_deref()
    }

    /// Record that `known`, listed as `list`, is all the repository holds,
    /// everything the deployment had recorded by `synced_at_ms` included.
    pub(crate) fn synced(&mut self, synced_at_ms: i64, known: &Known, list: Option<String>) {
        let before = self.erasures.take();
        self.erasures = Some(ErasureState {
            synced_at_ms: before
                .as_ref()
                .map_or(synced_at_ms, |b| b.synced_at_ms.max(synced_at_ms)),
            commits: known.records.len(),
            known: name_of(&known.records),
            records: list,
            purged: before.and_then(|b| b.purged),
        });
    }

    /// Fails unless `job` is registered and still held by its holder.
    pub(crate) fn check_held(&self, job: &Job) -> Result<()> {
        if self
            .jobs
            .iter()
            .any(|j| j.id == job.id && j.holder == job.holder)
        {
            Ok(())
        } else {
            Err(Error::LeaseLost(job.id.clone()))
        }
    }
}

/// Where in a deployment's history a checkpoint was captured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum Source {
    /// A Raft group's nameservice, as of this applied log entry.
    Raft { term: u64, index: u64 },
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Raft { term, index } => write!(f, "term {term}, index {index}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Published {
    pub id: String,
    pub source: Source,
    /// SHA-256 of the checkpoint file.
    pub digest: String,
    /// SHA-256 of the manifest.
    pub manifest: String,
    pub captured_at_ms: i64,
    pub published_at_ms: i64,
}

impl Published {
    pub(crate) fn checkpoint(&self) -> CheckpointRef {
        CheckpointRef {
            id: self.id.clone(),
            source: self.source,
            digest: self.digest.clone(),
            captured_at_ms: self.captured_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pin {
    pub job: String,
    pub checkpoint: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JobKind {
    Backup,
    Restore,
    Collect,
    /// Bringing the erasures up to date between backups.
    Sync,
}

impl JobKind {
    /// Whether a job of this kind, left by a run that stopped, is finished
    /// by whichever run comes next. A sync is not: it has nothing to
    /// resume.
    pub(crate) fn resumes(self) -> bool {
        !matches!(self, Self::Sync)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: String,
    pub kind: JobKind,
    /// The run holding the job.
    pub holder: String,
    pub lease_until_ms: i64,
    pub started_at_ms: i64,
}

impl Job {
    pub fn lease_live(&self, now: i64) -> bool {
        self.lease_until_ms > now
    }
}

/// The checkpoint a job or manifest refers to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointRef {
    pub id: String,
    pub source: Source,
    pub digest: String,
    pub captured_at_ms: i64,
}

impl CheckpointRef {
    /// Checkpoint ids sort by capture time, and name the file they hold.
    pub fn new(source: Source, digest: String, captured_at_ms: i64) -> Self {
        let id = format!("{captured_at_ms:015}-{}", &digest[..16.min(digest.len())]);
        Self {
            id,
            source,
            digest,
            captured_at_ms,
        }
    }
}

/// What a published checkpoint holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format: u32,
    pub checkpoint: CheckpointRef,
    /// The checkpoint that was the newest before this one, when its
    /// manifest could be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<String>,
    /// The release that wrote it.
    pub written_by: String,
    pub branches: Vec<BranchEntry>,
    pub graph_sources: Vec<GraphSourceEntry>,
    /// What the checkpoint names but the repository does not hold.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub not_copied: Vec<String>,
    /// The erasure requests that this checkpoint or one before it showed
    /// purged; see [`Plan::recall`](crate::plan::Plan::recall).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purged: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchEntry {
    /// Names the branch within the checkpoint; see [`crate::plan`].
    pub key: String,
    pub ledger: String,
    pub branch: String,
    /// Set for a soft-dropped ledger's branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<String>,
    /// The folder of the ledger's objects.
    pub root: String,
    /// Where the branch's own objects live.
    pub namespace: String,
    /// Absent for a branch with no commit yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    pub t: i64,
    /// Whether its history is known to go on from the commit that the
    /// checkpoint before this one has for the branch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub continues: bool,
    /// The index the nameservice names. Usable when `coverage` has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_t: Option<i64>,
    /// Digest of everything the checkpoint names for the branch; see
    /// [`BranchPlan::fingerprint`]. A later checkpoint with the same one
    /// needs no copying.
    pub fingerprint: String,
    pub coverage: Coverage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphSourceEntry {
    pub id: String,
    pub source_type: String,
    /// Where its mappings live.
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mappings: Vec<String>,
}

/// Which of a branch's indexes were copied and verified.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    /// The entry's `index` was.
    pub index: bool,
    /// Reasoning indexes whose head generation was, by index id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasoning: Vec<String>,
    /// When `index` is not covered: the newest root of the branch an
    /// earlier checkpoint covered, for the next backup to diff against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
}

/// A job's record: what a run that resumes it needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobRecord {
    pub id: String,
    pub kind: JobKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointRef>,
    /// New checkpoints taken since the last one that published.
    #[serde(default)]
    pub recaptures: u32,
    /// A restore's target operation id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// What a restore last asked its cluster to install. Whether the
    /// cluster did, only the cluster can say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installing: Option<Install>,
}

/// A checkpoint a restore gave its cluster to install.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Install {
    /// What the restore reports once it is installed, but for where.
    pub report: RestoreReport,
    /// The erasures applied to it, as [`ErasureState::known`] names them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<String>,
}

/// A segment of a job's progress: what it copied and verified since the
/// segment before.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub commits: Vec<CopiedCommit>,
    /// The live keys of the other objects.
    pub objects: Vec<String>,
}

impl Progress {
    pub(crate) fn len(&self) -> usize {
        self.commits.len() + self.objects.len()
    }

    pub(crate) fn append(&mut self, other: Self) {
        self.commits.extend(other.commits);
        self.objects.extend(other.objects);
    }
}

/// A commit copied together with its transaction. Its parents may not be.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopiedCommit {
    /// Its live key.
    pub key: String,
    pub parents: Vec<String>,
}

pub(crate) fn checkpoint_file_key(id: &str) -> String {
    format!("{CHECKPOINTS}{id}/checkpoint.json")
}

pub(crate) fn manifest_key(id: &str, digest: &str) -> String {
    format!("{CHECKPOINTS}{id}/manifest-{digest}.json")
}

pub(crate) fn job_key(id: &str) -> String {
    format!("{JOBS}{id}.json")
}

pub(crate) fn job_dir(id: &str) -> String {
    format!("{JOBS}{id}/")
}

pub(crate) fn progress_prefix(job: &str) -> String {
    format!("{JOBS}{job}/progress/")
}

/// Where a restore job records what it copied into the store marked `store`.
pub(crate) fn progress_into(job: &str, store: &str) -> String {
    format!("{}{store}/", progress_prefix(job))
}

/// A segment of the progress under `prefix`.
pub(crate) fn progress_key(prefix: &str, n: u32) -> String {
    format!("{prefix}{n:08}.json")
}

pub(crate) fn seal_key(live_key: &str) -> String {
    format!("{SEALS}{live_key}")
}

#[derive(Debug, Clone)]
pub struct Repository {
    store: Arc<dyn ObjectStore>,
    /// Checks the proofs of an erasure before its originals are deleted.
    verifier: Arc<Verifier>,
}

impl Repository {
    /// Initialize an empty repository at `store`.
    pub async fn init(store: Arc<dyn ObjectStore>, policy: Policy) -> Result<Self> {
        let state = RepoState {
            format: FORMAT,
            generation: 0,
            policy,
            checkpoints: Vec::new(),
            pins: Vec::new(),
            jobs: Vec::new(),
            expired: Vec::new(),
            erasures: None,
            missing_transactions: None,
        };
        if !store.replace(STATE_KEY, None, to_json(&state)).await? {
            return Err(Error::AlreadyInitialized);
        }
        Ok(Self::over(store))
    }

    fn over(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            verifier: Arc::default(),
        }
    }

    /// Check proofs with `verifier` in place of this release's, for tests
    /// that prove without a prover.
    #[doc(hidden)]
    pub fn with_verifier(self, verifier: Arc<Verifier>) -> Self {
        Self { verifier, ..self }
    }

    pub(crate) fn verifier(&self) -> &Arc<Verifier> {
        &self.verifier
    }

    /// Open the repository at `store`.
    pub async fn open(store: Arc<dyn ObjectStore>) -> Result<Self> {
        let repo = Self::over(store);
        repo.state().await?;
        Ok(repo)
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub async fn state(&self) -> Result<RepoState> {
        Ok(self.read_state().await?.0)
    }

    async fn read_state(&self) -> Result<(RepoState, Vec<u8>)> {
        let bytes = self
            .store
            .get(STATE_KEY)
            .await?
            .ok_or(Error::NotInitialized)?;
        if bytes.starts_with(fluree_db_crypto::MAGIC) {
            return Err(Error::NeedsKey);
        }
        let state: RepoState = from_json(STATE_KEY, &bytes)?;
        if state.format != FORMAT {
            return Err(Error::UnsupportedFormat(state.format));
        }
        Ok((state, bytes))
    }

    /// Apply `change` to the state and write it back if nothing else wrote
    /// it meanwhile, retrying on a lost race. An error from `change` writes
    /// nothing.
    pub async fn update<T>(
        &self,
        mut change: impl FnMut(&mut RepoState) -> Result<T>,
    ) -> Result<T> {
        for attempt in 0..UPDATE_ATTEMPTS {
            let (mut state, bytes) = self.read_state().await?;
            let out = change(&mut state)?;
            state.generation += 1;
            if self
                .store
                .replace(STATE_KEY, Some(bytes), to_json(&state))
                .await?
            {
                return Ok(out);
            }
            tokio::time::sleep(Duration::from_millis(10 * (attempt as u64 + 1))).await;
        }
        Err(Error::Busy(
            "the repository state kept changing; try again".to_string(),
        ))
    }

    /// Change the retention policy.
    pub async fn set_policy(&self, policy: Policy) -> Result<()> {
        self.update(|state| {
            state.policy = policy.clone();
            Ok(())
        })
        .await
    }

    pub(crate) async fn get_json<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        match self.store.get(key).await? {
            Some(bytes) => Ok(Some(from_json(key, &bytes)?)),
            None => Ok(None),
        }
    }

    /// Write `value` at `key` over whatever is there. Only for records one
    /// job's holder owns, such as its job record.
    pub(crate) async fn put_json<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        Ok(self.store.put(key, &to_json(value)).await?)
    }

    /// Store a manifest under its digest, and return the digest for the
    /// state to name.
    pub(crate) async fn put_manifest(&self, manifest: &Manifest) -> Result<String> {
        let bytes = to_json(manifest);
        let digest = hex::encode(Sha256::digest(&bytes));
        let key = manifest_key(&manifest.checkpoint.id, &digest);
        self.store.put(&key, &bytes).await?;
        Ok(digest)
    }

    /// A published checkpoint's manifest, once it is the one published.
    pub(crate) async fn manifest(&self, published: &Published) -> Result<Manifest> {
        let key = manifest_key(&published.id, &published.manifest);
        let corrupt = |message: &str| Error::Corrupt {
            key: key.clone(),
            message: message.to_string(),
        };
        let bytes = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| corrupt("the manifest is missing"))?;
        if hex::encode(Sha256::digest(&bytes)) != published.manifest {
            return Err(corrupt("the manifest does not match its digest"));
        }
        from_json(&key, &bytes)
    }

    /// Checkpoint `id`'s file, once it is the file published with `digest`.
    pub(crate) async fn checkpoint_file(&self, id: &str, digest: &str) -> Result<Vec<u8>> {
        let key = checkpoint_file_key(id);
        let Some(bytes) = self.store.get(&key).await? else {
            return Err(Error::Corrupt {
                key,
                message: "the checkpoint file is missing".to_string(),
            });
        };
        if checkpoint_digest(&bytes) != digest {
            return Err(Error::Corrupt {
                key,
                message: "the checkpoint file does not match its digest".to_string(),
            });
        }
        Ok(bytes)
    }

    /// Register a job, or take over `kind`'s registered job if its holder
    /// stopped renewing. Returns the job and whether it was taken over.
    ///
    /// `admit` decides, from the state before the change, whether the job
    /// may start; it is where jobs of different kinds exclude each other.
    pub(crate) async fn claim_job(
        &self,
        kind: JobKind,
        holder: &str,
        admit: impl Fn(&RepoState, i64) -> Result<()>,
    ) -> Result<(Job, bool)> {
        self.update(|state| {
            let now = now_ms();
            if let Some(job) = state.jobs.iter_mut().find(|j| j.kind == kind) {
                if job.holder != holder && job.lease_live(now) {
                    return Err(Error::Busy(format!(
                        "a {kind:?} job ({}) is running; its lease ends in {} s",
                        job.id,
                        (job.lease_until_ms - now) / 1000
                    )));
                }
                admit(state, now)?;
                let job = state
                    .jobs
                    .iter_mut()
                    .find(|j| j.kind == kind)
                    .expect("found above");
                job.holder = holder.to_string();
                job.lease_until_ms = now + LEASE.as_millis() as i64;
                return Ok((job.clone(), true));
            }
            admit(state, now)?;
            let job = Job {
                id: ulid::Ulid::new().to_string().to_lowercase(),
                kind,
                holder: holder.to_string(),
                lease_until_ms: now + LEASE.as_millis() as i64,
                started_at_ms: now,
            };
            state.jobs.push(job.clone());
            Ok((job, false))
        })
        .await
    }

    /// Claim a job of `kind` once no collection is registered. Fails with
    /// [`Error::Collecting`] if one still is at `until`.
    pub(crate) async fn claim_after_collection(
        &self,
        kind: JobKind,
        holder: &str,
        until: Instant,
    ) -> Result<(Job, bool)> {
        loop {
            let claimed = self
                .claim_job(kind, holder, |state, _| {
                    if state.jobs.iter().any(|j| j.kind == JobKind::Collect) {
                        return Err(Error::Collecting);
                    }
                    Ok(())
                })
                .await;
            let left = until.saturating_duration_since(Instant::now());
            match claimed {
                Err(Error::Collecting) if !left.is_zero() => {
                    tokio::time::sleep(COLLECTION_POLL.min(left)).await;
                }
                claimed => return claimed,
            }
        }
    }

    /// Extend `job`'s lease, failing if another run took it over.
    pub(crate) async fn renew(&self, job: &Job) -> Result<()> {
        self.update(|state| {
            let held = state
                .jobs
                .iter_mut()
                .find(|j| j.id == job.id && j.holder == job.holder)
                .ok_or_else(|| Error::LeaseLost(job.id.clone()))?;
            held.lease_until_ms = now_ms() + LEASE.as_millis() as i64;
            Ok(())
        })
        .await
    }

    /// Pin `checkpoint` for `job`, so no collection removes it while the
    /// job needs it, failing if another run took the job over.
    pub(crate) async fn pin(&self, job: &Job, checkpoint: &str) -> Result<()> {
        self.update(|state| {
            state.check_held(job)?;
            if !state.checkpoints.iter().any(|c| c.id == checkpoint) {
                return Err(Error::NotFound(format!(
                    "checkpoint {checkpoint} expired before the restore pinned it"
                )));
            }
            let pin = Pin {
                job: job.id.clone(),
                checkpoint: checkpoint.to_string(),
            };
            if !state.pins.contains(&pin) {
                state.pins.push(pin);
            }
            Ok(())
        })
        .await
    }

    /// Remove `job`'s registration, its pins, its record and its progress,
    /// failing if another run took it over.
    pub(crate) async fn finish_job(&self, job: &Job) -> Result<()> {
        self.update(|state| {
            state.check_held(job)?;
            state.jobs.retain(|j| j.id != job.id);
            state.pins.retain(|p| p.job != job.id);
            Ok(())
        })
        .await?;
        self.remove_job_files(&job.id).await
    }

    /// Remove a job no run holds, with its pins and files. Refuses a job
    /// whose lease is live. [`crate::abort_job`] is the abort that also
    /// reaches a restore's cluster.
    pub(crate) async fn remove_unheld_job(&self, id: &str) -> Result<Job> {
        let job = self
            .update(|state| {
                let now = now_ms();
                let job = state
                    .jobs
                    .iter()
                    .find(|j| j.id == id)
                    .cloned()
                    .ok_or_else(|| Error::NotFound(format!("no job {id} is registered")))?;
                if job.lease_live(now) {
                    return Err(Error::Busy(format!(
                        "job {id} is running; its lease ends in {} s",
                        (job.lease_until_ms - now) / 1000
                    )));
                }
                state.jobs.retain(|j| j.id != id);
                state.pins.retain(|p| p.job != id);
                Ok(job)
            })
            .await?;
        self.remove_job_files(id).await?;
        Ok(job)
    }

    pub(crate) async fn remove_job_files(&self, id: &str) -> Result<()> {
        let mut keys = self.store.list(&job_dir(id)).await?;
        keys.push(job_key(id));
        Ok(self.store.delete_all(&keys).await?)
    }
}

/// Renews a job's lease in the background while the job runs.
pub(crate) struct LeaseKeeper {
    repo: Repository,
    job: Job,
    lost: Arc<AtomicBool>,
    /// When the repository last confirmed the lease, in ms.
    confirmed_at: Arc<AtomicI64>,
    task: tokio::task::JoinHandle<()>,
}

impl LeaseKeeper {
    pub fn start(repo: Repository, job: Job) -> Self {
        let lost = Arc::new(AtomicBool::new(false));
        let confirmed_at = Arc::new(AtomicI64::new(now_ms()));
        let task = tokio::spawn({
            let (repo, job) = (repo.clone(), job.clone());
            let (lost, confirmed_at) = (Arc::clone(&lost), Arc::clone(&confirmed_at));
            async move {
                loop {
                    tokio::time::sleep(RENEW_EVERY).await;
                    match repo.renew(&job).await {
                        Ok(()) => confirmed_at.store(now_ms(), Ordering::SeqCst),
                        Err(Error::LeaseLost(_)) => {
                            lost.store(true, Ordering::SeqCst);
                            return;
                        }
                        Err(e) => tracing::warn!(job = %job.id, error = %e, "lease not renewed"),
                    }
                }
            }
        });
        Self {
            repo,
            job,
            lost,
            confirmed_at,
            task,
        }
    }

    pub fn job(&self) -> &Job {
        &self.job
    }

    /// Fails once another run has taken the job over. Asks the repository
    /// again when it last confirmed the lease more than [`CONFIRM_AFTER`]
    /// ago, so a run that was suspended finds out before it acts.
    pub async fn confirm(&self) -> Result<()> {
        if self.lost.load(Ordering::SeqCst) {
            return Err(Error::LeaseLost(self.job.id.clone()));
        }
        let confirmed_at = self.confirmed_at.load(Ordering::SeqCst);
        if now_ms() - confirmed_at < CONFIRM_AFTER.as_millis() as i64 {
            return Ok(());
        }
        match self.repo.renew(&self.job).await {
            Ok(()) => {
                self.confirmed_at.store(now_ms(), Ordering::SeqCst);
                Ok(())
            }
            Err(e) => {
                if matches!(e, Error::LeaseLost(_)) {
                    self.lost.store(true, Ordering::SeqCst);
                }
                Err(e)
            }
        }
    }

    /// Write `bytes` for the job, once [`Self::confirm`] holds.
    pub async fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        self.confirm().await?;
        Ok(self.repo.store.put(key, bytes).await?)
    }

    /// Give the lease up and leave the job registered, so another run can
    /// take it over at once.
    pub async fn release(self) -> Result<()> {
        self.repo
            .update(|state| {
                state.check_held(&self.job)?;
                for job in state.jobs.iter_mut().filter(|j| j.id == self.job.id) {
                    job.lease_until_ms = 0;
                }
                Ok(())
            })
            .await
    }

    /// Write a record of the job, once [`Self::confirm`] holds.
    pub async fn put_json<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        self.confirm().await?;
        self.repo.put_json(key, value).await
    }

    #[cfg(test)]
    pub fn forget_confirmation(&self) {
        self.confirmed_at.store(0, Ordering::SeqCst);
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Manifest {
    pub(crate) fn entry(&self, branch_key: &str) -> Option<&BranchEntry> {
        self.branches.iter().find(|b| b.key == branch_key)
    }

    /// Which of `branch`'s indexes the repository holds. The checkpoint is
    /// authoritative: an error when the manifest describes the branch as
    /// anything but what the checkpoint names.
    pub(crate) fn coverage(&self, branch: &BranchPlan) -> std::result::Result<&Coverage, String> {
        let entry = self
            .entry(&branch.key)
            .ok_or_else(|| "the manifest does not list it".to_string())?;
        if entry.index != branch.index.as_ref().map(|(id, _)| id.to_string()) {
            return Err("the manifest names another index than the checkpoint".to_string());
        }
        Ok(&entry.coverage)
    }
}

pub(crate) fn to_json<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec_pretty(value).expect("repository records serialize")
}

pub(crate) fn from_json<T: DeserializeOwned>(key: &str, bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e| Error::Corrupt {
        key: key.to_string(),
        message: e.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::tests::memory;

    #[tokio::test]
    async fn a_repository_initializes_once() {
        let store = memory();
        let policy = Policy { keep_days: Some(7) };
        Repository::init(Arc::clone(&store), policy.clone())
            .await
            .unwrap();
        assert!(matches!(
            Repository::init(Arc::clone(&store), policy).await,
            Err(Error::AlreadyInitialized)
        ));
        assert!(matches!(
            Repository::open(memory()).await,
            Err(Error::NotInitialized)
        ));
        let repo = Repository::open(store).await.unwrap();
        assert_eq!(repo.state().await.unwrap().policy.keep_days, Some(7));
    }

    /// Format 1 kept objects and seals elsewhere: one opened as this format
    /// would take a branch for backed up that no restore finds.
    #[tokio::test]
    async fn a_repository_of_another_format_is_refused() {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let older = |state: &mut RepoState| {
            state.format = 1;
            Ok(())
        };
        repo.update(older).await.unwrap();
        let opened = Repository::open(Arc::clone(repo.store())).await;
        assert!(
            matches!(opened, Err(Error::UnsupportedFormat(1))),
            "{opened:?}"
        );
    }

    #[tokio::test]
    async fn an_update_lost_to_another_writer_is_applied_again() {
        let store = memory();
        let repo = Repository::init(Arc::clone(&store), Policy { keep_days: None })
            .await
            .unwrap();
        let other = repo.clone();
        let mut raced = false;
        repo.update(|state| {
            if !raced {
                raced = true;
                // Another writer gets in between this read and its write.
                let other = other.clone();
                std::thread::spawn(move || {
                    tokio::runtime::Runtime::new().unwrap().block_on(async {
                        other
                            .update(|s| {
                                s.pins.push(Pin {
                                    job: "x".to_string(),
                                    checkpoint: "x".to_string(),
                                });
                                Ok(())
                            })
                            .await
                            .unwrap();
                    });
                })
                .join()
                .unwrap();
            }
            state.policy.keep_days = Some(3);
            Ok(())
        })
        .await
        .unwrap();
        let state = repo.state().await.unwrap();
        assert_eq!(state.generation, 2);
        assert_eq!(state.pins.len(), 1, "the other writer's change was kept");
        assert_eq!(state.policy.keep_days, Some(3));
    }

    #[tokio::test]
    async fn a_live_job_excludes_another_holder_until_its_lease_ends() {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let admit = |_: &RepoState, _: i64| Ok(());
        let (first, taken) = repo
            .claim_job(JobKind::Backup, "run-a", admit)
            .await
            .unwrap();
        assert!(!taken);
        assert!(matches!(
            repo.claim_job(JobKind::Backup, "run-b", admit).await,
            Err(Error::Busy(_))
        ));

        repo.update(|state| {
            state.jobs[0].lease_until_ms = now_ms() - 1;
            Ok(())
        })
        .await
        .unwrap();
        let (second, taken) = repo
            .claim_job(JobKind::Backup, "run-b", admit)
            .await
            .unwrap();
        assert!(taken);
        assert_eq!(second.id, first.id, "the same job continues");
        assert!(matches!(repo.renew(&first).await, Err(Error::LeaseLost(_))));
        repo.renew(&second).await.unwrap();
        repo.finish_job(&second).await.unwrap();
        assert!(repo.state().await.unwrap().jobs.is_empty());
    }

    #[tokio::test]
    async fn a_run_whose_job_was_taken_over_changes_nothing_of_it() {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let admit = |_: &RepoState, _: i64| Ok(());
        let (stale, _) = repo
            .claim_job(JobKind::Restore, "run-a", admit)
            .await
            .unwrap();
        let keeper = LeaseKeeper::start(repo.clone(), stale.clone());
        repo.update(|state| {
            state.pins.push(Pin {
                job: stale.id.clone(),
                checkpoint: "c".to_string(),
            });
            state.jobs[0].lease_until_ms = 0;
            Ok(())
        })
        .await
        .unwrap();
        let (current, taken) = repo
            .claim_job(JobKind::Restore, "run-b", admit)
            .await
            .unwrap();
        assert!(taken);
        repo.put_json(&job_key(&current.id), &"current")
            .await
            .unwrap();

        // The first run wakes after the second took its job over.
        keeper.forget_confirmation();
        assert!(matches!(keeper.confirm().await, Err(Error::LeaseLost(_))));
        assert!(matches!(
            keeper.put_json(&job_key(&stale.id), &"stale").await,
            Err(Error::LeaseLost(_))
        ));
        assert!(matches!(
            repo.finish_job(&stale).await,
            Err(Error::LeaseLost(_))
        ));
        let state = repo.state().await.unwrap();
        assert_eq!(state.jobs, std::slice::from_ref(&current));
        assert_eq!(state.pins.len(), 1, "the second run's pin stays");
        assert_eq!(
            repo.get_json::<String>(&job_key(&current.id))
                .await
                .unwrap(),
            Some("current".to_string())
        );
    }

    #[tokio::test]
    async fn a_job_no_run_holds_can_be_aborted() {
        let repo = Repository::init(memory(), Policy { keep_days: None })
            .await
            .unwrap();
        let (job, _) = repo
            .claim_job(JobKind::Restore, "run-a", |_, _| Ok(()))
            .await
            .unwrap();
        repo.update(|state| {
            state.pins.push(Pin {
                job: job.id.clone(),
                checkpoint: "c".to_string(),
            });
            Ok(())
        })
        .await
        .unwrap();
        repo.put_json(&job_key(&job.id), &"record").await.unwrap();
        repo.put_json(&progress_key(&progress_prefix(&job.id), 0), &"progress")
            .await
            .unwrap();

        assert!(matches!(
            repo.remove_unheld_job(&job.id).await,
            Err(Error::Busy(_))
        ));
        assert!(matches!(
            repo.remove_unheld_job("not-a-job").await,
            Err(Error::NotFound(_))
        ));
        repo.update(|state| {
            state.jobs[0].lease_until_ms = 0;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(repo.remove_unheld_job(&job.id).await.unwrap().id, job.id);
        let state = repo.state().await.unwrap();
        assert!(state.jobs.is_empty() && state.pins.is_empty());
        assert!(repo.store().list(JOBS).await.unwrap().is_empty());

        // The aborted run wakes and goes on: it pins nothing.
        repo.update(|state| {
            state.checkpoints.push(Published {
                id: "c".to_string(),
                source: Source::Raft { term: 1, index: 1 },
                digest: String::new(),
                manifest: String::new(),
                captured_at_ms: 0,
                published_at_ms: 0,
            });
            Ok(())
        })
        .await
        .unwrap();
        assert!(matches!(
            repo.pin(&job, "c").await,
            Err(Error::LeaseLost(_))
        ));
        assert!(repo.state().await.unwrap().pins.is_empty());
    }
}
