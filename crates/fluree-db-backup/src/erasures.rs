//! Permanent erasures and removals: carried from the live store into the
//! repository, and which of what the repository holds they reach.
//!
//! An erased commit is never copied. Where its history holds it, a copy
//! reads its replacement, and records that the commit is done. The live
//! store's own records of an erasure (`@retention/erasure/`) and of what
//! each ledger's history no longer serves (`@retention/journal/`) are
//! copied at their own keys. They are not part of a checkpoint: each backup
//! brings them up to date, and a restore of any checkpoint applies them all
//! ([`crate::known`] is what the repository holds of them).

use fluree_db_api::retention::erasure::records::{self, ErasureRecords};
use fluree_db_api::retention::erasure::ErasedCommit;
use fluree_db_api::retention::{detached, Registration};
use fluree_db_core::commit::codec::read_commit_envelope;
use fluree_db_core::{ContentId, StorageNamespace};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::copy::{candidate_keys, gather, sha256_hex, CopyError, CopyResult};
use crate::history::commit_at;
use crate::known::{hash_in, kept_changing, read_maps, Known, LISTINGS};
use crate::plan::{BranchPlan, Plan, RetentionRoots};
use crate::repo::{ErasureState, JobKind, LeaseKeeper, Repository, OBJECTS};
use crate::store::{key_of, Area, ObjectStore};
use crate::{keep_encrypted, now_ms, Error, Result};

/// Where each lineage's removal journal is.
pub(crate) const JOURNALS: &str = "@retention/journal/";

/// How long a sync waits for a collection to finish.
const SYNC_WAIT: Duration = Duration::from_secs(5 * 60);

/// Records copied, or folders looked in, at once.
const AT_ONCE: usize = 16;

/// The erased commits, and where a copy finds them.
#[derive(Debug, Default)]
pub(crate) struct Erasures {
    pub records: ErasureRecords,
    /// The keys erased commits' originals are, or were, stored at.
    held_at: HashSet<String>,
}

impl Erasures {
    pub fn new(records: ErasureRecords) -> Self {
        let mut erasures = Self {
            records,
            held_at: HashSet::new(),
        };
        let addresses = erasures.records.chains().flat_map(|c| &c.replaced_at);
        erasures.held_at = addresses.map(|a| key_of(a).to_string()).collect();
        erasures
    }

    pub fn of(&self, id: &ContentId) -> Option<&ErasedCommit> {
        if self.records.is_empty() {
            return None;
        }
        self.records.of_commit(&id.address_digest())
    }

    /// Take the erased commits among `walked`, the keys of a history, to be
    /// where it found them. Returns how many there are.
    pub fn place<'k>(&mut self, walked: impl IntoIterator<Item = &'k str>) -> usize {
        let mut placed = 0;
        for key in walked {
            if commit_at(key).is_some_and(|id| self.of(&id).is_some()) {
                self.held_at.insert(key.to_string());
                placed += 1;
            }
        }
        placed
    }

    /// Every key an original is, or was, stored at.
    pub fn places(&self) -> impl Iterator<Item = &str> {
        self.held_at.iter().map(String::as_str)
    }

    /// Whether an original is, or was, stored at `key`.
    pub fn held_at(&self, key: &str) -> bool {
        self.held_at.contains(key)
    }

    /// Look for the originals of `chains` in the folders of `branches`, for
    /// those not known to be there.
    pub async fn locate<'c>(
        &mut self,
        area: &Area,
        chains: impl IntoIterator<Item = &'c ErasedCommit>,
        branches: impl IntoIterator<Item = &BranchPlan>,
    ) -> CopyResult<()> {
        let folders: HashSet<&StorageNamespace> =
            branches.into_iter().flat_map(|b| &b.chain).collect();
        let mut keys = HashSet::new();
        for chain in chains {
            let id = original(chain)?;
            keys.extend(folders.iter().flat_map(|ns| candidate_keys(&id, ns)));
        }
        keys.retain(|key| !self.held_at(key));
        let found = gather(keys, AT_ONCE, |key| async move {
            Ok(area.exists(&key).await?.then_some(key))
        })
        .await?;
        self.held_at.extend(found.into_iter().flatten());
        Ok(())
    }

    /// The erased commits `branch`'s history can hold: those in one of the
    /// folders it is read from.
    pub fn reaching<'e>(
        &'e self,
        branch: &'e BranchPlan,
    ) -> impl Iterator<Item = &'e ErasedCommit> + 'e {
        self.records.chains().filter(|chain| {
            original(chain).is_ok_and(|id| {
                let mut keys = branch.chain.iter().flat_map(|ns| candidate_keys(&id, ns));
                keys.any(|key| self.held_at(&key))
            })
        })
    }

    /// Whether `branch`'s indexes and expiry schedule, as `plan`'s
    /// checkpoint names them, may still hold what an erasure removed: the
    /// deployment had not purged it from them yet.
    pub fn taints(&self, plan: &Plan, branch: &BranchPlan) -> bool {
        self.reaching(branch).any(|chain| !plan.purged(chain))
    }
}

pub(crate) fn original(chain: &ErasedCommit) -> CopyResult<ContentId> {
    parse(&chain.commit)
}

fn parse(cid: &str) -> CopyResult<ContentId> {
    cid.parse()
        .map_err(|_| corrupt("erasure records", format!("{cid} is not an id")))
}

fn corrupt(key: &str, e: impl ToString) -> CopyError {
    CopyError::Fatal(Error::Corrupt {
        key: key.to_string(),
        message: e.to_string(),
    })
}

/// Bring the repository's erasures and removals up to date with the live
/// store's, record in its state how far, and return every erasure it then
/// holds.
///
/// `activations` are the manifests a checkpoint names. A cluster writes the
/// map object after it applied the activation, so a checkpoint may name one
/// no map object holds yet. Each is copied too, for a restored group's
/// members to install.
pub(crate) async fn sync(
    live: &Area,
    repository: &Repository,
    activations: &[String],
    lease: &LeaseKeeper,
) -> CopyResult<ErasureRecords> {
    let started = now_ms();
    let repo = &objects(repository);
    let recorded = repository.state().await?.erasures;
    let mut known = Known::read(repository).await?;
    let journals = copy_journals(live, repo, &known.objects).await?;
    known.objects.extend(journals.iter().cloned());
    let held = &mut known.records;
    let mut new = ErasureRecords::default();
    let maps = read_maps(live).await?;
    if let Some(why) = maps.damaged.into_iter().next() {
        let why = format!("the cluster's own erasure records are damaged: {why}");
        return Err(Error::Unsupported(why).into());
    }
    let mut published = maps.records;
    let mut manifests: Vec<_> = activations
        .iter()
        .map(|hash| (records::manifest_key(hash), hash))
        .collect();
    if !manifests.is_empty() {
        let there = repo.list(&records::manifest_prefix()).await?;
        let there: HashSet<String> = there.into_iter().collect();
        manifests.retain(|(key, _)| !there.contains(key));
    }
    let manifests = gather(manifests, AT_ONCE, |(key, hash)| async move {
        let bytes = read_hashed(live, &key, hash).await?;
        let missing = || CopyError::Missing(format!("{key} is not in the store"));
        let bytes = bytes.ok_or_else(missing)?;
        Ok((key, bytes))
    })
    .await?;
    for (key, bytes) in &manifests {
        published.read(bytes).map_err(|e| corrupt(key, e))?;
    }
    for chain in published.chains() {
        let digest = original(chain)?.address_digest();
        let before = held.of_commit(&digest).cloned();
        held.add(chain.clone()).map_err(|e| {
            CopyError::Fatal(Error::Unsupported(format!(
                "{e}: the repository and the store are of two deployments"
            )))
        })?;
        let now = held.of_commit(&digest).expect("added above");
        if before.as_ref() == Some(now) {
            continue;
        }
        if before.is_none_or(|before| before.steps != now.steps) {
            copy_chain(live, repo, now).await?;
        }
        new.add(now.clone()).expect("one chain of a commit");
    }
    lease.confirm().await?;
    known.objects.extend(write_records(repo, &new).await?);
    for (key, bytes) in manifests {
        repo.put(&key, &bytes).await?;
    }
    if let Some(recorded) = &recorded {
        let checked = known.check_none_lost(repository, recorded, &journals);
        checked.await?;
    }
    let list = recorded.as_ref().and_then(|r| r.records.as_deref());
    let recorded = known.record(repository, lease.job(), started, list);
    Ok(recorded.await?.records)
}

/// Bring `repo`'s erasures and removals up to date with those of the
/// deployment whose objects are in `live`. A restore from then on applies
/// them, whichever checkpoint it restores. A backup does this too; run it
/// between backups to shorten how long an erasure is known to the
/// deployment alone.
pub async fn sync_erasures(
    live: Arc<dyn ObjectStore>,
    repo: &Repository,
    allow_plaintext: bool,
) -> Result<ErasureState> {
    if !allow_plaintext {
        keep_encrypted(("the store", &*live), ("the repository", &**repo.store()))?;
    }
    // Not while a collection runs: it could take the new erasures' own
    // objects for ones nothing needs.
    let holder = ulid::Ulid::new().to_string().to_lowercase();
    crate::collect::finish_abandoned(repo, &holder).await?;
    let until = Instant::now() + SYNC_WAIT;
    let (job, _) = repo
        .claim_after_collection(JobKind::Sync, &holder, until)
        .await?;
    let lease = LeaseKeeper::start(repo.clone(), job.clone());
    let synced = sync(&Area::new(live, ""), repo, &[], &lease).await;
    let synced = synced.map_err(failure);
    if !matches!(synced, Err(Error::LeaseLost(_))) {
        repo.finish_job(&job).await?;
    }
    synced?;
    let state = repo.state().await?;
    Ok(state.erasures.expect("just recorded"))
}

/// `e`, where no new checkpoint can be taken for it.
pub(crate) fn failure(e: CopyError) -> Error {
    match e {
        CopyError::Missing(why) => Error::Busy(format!("erasure records: {why}; try again")),
        CopyError::OutOfTime => unreachable!("not asked for the time"),
        CopyError::Fatal(e) => e,
    }
}

/// Store `records` as a map object, once what its chains need is on the
/// device. Returns its key, or `None` when there are none to store.
pub(crate) async fn write_records(
    area: &Area,
    records: &ErasureRecords,
) -> CopyResult<Option<String>> {
    if records.is_empty() {
        return Ok(None);
    }
    area.store.sync().await?;
    let (key, bytes) = records.to_object();
    area.put(&key, &bytes).await?;
    Ok(Some(key))
}

/// Copy what reading and verifying `chain` needs.
pub(crate) async fn copy_chain(from: &Area, to: &Area, chain: &ErasedCommit) -> CopyResult<()> {
    let Some(last) = chain.steps.last() else {
        return Err(corrupt(&chain.commit, "its erasure has no steps"));
    };
    copy_replacement(from, to, &last.replacement).await?;
    for step in &chain.steps {
        copy_hashed(from, to, &records::proof_key(&step.proof), &step.proof).await?;
        let key = records::authorization_key(&step.request_id);
        if let Some(bytes) = from.get(&key).await? {
            let (control, hash) = records::control_key(&bytes).map_err(|e| corrupt(&key, e))?;
            copy_hashed(from, to, &control, &hash).await?;
            to.put(&key, &bytes).await?;
        }
    }
    Ok(())
}

/// What is stored of what authorized request `request`, and its control
/// commit's bytes. `None` when nothing is.
pub(crate) async fn authorization(
    area: &Area,
    request: &str,
) -> CopyResult<Option<(Vec<u8>, Vec<u8>)>> {
    let key = records::authorization_key(request);
    let Some(stored) = area.get(&key).await? else {
        return Ok(None);
    };
    let (control, hash) = records::control_key(&stored).map_err(|e| corrupt(&key, e))?;
    let bytes = read_hashed(area, &control, &hash).await?;
    Ok(bytes.map(|bytes| (stored, bytes)))
}

/// The latest replacement of `chain`'s commit: its key and bytes.
pub(crate) async fn read_replacement(
    area: &Area,
    chain: &ErasedCommit,
) -> CopyResult<(String, Vec<u8>)> {
    let last = chain.steps.last();
    let last = last.ok_or_else(|| corrupt(&chain.commit, "its erasure has no steps"))?;
    let digest = parse(&last.replacement)?.address_digest();
    let key = records::replacement_key(&last.replacement).map_err(|e| corrupt(&chain.commit, e))?;
    let bytes = read_hashed(area, &key, &digest).await?;
    let missing = || CopyError::Missing(format!("{key} is not in the store"));
    let bytes = bytes.ok_or_else(missing)?;
    Ok((key, bytes))
}

/// The keys of the transaction documents of `chain`'s commit, which hold
/// what was erased, in the folders of `originals`.
pub(crate) fn transactions(
    chain: &ErasedCommit,
    replacement: &[u8],
    originals: &[String],
) -> Vec<String> {
    let recorded = || {
        Some(
            read_commit_envelope(replacement)
                .ok()?
                .txn?
                .address_digest(),
        )
    };
    let Some(txn) = chain.txn.clone().or_else(recorded) else {
        return Vec::new();
    };
    let folders = originals
        .iter()
        .filter_map(|key| key.rsplit_once("/commit/"));
    folders
        .map(|(folder, _)| format!("{folder}/txn/{txn}.json"))
        .collect()
}

/// The keys of the replacements later steps of `chain` redacted further.
pub(crate) fn superseded(chain: &ErasedCommit) -> CopyResult<Vec<String>> {
    chain
        .superseded()
        .map(|r| records::replacement_key(r).map_err(|e| corrupt(&chain.commit, e)))
        .collect()
}

/// Copy the manifests of the activations `plan`'s checkpoint names, which
/// each member of a restored group installs.
pub(crate) async fn copy_manifests(from: &Area, to: &Area, plan: &Plan) -> CopyResult<()> {
    gather(&plan.activations, AT_ONCE, |hash| async move {
        copy_hashed(from, to, &records::manifest_key(hash), hash).await
    })
    .await?;
    Ok(())
}

async fn copy_replacement(from: &Area, to: &Area, replacement: &str) -> CopyResult<()> {
    let digest = parse(replacement)?.address_digest();
    let key = records::replacement_key(replacement).map_err(|e| corrupt(replacement, e))?;
    copy_hashed(from, to, &key, &digest).await
}

/// Copy the object at `key`, the SHA-256 of whose bytes is `hash`, unless it
/// is there.
async fn copy_hashed(from: &Area, to: &Area, key: &str, hash: &str) -> CopyResult<()> {
    if to.exists(key).await? {
        return Ok(());
    }
    let bytes = read_hashed(from, key, hash).await?;
    let bytes = bytes.ok_or_else(|| CopyError::Missing(format!("{key} is not in the store")))?;
    Ok(to.put(key, &bytes).await?)
}

/// The object at `key`, the SHA-256 of whose bytes must be `hash`.
pub(crate) async fn read_hashed(from: &Area, key: &str, hash: &str) -> CopyResult<Option<Vec<u8>>> {
    match from.get(key).await? {
        Some(bytes) if sha256_hex(&bytes) != hash => Err(CopyError::Missing(format!(
            "{key} does not hold what its name says"
        ))),
        read => Ok(read),
    }
}

/// Copy every lineage's removal journal, but for the objects in `held`,
/// which are there: objects named by their hash, which others replace as
/// they are compacted. Returns the keys of them all.
pub(crate) async fn copy_journals(
    from: &Area,
    to: &Area,
    held: &BTreeSet<String>,
) -> CopyResult<Vec<String>> {
    'listing: for _ in 0..LISTINGS {
        let mut listed = from.list(JOURNALS).await?;
        listed.retain(|key| key.ends_with(".json"));
        let missing = listed.iter().filter(|key| !held.contains(*key));
        let copied = gather(missing, AT_ONCE, |key| async move {
            let bytes = read_hashed(from, key, hash_in(key)).await?;
            if let Some(bytes) = &bytes {
                to.put(key, bytes).await?;
            }
            Ok(bytes.is_some())
        })
        .await?;
        if copied.contains(&false) {
            continue 'listing;
        }
        return Ok(listed);
    }
    Err(kept_changing(JOURNALS))
}

/// The registration `roots` describes, its lists read from `area`.
pub(crate) async fn registration(area: &Area, roots: &RetentionRoots) -> CopyResult<Registration> {
    let mut chunks = Vec::with_capacity(roots.chunks.len());
    for hash in &roots.chunks {
        let key = fluree_db_api::retention::registry::chunk_key(hash);
        let bytes = read_hashed(area, &key, hash).await?;
        chunks.push(bytes.ok_or_else(|| CopyError::Missing(format!("{key} has gone")))?);
    }
    detached::read(&roots.stored, chunks)
        .await
        .map_err(|e| corrupt("retention registration", e))
}

impl Erasures {
    /// The replacements and receipts of `registration`'s requests that are
    /// proved and not yet published, which publishing them relies on. One
    /// proved on an erasure another has continued since is proved again,
    /// and still holds what that removed, so it is left out.
    pub fn proved(&self, registration: &Registration) -> Vec<(String, String)> {
        let pending = registration.erasures.iter().filter(|job| job.pending());
        pending
            .flat_map(|job| &job.commits)
            .filter_map(|task| {
                let proved = task.proved.as_ref()?;
                let published = parse(&task.commit).ok().and_then(|id| {
                    let latest = self.of(&id)?.steps.last()?;
                    Some(latest.replacement.clone())
                });
                (proved.base == published)
                    .then(|| (proved.replacement.clone(), proved.proof.clone()))
            })
            .collect()
    }

    /// Copy what the requests in progress of a registration have proved.
    pub async fn copy_proved(
        &self,
        from: &Area,
        to: &Area,
        roots: &RetentionRoots,
    ) -> CopyResult<()> {
        if !roots.proving {
            return Ok(());
        }
        let registration = registration(from, roots).await?;
        for (replacement, proof) in self.proved(&registration) {
            copy_replacement(from, to, &replacement).await?;
            copy_hashed(from, to, &records::proof_key(&proof), &proof).await?;
        }
        Ok(())
    }
}

/// The repository's objects, the erasure records among them.
pub(crate) fn objects(repo: &Repository) -> Area {
    Area::new(Arc::clone(repo.store()), OBJECTS)
}
