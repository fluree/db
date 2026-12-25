//! What a restore does of the erasures and removals the deployment made
//! after the checkpoint it restores.
//!
//! The commits, indexes and registrations a checkpoint names are as old as
//! it. A restore leaves out what was erased since, and gives each branch's
//! registration what its lineage's journal has suppressed since, as a
//! restore of one ledger from an archive does.

use fluree_db_api::retention::detached::{self, Rewound};
use fluree_db_api::retention::erasure::records::{self, ErasureRecords};
use fluree_db_api::retention::erasure::{CommitErasure, ErasedCommit};
use fluree_db_api::retention::journal::Journal;
use fluree_db_api::retention::{registry, Registration};
use fluree_db_core::commit::codec::read_commit_envelope;
use fluree_db_core::ContentId;
use std::collections::{BTreeMap, HashMap};

use crate::collect::derived_prefixes;
use crate::copy::{gather, sha256_hex, Copier, CopyError, CopyResult};
use crate::erasures::{self, original, read_replacement, JOURNALS};
use crate::history::{commit_at, History};
use crate::plan::{BranchPlan, Plan};
use crate::Error;

/// Occurrences removed after the checkpoint and not erased, which a branch
/// holds as current state again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentAgain {
    pub ledger: String,
    pub occurrences: usize,
}

/// The registrations to install in place of the checkpoint's.
#[derive(Debug, Default)]
pub(crate) struct Registrations {
    /// As a configuration record stores them, by branch key.
    pub live: BTreeMap<String, serde_json::Value>,
    /// Those of soft-dropped ledgers' branches.
    pub dropped: BTreeMap<String, serde_json::Value>,
    pub current_again: Vec<CurrentAgain>,
}

/// Delete from the target what an earlier run of the job may have copied
/// before the repository knew of an erasure: the originals, their
/// transactions, and the indexes and expiry schedules of the branches it
/// reached. A branch it did not reach that shares some of them copies those
/// again.
pub(crate) async fn take_back(
    copier: &Copier<'_>,
    plan: &Plan,
    history: &History,
) -> CopyResult<()> {
    let mut held = held_at(copier, history);
    for chain in copier.erasures.records.chains() {
        let keys = held.remove(&original(chain)?.address_digest());
        delete_originals(copier, chain, &keys.unwrap_or_default()).await?;
    }
    let mut doomed = Vec::new();
    for branch in &plan.branches {
        if !copier.erasures.taints(plan, branch) {
            continue;
        }
        for prefix in derived_prefixes(branch) {
            doomed.extend(copier.dst.list(&prefix).await?);
        }
    }
    copier.recorder.forget(&doomed);
    let doomed: Vec<String> = doomed.iter().map(|key| copier.dst.key(key)).collect();
    Ok(copier.dst.store.delete_all(&doomed).await?)
}

/// The keys the restored history holds erased commits at, in order, by the
/// address digest of each.
fn held_at(copier: &Copier<'_>, history: &History) -> HashMap<String, Vec<String>> {
    let mut held: HashMap<String, Vec<String>> = HashMap::new();
    for key in &history.walked {
        if let Some(id) = commit_at(key).filter(|id| copier.erasures.of(id).is_some()) {
            held.entry(id.address_digest())
                .or_default()
                .push(key.to_string());
        }
    }
    held.values_mut().for_each(|keys| keys.sort());
    held
}

/// Write the erasure records to the target: every erasure the repository
/// knows, reading as its replacement in the folders the restored history
/// holds it in.
pub(crate) async fn write_erasures(
    copier: &Copier<'_>,
    plan: &Plan,
    history: &History,
) -> CopyResult<()> {
    let (repo, target) = (&copier.src, &copier.dst);
    let there = target.list(JOURNALS).await?.into_iter().collect();
    erasures::copy_journals(repo, target, &there).await?;
    let records = &copier.erasures.records;
    if records.is_empty() {
        return Ok(());
    }
    gather(records.chains(), 8, |chain| {
        erasures::copy_chain(repo, target, chain)
    })
    .await?;
    erasures::copy_manifests(repo, target, plan).await?;

    let mut held = held_at(copier, history);
    let mut restored = ErasureRecords::default();
    for chain in records.chains() {
        let keys = held.remove(&original(chain)?.address_digest());
        let keys = keys.unwrap_or_default();
        let mut chain = chain.clone();
        chain.replaced_at = keys.iter().map(|k| format!("fluree:file://{k}")).collect();
        chain.locations_known = true;
        restored.add(chain).expect("one chain of a commit");
    }
    erasures::write_records(target, &restored).await?;
    Ok(())
}

async fn delete_originals(
    copier: &Copier<'_>,
    chain: &ErasedCommit,
    keys: &[String],
) -> CopyResult<()> {
    let target = &copier.dst;
    let (_, replacement) = read_replacement(&copier.src, chain).await?;
    let mut doomed = keys.to_vec();
    doomed.extend(erasures::transactions(chain, &replacement, keys));
    doomed.extend(erasures::superseded(chain)?);
    let doomed: Vec<String> = doomed.iter().map(|key| target.key(key)).collect();
    Ok(target.store.delete_all(&doomed).await?)
}

/// Work out the registrations the restored branches start from, and write
/// the chunks they name to the target.
pub(crate) async fn registrations(
    copier: &Copier<'_>,
    plan: &Plan,
    history: &History,
) -> CopyResult<Registrations> {
    let mut journals: HashMap<String, Vec<String>> = HashMap::new();
    for key in copier.src.list(JOURNALS).await? {
        if let Some((lineage, _)) = key[JOURNALS.len()..].split_once('/') {
            journals.entry(lineage.to_string()).or_default().push(key);
        }
    }
    let mut out = Registrations::default();
    for branch in &plan.branches {
        let tainted = copier.erasures.taints(plan, branch);
        // A dropped ledger takes its lineage's journal when it is restored
        // from the drop.
        let lineage = lineage_of(branch, history);
        let journal = lineage
            .as_ref()
            .filter(|_| branch.dropped.is_none())
            .and_then(|lineage| journals.get(&lineage.address_digest()));
        if journal.is_none() && !tainted {
            continue;
        }
        let mut registration = match (&branch.retention, &lineage) {
            (Some(roots), _) => erasures::registration(&copier.src, roots).await?,
            (None, Some(lineage)) => Registration::of_lineage(lineage.to_string()),
            (None, None) => continue,
        };
        let mut changed = false;
        if tainted {
            changed |= registration.restart_schedule();
            changed |= record_purged(copier, plan, branch, &mut registration).await?;
        }
        if let Some(keys) = journal {
            let later = read_journal(copier, keys).await?;
            let (added, current) = take_later(copier, branch, history, &mut registration, &later)?;
            changed |= added;
            if current > 0 {
                out.current_again.push(CurrentAgain {
                    ledger: branch.key.clone(),
                    occurrences: current,
                });
            }
        }
        if !changed {
            continue;
        }
        let (stored, chunks) = detached::write(registration)
            .await
            .map_err(|e| corrupt(&branch.key, e))?;
        for bytes in chunks {
            let key = registry::chunk_key(&sha256_hex(&bytes));
            copier.dst.put(&key, &bytes).await?;
        }
        let changed = match branch.dropped {
            None => &mut out.live,
            Some(_) => &mut out.dropped,
        };
        changed.insert(branch.key.clone(), stored);
    }
    Ok(out)
}

/// Record in `branch`'s registration the requests that erased part of its
/// history and that the checkpoint does not know of, or knows as still
/// being proved. The restored store never held what they removed, so they
/// are purged there. Without a record of that, a backup of the restored
/// deployment could not tell that its indexes are clean.
async fn record_purged(
    copier: &Copier<'_>,
    plan: &Plan,
    branch: &BranchPlan,
    registration: &mut Registration,
) -> CopyResult<bool> {
    let mut requests: BTreeMap<&str, Vec<CommitErasure>> = BTreeMap::new();
    for chain in copier.erasures.reaching(branch) {
        let (key, replacement) = read_replacement(&copier.src, chain).await?;
        let envelope = read_commit_envelope(&replacement).map_err(|e| corrupt(&key, e))?;
        for step in &chain.steps {
            if plan.erasures.get(&step.request_id) == Some(&true) {
                continue;
            }
            let commits = requests.entry(&step.request_id).or_default();
            commits.push(CommitErasure {
                commit: chain.commit.clone(),
                t: envelope.t,
                slots: step.slots.clone(),
                ledger_id: chain.ledger_id.clone(),
                branches: vec![format!("{}:{}", branch.ledger, branch.branch)],
                proved: None,
            });
        }
    }
    let mut changed = false;
    for (request, commits) in requests {
        let authorization = erasures::authorization(&copier.src, request).await?;
        let authorization = authorization.as_ref();
        let authorization = authorization.map(|(a, control)| (a.as_slice(), control.as_slice()));
        let job = records::purged_job(request, commits, authorization)
            .map_err(|e| corrupt(request, e))?;
        changed |= registration.record_purged(job, |commit, slot| is_erased(copier, commit, slot));
    }
    Ok(changed)
}

/// Whether operation `slot` of `commit` is erased.
fn is_erased(copier: &Copier<'_>, commit: &str, slot: u32) -> bool {
    let id = commit.parse::<ContentId>();
    let chain = id.ok().and_then(|id| copier.erasures.of(&id));
    chain.is_some_and(|chain| chain.steps.iter().any(|step| step.slots.contains(&slot)))
}

fn corrupt(key: &str, e: impl ToString) -> CopyError {
    CopyError::Fatal(Error::Corrupt {
        key: key.to_string(),
        message: e.to_string(),
    })
}

/// The genesis commit of `branch`'s ledger, which names its lineage: as its
/// registration records it, or as its history was walked to it.
fn lineage_of(branch: &BranchPlan, history: &History) -> Option<ContentId> {
    let recorded = branch
        .retention
        .as_ref()
        .and_then(|roots| roots.stored.get("lineage")?.as_str()?.parse().ok());
    recorded.or_else(|| {
        let mut roots = history.roots.iter().filter_map(|key| commit_at(key));
        roots.find(|id| history.holds(id, &branch.chain))
    })
}

async fn read_journal(copier: &Copier<'_>, keys: &[String]) -> CopyResult<Journal> {
    let mut objects = Vec::with_capacity(keys.len());
    for key in keys {
        let bytes = copier.src.get(key).await?;
        objects.push(bytes.ok_or_else(|| corrupt(key, "it has gone"))?);
    }
    detached::journal(objects.iter().map(Vec::as_slice)).map_err(|e| corrupt(&keys[0], e))
}

fn take_later(
    copier: &Copier<'_>,
    branch: &BranchPlan,
    history: &History,
    registration: &mut Registration,
    later: &Journal,
) -> CopyResult<(bool, usize)> {
    let id = |commit: &str| commit.parse::<ContentId>().ok();
    let rewound = Rewound {
        head_t: branch.t,
        holds: &|commit| id(commit).is_some_and(|id| history.holds(&id, &branch.chain)),
        erased: &|commit, slot| is_erased(copier, commit, slot),
    };
    registration
        .take_later(later, &rewound)
        .map_err(|e| corrupt(&branch.key, e))
}
