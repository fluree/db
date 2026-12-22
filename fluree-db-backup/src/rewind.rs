//! What a restore does of the erasures and removals the deployment made
//! after the checkpoint it restores.
//!
//! The commits, indexes and registrations a checkpoint names are as old as
//! it. A restore leaves out what was erased since, and gives each branch's
//! registration what its lineage's journal has suppressed since, as a
//! restore of one ledger from an archive does.

use fluree_db_api::retention::detached::{self, Rewound};
use fluree_db_api::retention::erasure::records::ErasureRecords;
use fluree_db_api::retention::erasure::ErasedCommit;
use fluree_db_api::retention::journal::Journal;
use fluree_db_api::retention::{registry, Registration};
use fluree_db_core::ContentId;
use std::collections::{BTreeMap, HashMap};

use crate::collect::{index_prefixes, schedule_keys};
use crate::copy::{gather, sha256_hex, Copier, CopyError, CopyResult};
use crate::erasures::{self, original, read_replacement, JOURNALS};
use crate::history::{commit_at, History};
use crate::plan::{BranchPlan, Plan};
use crate::Error;

/// Occurrences removed after the checkpoint and not erased, which a branch
/// holds as current state again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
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

/// Delete from the target what an earlier run of the job copied before the
/// repository knew of an erasure: the indexes and expiry schedules of the
/// branches it reached. A branch it did not reach that shares some of them
/// copies those again.
pub(crate) async fn take_back(copier: &Copier<'_>, plan: &Plan) -> CopyResult<()> {
    if copier.recorder.loaded == 0 {
        return Ok(());
    }
    let mut doomed = Vec::new();
    for branch in &plan.branches {
        if !copier.erasures.taints(plan, branch) {
            continue;
        }
        for prefix in index_prefixes(branch) {
            doomed.extend(copier.dst.list(&prefix).await?);
        }
        doomed.extend(schedule_keys(branch));
    }
    copier.recorder.forget(&doomed);
    let doomed: Vec<String> = doomed.iter().map(|key| copier.dst.key(key)).collect();
    Ok(copier.dst.store.delete_all(&doomed).await?)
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
    erasures::copy_journals(repo, target).await?;
    let records = &copier.erasures.records;
    if records.is_empty() {
        return Ok(());
    }
    gather(records.chains(), 8, |chain| {
        erasures::copy_chain(repo, target, chain)
    })
    .await?;
    erasures::copy_manifests(repo, target, plan).await?;

    let mut keys: HashMap<String, Vec<String>> = HashMap::new();
    for key in &history.walked {
        if let Some(id) = commit_at(key).filter(|id| copier.erasures.of(id).is_some()) {
            keys.entry(id.address_digest())
                .or_default()
                .push(key.to_string());
        }
    }
    let mut restored = ErasureRecords::default();
    for chain in records.chains() {
        let id = original(chain)?;
        let mut keys = keys.remove(&id.address_digest()).unwrap_or_default();
        keys.sort();
        if copier.recorder.loaded > 0 {
            // An earlier run of the job, from before the repository knew of
            // the erasure, may have copied them.
            delete_originals(copier, chain, &keys).await?;
        }
        let mut chain = chain.clone();
        chain.replaced_at = keys.iter().map(|k| format!("fluree:file://{k}")).collect();
        chain.locations_known = true;
        restored.add(chain).expect("one chain of a commit");
    }
    erasures::write_records(target, &restored).await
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
        let restart = copier.erasures.taints(plan, branch);
        // A dropped ledger takes its lineage's journal when it is restored
        // from the drop.
        let lineage = lineage_of(branch, history).filter(|_| branch.dropped.is_none());
        let journal = lineage
            .as_ref()
            .and_then(|lineage| journals.get(&lineage.address_digest()));
        if journal.is_none() && !(restart && branch.retention.is_some()) {
            continue;
        }
        let mut registration = match (&branch.retention, &lineage) {
            (Some(roots), _) => erasures::registration(&copier.src, roots).await?,
            (None, Some(lineage)) => Registration::of_lineage(lineage.to_string()),
            (None, None) => continue,
        };
        let mut changed = restart && registration.restart_schedule();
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
        erased: &|commit, slot| {
            let erased = id(commit).and_then(|id| copier.erasures.of(&id).cloned());
            erased.is_some_and(|chain| chain.redacted_slots().contains(&slot))
        },
    };
    registration
        .take_later(later, &rewound)
        .map_err(|e| corrupt(&branch.key, e))
}
