//! Deleting permanently erased data from the repository.
//!
//! Once the deployment has purged an erasure from its own storage, a
//! collection deletes from every checkpoint what the erasure removed: the
//! original commits and their transactions, the replacements a later step
//! superseded, and the indexes and expiry schedules captured before the
//! purge. Those checkpoints then restore by rebuilding their indexes. The
//! commits and transactions no checkpoint reaches go too
//! ([`crate::unreached`]).
//!
//! It waits for the deployment because until then the newest checkpoint
//! holds no clean index: deleting the old one would make the next backup
//! copy a whole index again, where the purge rewrites a few of its leaves.
//!
//! An original is the only copy of what it holds, so none is deleted before
//! the proofs of its erasure verify.

use fluree_db_api::retention::erasure::records::{self, ErasureRecords};
use fluree_db_api::retention::erasure::ErasedCommit;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::copy::{candidate_keys, CopyResult};
use crate::erasures::{self, original, Erasures};
use crate::plan::Plan;
use crate::repo::{name_of, Repository};
use crate::store::Area;
use crate::Result;

/// What of the erasures known here is to be deleted now.
pub(crate) struct Purge {
    /// The erasures to delete for, where their originals are, those already
    /// deleted for included.
    pub erasures: Erasures,
    /// Whether there are others among them than were deleted for before.
    pub fresh: bool,
    /// The live keys of what goes whatever the indexes hold.
    pub doomed: Vec<String>,
    /// `chains` with the folders their originals were found in, to be
    /// recorded before they go.
    pub placed: ErasureRecords,
    /// [`name_of`] `erasures`.
    pub name: Option<String>,
    /// Why the erasure of a commit was left alone.
    pub unverified: Vec<String>,
}

/// Work out what to delete for the erasures in `known`, given the plans of
/// every retained checkpoint, newest last, and of those that expired. `done`
/// names the erasures deleted for before. `None` when nothing is due.
pub(crate) async fn prepare(
    repo: &Repository,
    known: &ErasureRecords,
    plans: &[&Plan],
    expired: &[&Plan],
    done: Option<&str>,
) -> CopyResult<Option<Purge>> {
    let objects = erasures::objects(repo);
    let Some(newest) = plans.last() else {
        return Ok(None);
    };
    let mut unverified = Vec::new();
    let mut due = ErasureRecords::default();
    let mut replacements = HashMap::new();
    for chain in known.chains().filter(|chain| !newest.purging(chain)) {
        match verify(repo, &objects, chain).await? {
            Ok(replacement) => {
                replacements.insert(chain.commit.clone(), replacement);
                due.add(chain.clone()).expect("one chain of a commit");
            }
            Err(why) => unverified.push(format!("the erasure of commit {}: {why}", chain.commit)),
        }
    }
    if due.is_empty() && unverified.is_empty() {
        return Ok(None);
    }

    let name = name_of(&due);
    if name.is_none() || name.as_deref() == done {
        return Ok(Some(Purge {
            erasures: Erasures::new(due),
            fresh: false,
            doomed: Vec::new(),
            placed: ErasureRecords::default(),
            name,
            unverified,
        }));
    }
    let chains: Vec<ErasedCommit> = due.chains().cloned().collect();
    let mut erasures = Erasures::new(due);
    let branches = plans.iter().chain(expired).flat_map(|plan| &plan.branches);
    let branches: Vec<_> = branches.collect();
    erasures
        .locate(&objects, &chains, branches.iter().copied())
        .await?;

    let mut doomed = superseded(&objects, known, &erasures, plans).await?;
    let mut placed = ErasureRecords::default();
    for mut chain in chains {
        let id = original(&chain)?;
        let folders = branches.iter().flat_map(|branch| &branch.chain);
        let keys: BTreeSet<String> = folders
            .flat_map(|ns| candidate_keys(&id, ns))
            .filter(|key| erasures.held_at(key))
            .collect();
        for key in &keys {
            let address = format!("fluree:file://{key}");
            if !chain.replaced_at.contains(&address) {
                chain.replaced_at.push(address);
            }
        }
        let keys: Vec<String> = keys.into_iter().collect();
        doomed.extend(erasures::transactions(
            &chain,
            &replacements[&chain.commit],
            &keys,
        ));
        doomed.extend(keys);
        placed.add(chain).expect("one chain of a commit");
    }
    Ok(Some(Purge {
        erasures,
        fresh: true,
        doomed,
        placed,
        name,
        unverified,
    }))
}

/// The replacement of `chain`'s commit, once its proofs verify.
async fn verify(
    repo: &Repository,
    objects: &Area,
    chain: &ErasedCommit,
) -> CopyResult<std::result::Result<Vec<u8>, String>> {
    let (_, replacement) = match erasures::read_replacement(objects, chain).await {
        Ok(read) => read,
        Err(crate::copy::CopyError::Missing(why)) => return Ok(Err(why)),
        Err(e) => return Err(e),
    };
    let mut receipts = Vec::new();
    let mut authorizations = Vec::new();
    for step in &chain.steps {
        let key = records::proof_key(&step.proof);
        match objects.get(&key).await? {
            Some(receipt) => receipts.push(receipt),
            None => return Ok(Err(format!("{key} is missing"))),
        }
        let key = records::authorization_key(&step.request_id);
        authorizations.push(objects.get(&key).await?);
    }
    let verifier = Arc::clone(repo.verifier());
    let verified = records::verify(
        verifier,
        chain,
        replacement.clone(),
        receipts,
        &authorizations,
    );
    Ok(match verified.await {
        Ok(()) => Ok(replacement),
        Err(e) => Err(e.to_string()),
    })
}

/// The replacements stored here that nothing reads any more: each still
/// holds what a later step of its commit's erasure removed.
async fn superseded(
    objects: &Area,
    known: &ErasureRecords,
    due: &Erasures,
    plans: &[&Plan],
) -> CopyResult<Vec<String>> {
    let mut needed: HashSet<String> = HashSet::new();
    let mut need = |replacement: &str| {
        needed.extend(records::replacement_key(replacement).ok());
    };
    for chain in known.chains() {
        let is_due = original(chain).is_ok_and(|id| due.of(&id).is_some());
        let from = if is_due {
            chain.steps.len().saturating_sub(1)
        } else {
            0
        };
        chain.steps[from..]
            .iter()
            .for_each(|s| need(&s.replacement));
    }
    let known = Erasures::new(known.clone());
    for branch in plans.iter().flat_map(|plan| &plan.branches) {
        if let Some(roots) = branch.retention.as_ref().filter(|r| r.proving) {
            let registration = erasures::registration(objects, roots).await?;
            for (replacement, _) in known.proved(&registration) {
                need(&replacement);
            }
        }
    }
    let mut stored = objects.list(&records::replacement_prefix()).await?;
    stored.retain(|key| !needed.contains(key));
    Ok(stored)
}

impl Purge {
    /// Record where the originals were, so a restore of a checkpoint that
    /// holds one still knows its folder reads it as its replacement.
    pub async fn record(&self, repo: &Repository) -> Result<()> {
        erasures::write_records(&erasures::objects(repo), &self.placed)
            .await
            .map_err(erasures::failure)?;
        Ok(repo.store().sync().await?)
    }
}
