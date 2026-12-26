//! Transactions the live store does not hold.
//!
//! A server takes a commit whose transaction it was not given, as when a
//! ledger cloned without its transactions is pushed: no query reads one. A
//! backup copies such a commit and lists it. A restore goes ahead without a
//! transaction only when it is listed; any other is one the repository
//! lost.
//!
//! One list stands for the whole repository, and the state names it. A walk
//! stops at sealed history, so a later checkpoint never comes by the commit
//! again, and a ledger can lack the transaction of every commit, which is
//! more than each manifest should repeat.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use fluree_db_core::ContentId;

use crate::copy::{candidate_keys, sha256_hex};
use crate::plan::Plan;
use crate::repo::{from_json, to_json, LeaseKeeper, Repository, MISSING};
use crate::{Error, Result};

/// A transaction a commit names that the live store did not hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissingTransaction {
    pub branch: String,
    pub commit: String,
    pub transaction: String,
    /// The store held something else in its place.
    pub damaged: bool,
}

/// A listed transaction, kept by the live key of the commit that names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Gap {
    pub commit: String,
    pub transaction: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub damaged: bool,
}

pub(crate) type Gaps = BTreeMap<String, Gap>;

/// A commit a walk did not write, because its transaction is neither in
/// the source nor listed.
#[derive(Debug, Clone)]
pub(crate) struct Unlisted {
    pub key: String,
    pub commit: ContentId,
    pub branch: String,
    pub transaction: ContentId,
}

impl std::fmt::Display for Unlisted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "transaction {} of commit {} of {} is not in the store",
            self.transaction, self.commit, self.branch
        )
    }
}

fn list_key(digest: &str) -> String {
    format!("{MISSING}{digest}.json")
}

/// The list `digest` names; empty when the state names none.
pub(crate) async fn listed(repo: &Repository, digest: Option<&str>) -> Result<Gaps> {
    let Some(digest) = digest else {
        return Ok(Gaps::new());
    };
    let key = list_key(digest);
    let corrupt = |message: &str| Error::Corrupt {
        key: key.clone(),
        message: message.to_string(),
    };
    let bytes = repo.store().get(&key).await?;
    let bytes = bytes.ok_or_else(|| corrupt("the list of missing transactions is gone"))?;
    if sha256_hex(&bytes) != digest {
        return Err(corrupt("is not the list its name says"));
    }
    from_json(&key, &bytes)
}

/// Make `gaps` the repository's list. It is on the device before a commit
/// is written without its transaction.
pub(crate) async fn list(repo: &Repository, lease: &LeaseKeeper, gaps: &Gaps) -> Result<()> {
    let bytes = to_json(gaps);
    let digest = sha256_hex(&bytes);
    lease.confirm().await?;
    repo.store().put(&list_key(&digest), &bytes).await?;
    repo.store().sync().await?;
    repo.update(|state| {
        state.check_held(lease.job())?;
        state.missing_transactions = Some(digest.clone());
        Ok(())
    })
    .await
}

/// Those of `gaps` in the folders `plan`'s branches read commits from, by
/// the branch whose own folder it is where there is one.
pub(crate) fn of(plan: &Plan, gaps: &Gaps) -> Vec<MissingTransaction> {
    if gaps.is_empty() {
        return Vec::new();
    }
    let mut folders: HashMap<String, &str> = HashMap::new();
    for own in [true, false] {
        for branch in &plan.branches {
            let Some(commit) = &branch.commit else {
                continue;
            };
            let chain = if own {
                &branch.chain[..1]
            } else {
                &branch.chain[1..]
            };
            for key in chain.iter().flat_map(|ns| candidate_keys(commit, ns)) {
                folders
                    .entry(folder(&key).to_string())
                    .or_insert(&branch.key);
            }
        }
    }
    gaps.iter()
        .filter_map(|(key, gap)| {
            Some(MissingTransaction {
                branch: (*folders.get(folder(key))?).to_string(),
                commit: gap.commit.clone(),
                transaction: gap.transaction.clone(),
                damaged: gap.damaged,
            })
        })
        .collect()
}

fn folder(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(folder, _)| folder)
}
