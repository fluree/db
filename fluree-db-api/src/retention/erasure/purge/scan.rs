//! Where the captured facts still are in what a purge inspects: the commits
//! and TTL schedules in the folders of every holding branch, live or
//! dropped, the indexes of the live ones, and the files nothing references
//! that are recorded as garbage under the live ones' ledgers.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use fluree_db_binary_index::{BinaryIndexStore, IndexRoot};
use fluree_db_core::{load_commit_by_id, ContentId, ContentStore, FlakeValue};
use fluree_db_nameservice::NsRecord;
use serde::{Deserialize, Serialize};

use super::structures::{IndexStructure, Reading, Reported, Residue};
use super::{Captured, PurgePlan};
use crate::retention::state::{FactKey, Schedule};
use crate::{ApiError, Fluree, Result};

/// What a scan found. It names files and branches, never a value.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeScan {
    /// Files under a live holder's ledger that nothing references, recorded
    /// as garbage by its last reconciliation or before, and not yet
    /// collected: commits a rebase or a lost race left, transaction
    /// documents of transactions that failed.
    pub unreferenced: Vec<String>,
    /// TTL schedules that still hold an erased fact.
    pub schedules: Vec<String>,
    /// Holders whose index still replays an erased assertion.
    pub indexed: Vec<String>,
    /// Holders whose dictionaries hold a captured value that no surviving
    /// occurrence uses.
    pub dictionary: Vec<String>,
    /// Holders whose statistics store may still count a captured value that
    /// no surviving occurrence uses, whose key is the value: a value table
    /// holding it, or a base segment's copy of its entry that the hot object
    /// shadows.
    #[serde(default)]
    pub statistics: Vec<String>,
    /// Index files and dictionaries a dropped holder still has, soft-dropped
    /// or retracted, and full-text or vector index files their heads no
    /// longer use, which the purge releases.
    #[serde(default)]
    pub unreleased: Vec<String>,
    /// Captured values a surviving occurrence uses, which may stay.
    pub in_use: usize,
}

impl PurgeScan {
    /// Nothing holds a captured value that the purge has not accounted for.
    pub fn clean(&self) -> bool {
        self.unreferenced.is_empty()
            && self.schedules.is_empty()
            && self.indexed.is_empty()
            && self.dictionary.is_empty()
            && self.statistics.is_empty()
            && self.unreleased.is_empty()
    }
}

/// The string `value` is interned as in the string dictionary, if any:
/// strings, JSON and generic durations, as the binary index encodes them,
/// and a triple term's literal.
fn dictionary_string(value: &FlakeValue) -> Option<Cow<'_, str>> {
    match value {
        FlakeValue::String(s) | FlakeValue::Json(s) => Some(Cow::Borrowed(s)),
        FlakeValue::Duration(d) => Some(Cow::Owned(d.to_canonical_string())),
        FlakeValue::TripleTerm(term) => dictionary_string(&term.o),
        _ => None,
    }
}

impl Fluree {
    /// Scan the holders of `plan`'s commits for `captured`.
    pub(crate) async fn scan_purge(
        &self,
        plan: &PurgePlan,
        captured: &[Captured],
    ) -> Result<PurgeScan> {
        let runtime = self.erasure_runtime()?;
        let mut holders: Vec<(NsRecord, Arc<dyn ContentStore>, bool)> = Vec::new();
        for id in &plan.rebuild {
            if let Some(record) = self.nameservice().lookup(id).await? {
                let store = self
                    .content_store_for_record_or_id(Some(&record), &record.storage_namespace())
                    .await?;
                holders.push((record, store, true));
            }
        }
        let commits: Vec<&str> = plan.commits.iter().map(String::as_str).collect();
        for (record, store) in self.dropped_holders(&commits).await? {
            holders.push((record, store, false));
        }
        // What survives in the holders' histories, an erased commit read as
        // its replacement, whether or not its original's file is still
        // stored. What no history reaches is the garbage collector's.
        let mut in_use: Vec<&FlakeValue> = Vec::new();
        // The same, with the property using it: a statistics table counts a
        // value per property.
        let mut property_values_in_use: HashSet<(fluree_db_core::Sid, FlakeValue)> = HashSet::new();
        let mut facts_in_use: Vec<FactKey> = Vec::new();
        // The dictionary strings of erased values, and those a surviving
        // occurrence interns too, whatever its type.
        let erased_strings: HashSet<String> = captured
            .iter()
            .filter_map(|c| dictionary_string(&c.flake.o))
            .map(Cow::into_owned)
            .collect();
        let mut strings_in_use: HashSet<String> = HashSet::new();
        let mut seen = HashSet::new();
        for (record, store, _) in &holders {
            let mut next: Vec<ContentId> = record.commit_head_id.iter().cloned().collect();
            while let Some(cid) = next.pop() {
                if !seen.insert(cid.address_digest()) {
                    continue;
                }
                let commit = load_commit_by_id(store.as_ref(), &cid).await?;
                next.extend(commit.parents.iter().cloned());
                for (_, flake) in commit.occurrences() {
                    if let Some(string) = dictionary_string(&flake.o) {
                        if erased_strings.contains(string.as_ref()) {
                            strings_in_use.insert(string.into_owned());
                        }
                    }
                    let Some(c) = captured.iter().find(|c| c.flake.o == flake.o) else {
                        continue;
                    };
                    if !in_use.contains(&&c.flake.o) {
                        in_use.push(&c.flake.o);
                    }
                    property_values_in_use.insert((flake.p.clone(), flake.o.clone()));
                    let key = FactKey::of(flake);
                    if captured.iter().any(|c| FactKey::of(&c.flake) == key)
                        && !facts_in_use.contains(&key)
                    {
                        facts_in_use.push(key);
                    }
                }
            }
        }

        // The holders' schedules, past the substitution.
        let prefix = runtime.index.address_prefix();
        let storage = self
            .admin_storage()
            .ok_or_else(|| ApiError::internal("a purge needs managed storage"))?;
        let mut scheduled: Vec<(String, &Captured)> = Vec::new();
        for (record, _, _) in &holders {
            let folder = format!("{prefix}{}/", record.storage_namespace().branch_prefix());
            for address in storage.list_prefix(&format!("{folder}retention/")).await? {
                if !address.ends_with(".frs") {
                    continue;
                }
                let Some(bytes) = runtime.index.read_raw(&address).await? else {
                    continue;
                };
                let schedule = Schedule::decode(&bytes)
                    .map_err(|e| ApiError::internal(format!("schedule {address}: {e}")))?;
                for (key, _) in schedule.entries() {
                    if let Some(c) = captured.iter().find(|c| FactKey::of(&c.flake) == *key) {
                        scheduled.push((address.clone(), c));
                    }
                }
            }
        }
        let mut unreferenced = BTreeSet::new();
        let roots: BTreeSet<_> = holders
            .iter()
            .filter(|(_, _, live)| *live)
            .map(|(r, _, _)| r.storage_namespace().root().clone())
            .collect();
        for root in &roots {
            unreferenced.extend(self.unresolved_garbage(root).await?);
        }
        // A schedule may hold a fact a surviving occurrence asserts again.
        let schedules: BTreeSet<String> = scheduled
            .into_iter()
            .filter(|(_, c)| !facts_in_use.contains(&FactKey::of(&c.flake)))
            .map(|(address, _)| address)
            .collect();

        // Each live holder's index, structure by structure.
        let unused_strings: Vec<&str> = erased_strings
            .difference(&strings_in_use)
            .map(String::as_str)
            .collect();
        let mut indexed = BTreeSet::new();
        let mut dictionary = BTreeSet::new();
        let mut statistics = BTreeSet::new();
        for (record, store, live) in &holders {
            let (true, Some(root_id)) = (*live, record.index_head_id.as_ref()) else {
                continue;
            };
            let state = self
                .load_queryable_state_with_store(store.clone(), record.clone())
                .await?;
            let own = self
                .captured_on(store.as_ref(), record.commit_head_id.as_ref(), captured)
                .await?;
            let root_bytes = store.get(root_id).await?;
            let root = IndexRoot::decode(&root_bytes)
                .map_err(|e| ApiError::internal(format!("index root {root_id}: {e}")))?;
            let reading = Reading {
                snapshot: &state.snapshot,
                index: state
                    .binary_store
                    .as_ref()
                    .and_then(|te| te.0.downcast_ref::<BinaryIndexStore>()),
                content: store.as_ref(),
                root: &root,
                current_format: fluree_db_binary_index::format::index_root::is_current_format(
                    &root_bytes,
                ),
                erased: &own,
                in_use: &property_values_in_use,
                unused_strings: &unused_strings,
            };
            for structure in IndexStructure::present_in(&root) {
                if structure.residue(&reading).await? != Residue::Found {
                    continue;
                }
                let holders = match structure.reported_as() {
                    Reported::Indexed => &mut indexed,
                    Reported::Dictionary => &mut dictionary,
                    Reported::Statistics => &mut statistics,
                };
                holders.insert(record.ledger_id.to_string());
            }
        }
        Ok(PurgeScan {
            unreferenced: unreferenced.into_iter().collect(),
            schedules: schedules.into_iter().collect(),
            indexed: indexed.into_iter().collect(),
            dictionary: dictionary.into_iter().collect(),
            statistics: statistics.into_iter().collect(),
            unreleased: {
                let mut files = self.dropped_index_files(&plan.commits).await?;
                files.extend(self.retracted_index_files(&plan.retracted).await?);
                files.extend(self.source_leftovers(plan).await?);
                files
            },
            in_use: in_use.len(),
        })
    }
}
