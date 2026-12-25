//! What a checkpoint reaches: per branch, the namespaces its objects are
//! found in and the roots a backup copies from.
//!
//! A branch is keyed `name:branch`, and a soft-dropped ledger's branch
//! `name:branch@instance`, so a dropped ledger and a live ledger of the same
//! name stay apart.

use fluree_db_api::retention::erasure::{ErasedCommit, ErasureJob};
use fluree_db_consensus::raft::state_machine::RefKey;
use fluree_db_consensus::raft::state_machine::{CanonicalValue, NameServiceCheckpoint, RefEntry};
use fluree_db_core::reasoning_index::{HeadPointer, ReasoningIndexes};
use fluree_db_core::{ContentId, ContentKind, LedgerId, StorageNamespace, StorageRoot};
use fluree_db_nameservice::{
    ConfigValue, DroppedLedger, GraphSourceRecord, GraphSourceType, NameBinding, NsRecord,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::repo::Coverage;
use crate::{Error, Result};

#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    pub branches: Vec<BranchPlan>,
    pub graph_sources: Vec<GraphSourcePlan>,
    /// Objects the checkpoint names that a backup does not copy.
    pub not_copied: Vec<String>,
    /// The manifests of the erasure activations the group had applied, by
    /// hash.
    pub activations: Vec<String>,
    /// Every erasure request the checkpoint knows, and whether the
    /// deployment had purged what it removed from the shared storage.
    pub erasures: HashMap<String, bool>,
}

impl Plan {
    /// Whether every request that erased part of `chain` was purged.
    pub fn purged(&self, chain: &ErasedCommit) -> bool {
        chain
            .steps
            .iter()
            .all(|step| self.erasures.get(&step.request_id) == Some(&true))
    }

    /// Take the requests in `purged`, which a checkpoint before this one or
    /// the run that took this one saw purged, to be purged here too. The
    /// record of a request goes with the branch it was made on, and what it
    /// removed from the other branches stays gone.
    pub fn recall(&mut self, purged: &[String]) {
        for request in purged {
            self.erasures.entry(request.clone()).or_insert(true);
        }
    }

    /// Whether the deployment has yet to purge some of `chain`. It never
    /// does for a request it has no job of, as when the branch the request
    /// was made on is gone.
    pub fn purging(&self, chain: &ErasedCommit) -> bool {
        chain
            .steps
            .iter()
            .any(|step| self.erasures.get(&step.request_id) == Some(&false))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BranchPlan {
    pub key: String,
    pub ledger: String,
    pub branch: String,
    /// The instance of a soft-dropped ledger.
    pub dropped: Option<String>,
    /// The branch's own namespace first, then its ancestors', in the order
    /// a branched store falls back through them.
    pub chain: Vec<StorageNamespace>,
    /// `None` for a branch with no commit yet, which can still have
    /// configuration.
    pub commit: Option<ContentId>,
    pub t: i64,
    pub index: Option<(ContentId, i64)>,
    /// Configuration and default-context objects.
    pub configs: Vec<ContentId>,
    pub retention: Option<RetentionRoots>,
    /// Reasoning indexes with a published generation, by index id.
    pub reasoning: Vec<(String, HeadPointer)>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RetentionRoots {
    /// The registration, as the branch's configuration record holds it.
    pub stored: Arc<serde_json::Value>,
    /// Registration chunks, by the SHA-256 of their bytes.
    pub chunks: Vec<String>,
    pub schedule: Option<ContentId>,
    /// It has erasure requests that are not published yet.
    pub proving: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct GraphSourcePlan {
    pub id: String,
    pub source_type: String,
    pub namespace: StorageNamespace,
    /// Its mapping documents, stored by content id in its folder.
    pub mappings: Vec<ContentId>,
}

/// Names what [`BranchPlan::fingerprint`] stands for having copied. Raised
/// when a release copies more of a branch than the one before it, so that
/// it does not take a branch an older release backed up as complete.
const COPIED: u32 = 1;

impl BranchPlan {
    /// A digest of everything the checkpoint names for the branch. Two
    /// checkpoints that give a branch the same one reach the same objects
    /// of it.
    pub fn fingerprint(&self) -> String {
        let named = serde_json::json!({
            "copied": COPIED,
            "key": self.key,
            "chain": self
                .chain
                .iter()
                .map(|ns| (ns.root().to_string(), ns.branch_prefix().to_string()))
                .collect::<Vec<_>>(),
            "commit": self.commit.as_ref().map(ToString::to_string),
            "index": self.index.as_ref().map(|(id, _)| id.to_string()),
            "configs": self.configs.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "retention": self.retention.as_ref().map(|r| {
                (&r.chunks, r.schedule.as_ref().map(ToString::to_string))
            }),
            "reasoning": self.reasoning,
        });
        hex::encode(Sha256::digest(named.to_string().as_bytes()))
    }

    /// Whether `coverage` has every index the checkpoint names for the
    /// branch.
    pub fn covered_by(&self, coverage: &Coverage) -> bool {
        (self.index.is_none() || coverage.index)
            && self
                .reasoning
                .iter()
                .all(|(id, _)| coverage.reasoning.contains(id))
    }
}

/// `branches` by the ledger they belong to, a branch after those it came
/// from. Branches of one ledger share objects (a fork starts with its
/// parent's index), so a copy takes them in turn.
pub(crate) fn by_ledger<'b>(
    branches: impl IntoIterator<Item = &'b BranchPlan>,
) -> Vec<Vec<&'b BranchPlan>> {
    let mut ledgers: BTreeMap<String, Vec<&BranchPlan>> = BTreeMap::new();
    for branch in branches {
        ledgers
            .entry(branch.chain[0].root().to_string())
            .or_default()
            .push(branch);
    }
    let mut ledgers: Vec<_> = ledgers.into_values().collect();
    for branches in &mut ledgers {
        branches.sort_by_key(|branch| branch.chain.len());
    }
    ledgers
}

/// The longest branch ancestry a plan follows; only a corrupt record
/// could make one longer.
const MAX_ANCESTRY: usize = 256;

pub(crate) fn plan(checkpoint: &NameServiceCheckpoint) -> Result<Plan> {
    let data = &checkpoint.data;
    let corrupt = |what: String| Error::Unsupported(format!("checkpoint: {what}"));

    let mut roots: HashMap<&str, StorageRoot> = HashMap::new();
    for (name, versioned) in &data.bindings {
        if let Some(json) = &versioned.json {
            let binding: NameBinding = serde_json::from_str(json)
                .map_err(|e| corrupt(format!("name binding of {name}: {e}")))?;
            roots.insert(name.as_str(), binding.root);
        }
    }
    let configs: HashMap<&str, ConfigPayloadRoots> = data
        .config
        .iter()
        .filter_map(|(id, stored)| {
            let payload = stored.payload.as_ref()?;
            Some((
                id.as_str(),
                ConfigPayloadRoots {
                    default_context: payload.default_context.clone(),
                    config_id: payload.config_id.clone(),
                    retention: payload
                        .extra
                        .get(fluree_db_api::retention::registry::EXTRA_KEY)
                        .map(|v: &CanonicalValue| serde_json::Value::from(v)),
                },
            ))
        })
        .collect();
    let mut reasoning: HashMap<&str, ReasoningIndexes> = HashMap::new();
    for (id, stored) in &data.reasoning_indexes {
        let indexes: ReasoningIndexes = serde_json::from_str(&stored.json)
            .map_err(|e| corrupt(format!("reasoning indexes of {id}: {e}")))?;
        reasoning.insert(id.as_str(), indexes);
    }

    let refs: HashMap<&RefKey, &RefEntry> = data.refs.iter().map(|(k, v)| (k, v)).collect();
    // A branch has a ref once it has a commit.
    let unborn: Vec<RefKey> = data
        .ledgers
        .iter()
        .flat_map(|(name, ledger)| {
            let branches = ledger.branches.iter();
            branches.map(|branch| RefKey::new(name.clone(), branch.clone()))
        })
        .filter(|key| !refs.contains_key(key))
        .collect();
    let mut branches = Vec::new();
    let registered = data.refs.iter().map(|(key, entry)| (key, Some(entry)));
    for (key, entry) in registered.chain(unborn.iter().map(|key| (key, None))) {
        let namespace = |branch: &str| -> Result<StorageNamespace> {
            Ok(match roots.get(key.ledger_name.as_str()) {
                Some(root) => root.namespace(branch),
                None => StorageNamespace::legacy(
                    &LedgerId::from_persisted_parts(&key.ledger_name, branch)
                        .map_err(|e| corrupt(e.to_string()))?,
                ),
            })
        };
        let mut chain = vec![namespace(&key.branch)?];
        let mut source = entry.and_then(|e| e.source_branch.clone());
        while let Some(parent) = source.take() {
            if chain.len() > MAX_ANCESTRY {
                return Err(corrupt(format!("branch ancestry of {}", key.ledger_id())));
            }
            chain.push(namespace(&parent)?);
            source = refs
                .get(&RefKey::new(key.ledger_name.clone(), parent))
                .and_then(|p| p.source_branch.clone());
        }
        let ledger_id = key.ledger_id();
        let config = configs.get(ledger_id.as_str());
        branches.push(BranchPlan {
            key: ledger_id.clone(),
            ledger: key.ledger_name.clone(),
            branch: key.branch.clone(),
            dropped: None,
            chain,
            commit: entry.map(|e| e.head.clone()),
            t: entry.map_or(0, |e| e.t),
            index: entry
                .and_then(|e| e.index.as_ref())
                .map(|i| (i.head.clone(), i.t)),
            configs: config.map(ConfigPayloadRoots::objects).unwrap_or_default(),
            retention: config
                .and_then(|c| c.retention.as_ref())
                .map(retention_roots)
                .transpose()?,
            reasoning: reasoning
                .get(ledger_id.as_str())
                .map(published_heads)
                .unwrap_or_default(),
        });
    }

    for (key, versioned) in &data.dropped {
        let Some(json) = &versioned.json else {
            continue;
        };
        let dropped: DroppedLedger = serde_json::from_str(json)
            .map_err(|e| corrupt(format!("dropped ledger {key}: {e}")))?;
        branches.extend(dropped_branches(&dropped)?);
    }

    let mut graph_sources = Vec::new();
    let mut not_copied = Vec::new();
    for (id, record) in &data.graph_sources {
        let (mappings, external) = mappings_of(record);
        not_copied.extend(external.into_iter().map(|address| {
            format!("graph source {id}: mapping at {address} (copy it separately)")
        }));
        if record.index_id.is_some() && index_recovery(&record.source_type) == IndexRecovery::None {
            not_copied.push(format!(
                "graph source {id}: its {:?} index, which this release cannot rebuild after a restore",
                record.source_type
            ));
        }
        graph_sources.push(GraphSourcePlan {
            id: id.clone(),
            source_type: format!("{:?}", record.source_type),
            namespace: record.storage_namespace(),
            mappings,
        });
    }

    let mut erasures = HashMap::new();
    for roots in branches.iter().filter_map(|b| b.retention.as_ref()) {
        for job in erasure_jobs(&roots.stored)? {
            let purged = job.storage_purged();
            let known = erasures.entry(job.request_id).or_insert(purged);
            *known &= purged;
        }
    }
    let activations = data.erasure.iter().flat_map(|e| &e.activations);
    let mut activations: Vec<String> = activations.map(|(_, a)| a.manifest.clone()).collect();
    activations.sort();
    activations.dedup();

    Ok(Plan {
        branches,
        graph_sources,
        not_copied,
        activations,
        erasures,
    })
}

struct ConfigPayloadRoots {
    default_context: Option<ContentId>,
    config_id: Option<ContentId>,
    retention: Option<serde_json::Value>,
}

impl ConfigPayloadRoots {
    fn objects(&self) -> Vec<ContentId> {
        self.default_context
            .iter()
            .chain(&self.config_id)
            .cloned()
            .collect()
    }

    fn of(config: &ConfigValue) -> Option<Self> {
        let payload = config.payload.as_ref()?;
        Some(Self {
            default_context: payload.default_context.clone(),
            config_id: payload.config_id.clone(),
            retention: payload
                .extra
                .get(fluree_db_api::retention::registry::EXTRA_KEY)
                .cloned(),
        })
    }
}

fn retention_roots(stored: &serde_json::Value) -> Result<RetentionRoots> {
    let cid = |field: &str| -> Result<Option<ContentId>> {
        match stored.get(field).and_then(|v| v.as_str()) {
            Some(s) => s.parse().map(Some).map_err(|_| {
                Error::Unsupported(format!("retention registration: {field} {s} is not an id"))
            }),
            None => Ok(None),
        }
    };
    Ok(RetentionRoots {
        chunks: fluree_db_api::retention::registry::named_chunks(stored)
            .into_iter()
            .collect(),
        schedule: cid("schedule")?,
        proving: erasure_jobs(stored)?.iter().any(ErasureJob::pending),
        stored: Arc::new(stored.clone()),
    })
}

fn erasure_jobs(stored: &serde_json::Value) -> Result<Vec<ErasureJob>> {
    fluree_db_api::retention::detached::jobs(stored)
        .map_err(|e| Error::Unsupported(format!("checkpoint: {e}")))
}

fn published_heads(indexes: &ReasoningIndexes) -> Vec<(String, HeadPointer)> {
    indexes
        .indexes
        .iter()
        .filter_map(|(id, entry)| Some((id.as_str().to_string(), entry.head.clone()?)))
        .collect()
}

fn dropped_branches(dropped: &DroppedLedger) -> Result<Vec<BranchPlan>> {
    let instance = dropped.instance.to_string();
    let by_branch: BTreeMap<&str, &NsRecord> = dropped
        .branches
        .iter()
        .map(|r| (r.branch.as_str(), r))
        .collect();
    let configs = dropped.configs.clone().unwrap_or_default();
    let mut out = Vec::new();
    for record in &dropped.branches {
        let mut chain = vec![dropped.root.namespace(&record.branch)];
        let mut source = record.source_branch.clone();
        while let Some(parent) = source.take() {
            if chain.len() > MAX_ANCESTRY {
                return Err(Error::Unsupported(format!(
                    "checkpoint: branch ancestry of dropped ledger {}",
                    dropped.name
                )));
            }
            chain.push(dropped.root.namespace(&parent));
            source = by_branch
                .get(parent.as_str())
                .and_then(|p| p.source_branch.clone());
        }
        let config = configs.get(&record.branch).and_then(ConfigPayloadRoots::of);
        let mut objects: Vec<ContentId> = config
            .as_ref()
            .map(ConfigPayloadRoots::objects)
            .unwrap_or_default();
        objects.extend(record.default_context.iter().cloned());
        objects.extend(record.config_id.iter().cloned());
        objects.sort();
        objects.dedup();
        out.push(BranchPlan {
            key: format!("{}:{}@{instance}", dropped.name, record.branch),
            ledger: dropped.name.clone(),
            branch: record.branch.clone(),
            dropped: Some(instance.clone()),
            chain,
            commit: record.commit_head_id.clone(),
            t: record.commit_t,
            index: record.index_head_id.clone().map(|id| (id, record.index_t)),
            configs: objects,
            retention: config
                .as_ref()
                .and_then(|c| c.retention.as_ref())
                .map(retention_roots)
                .transpose()?,
            reasoning: dropped
                .reasoning_indexes
                .get(&record.branch)
                .map(published_heads)
                .unwrap_or_default(),
        });
    }
    Ok(out)
}

/// How a graph source gets back the index a backup does not copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexRecovery {
    /// Resynchronised from its ledger.
    Resync,
    /// This release cannot rebuild it.
    None,
    /// It keeps no index.
    NotNeeded,
}

pub(crate) fn index_recovery(source_type: &GraphSourceType) -> IndexRecovery {
    match source_type {
        GraphSourceType::Bm25 | GraphSourceType::Vector => IndexRecovery::Resync,
        GraphSourceType::Geo | GraphSourceType::Unknown(_) => IndexRecovery::None,
        GraphSourceType::R2rml
        | GraphSourceType::Iceberg
        | GraphSourceType::Sql
        | GraphSourceType::Delta
        | GraphSourceType::Api => IndexRecovery::NotNeeded,
    }
}

/// A graph source's mappings: those stored by content id (copied), and those
/// at an address of the store (reported, not copied). A URL or an inline
/// mapping is neither.
fn mappings_of(record: &GraphSourceRecord) -> (Vec<ContentId>, Vec<String>) {
    let mut stored = Vec::new();
    let mut external = Vec::new();
    let config = serde_json::from_str(&record.config).unwrap_or_default();
    let mut sources = Vec::new();
    mapping_sources(&config, &mut sources);
    for source in sources {
        match ContentId::parse_canonical(source) {
            Some(id) if id.content_kind() == Some(ContentKind::GraphSourceMapping) => {
                stored.push(id);
            }
            _ if source.starts_with("fluree:") => external.push(source.to_string()),
            _ => {}
        }
    }
    (stored, external)
}

/// Every `source` of a `mapping`, and of each entry of a `mappings` list,
/// which is how an API source has them.
fn mapping_sources<'a>(value: &'a serde_json::Value, found: &mut Vec<&'a str>) {
    let source = |mapping: &'a serde_json::Value| mapping.get("source")?.as_str();
    match value {
        serde_json::Value::Object(map) => {
            found.extend(map.get("mapping").and_then(source));
            if let Some(serde_json::Value::Array(mappings)) = map.get("mappings") {
                found.extend(mappings.iter().filter_map(source));
            }
            map.values().for_each(|value| mapping_sources(value, found));
        }
        serde_json::Value::Array(values) => {
            values
                .iter()
                .for_each(|value| mapping_sources(value, found));
        }
        _ => {}
    }
}
