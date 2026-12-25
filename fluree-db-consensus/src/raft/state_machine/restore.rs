//! Installing a checkpoint into a new group.
//!
//! A checkpoint ([`NameServiceCheckpoint`]) carries the parts of a
//! [`NameServiceState`] that describe data: ledgers, branches and their
//! heads, bindings, configuration, idempotency answers, and the erasures its
//! branches read with. It leaves out what belongs to the group that wrote
//! it: queued work, membership, and what its members installed, cleaned and
//! were collecting.
//!
//! The install is a run of commands, because one command cannot carry a
//! large checkpoint. [`RestoreCommand::Begin`] names the checkpoint file by
//! its [`checkpoint_digest`] and the number of pieces it is sent in; one
//! [`RestoreCommand::Part`] carries each piece of the file's bytes, in any
//! order; [`RestoreCommand::Commit`] joins the pieces, checks them against
//! the digest, reads the checkpoint and moves its data into the state at
//! once. Nothing staged is visible before the commit. A restore is named
//! by an operation, so the proposer can stop and resume it: a repeated
//! begin for the same file reports the parts already staged, a repeated
//! part changes nothing, and once committed every command of the operation
//! answers with the commit.
//!
//! Only a group holding no data accepts a restore. Nothing in an existing
//! deployment proposes these commands, and every member of a group running
//! one must be on a release that applies them.

use super::{
    Activation, ApplyOutcome, FenceState, LedgerRecord, NameServiceState, RefEntry, RefKey,
    Response, StoredConfig, StoredReasoningIndexes, StoredStatus, VersionedJson,
};
use crate::IdempotencyCacheKey;
use fluree_db_nameservice::GraphSourceRecord;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::fmt::Debug;

/// The newest format [`NameServiceCheckpoint::from_json`] reads.
pub const CHECKPOINT_FORMAT: u32 = 2;

/// The format of a checkpoint without erasures. One with them is written in
/// format 2, so a release that would drop them refuses it.
const WITHOUT_ERASURES: u32 = 1;

/// The nameservice's data as of one applied log entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NameServiceCheckpoint {
    pub format: u32,
    /// The log entry the captured state was reduced through.
    pub source: CheckpointSource,
    pub data: CheckpointData,
}

/// The last log entry the state a checkpoint was captured from had applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointSource {
    pub term: u64,
    pub index: u64,
}

/// What a checkpoint carries of a [`NameServiceState`], each kind as entries
/// in key order.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CheckpointData {
    pub refs: Vec<(RefKey, RefEntry)>,
    pub ledgers: Vec<(String, LedgerRecord)>,
    pub retracted: Vec<RefKey>,
    pub idempotency: Vec<(IdempotencyCacheKey, ApplyOutcome)>,
    pub status: Vec<(String, StoredStatus)>,
    pub config: Vec<(String, StoredConfig)>,
    pub graph_sources: Vec<(String, GraphSourceRecord)>,
    pub bindings: Vec<(String, VersionedJson)>,
    pub dropped: Vec<(String, VersionedJson)>,
    pub fences: Vec<(RefKey, FenceState)>,
    pub reasoning_indexes: Vec<(String, StoredReasoningIndexes)>,
    /// `None` in a group that never accepted an erasure request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub erasure: Option<ErasureData>,
}

/// The erasures a group's branches read with. Erasure jobs name activations
/// by number, so a restored group keeps the numbers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureData {
    pub generations: Vec<(RefKey, u64)>,
    pub activations: Vec<(u64, Activation)>,
    pub next_activation: u64,
    /// The activations whose shared storage the leader had purged.
    pub purged: Vec<u64>,
    /// Whether the group collected garbage, as a purge needs and as it does
    /// from its first erasure request on.
    pub collecting: bool,
}

/// Why a state cannot be captured as a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CaptureRefusal {
    /// A restore is staged and not yet committed: the state holds none of
    /// its data.
    #[error("a restore is staged and not yet committed")]
    RestoreStaged,
}

/// Why checkpoint bytes cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum UnreadableCheckpoint {
    #[error(
        "checkpoint format {0} is not supported; this release reads formats up to {CHECKPOINT_FORMAT}"
    )]
    UnsupportedFormat(u32),
    #[error("checkpoint is malformed: {0}")]
    Malformed(String),
    /// Entries of one kind out of key order, or one key held twice.
    #[error("checkpoint {kind} are out of key order or repeated at {key}")]
    Unordered { kind: String, key: String },
}

impl NameServiceCheckpoint {
    /// `data` as captured at `source`, in the oldest format that holds it.
    pub fn new(source: CheckpointSource, data: CheckpointData) -> Self {
        Self {
            format: match data.erasure {
                None => WITHOUT_ERASURES,
                Some(_) => CHECKPOINT_FORMAT,
            },
            source,
            data,
        }
    }

    /// The checkpoint as JSON. Equal checkpoints write equal bytes.
    pub fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a checkpoint encodes as JSON")
    }

    /// Read a checkpoint, refusing a format this release does not know
    /// before reading anything else, and entries out of key order.
    pub fn from_json(bytes: &[u8]) -> Result<Self, UnreadableCheckpoint> {
        #[derive(Deserialize)]
        struct Format {
            format: u32,
        }
        let malformed = |e: serde_json::Error| UnreadableCheckpoint::Malformed(e.to_string());
        let Format { format } = serde_json::from_slice(bytes).map_err(malformed)?;
        if !(WITHOUT_ERASURES..=CHECKPOINT_FORMAT).contains(&format) {
            return Err(UnreadableCheckpoint::UnsupportedFormat(format));
        }
        let checkpoint: Self = serde_json::from_slice(bytes).map_err(malformed)?;
        checkpoint.data.check_order()?;
        Ok(checkpoint)
    }
}

/// The digest naming a checkpoint file: the SHA-256 of its bytes, in
/// lowercase hex.
pub fn checkpoint_digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn by_ref(a: &RefKey, b: &RefKey) -> Ordering {
    (&a.ledger_name, &a.branch).cmp(&(&b.ledger_name, &b.branch))
}

fn by_answer(a: &IdempotencyCacheKey, b: &IdempotencyCacheKey) -> Ordering {
    (&a.ledger_id, a.key.as_str()).cmp(&(&b.ledger_id, b.key.as_str()))
}

fn by_name(a: &String, b: &String) -> Ordering {
    a.cmp(b)
}

fn sorted<K, V>(
    map: impl IntoIterator<Item = (K, V)>,
    order: fn(&K, &K) -> Ordering,
) -> Vec<(K, V)> {
    let mut entries: Vec<(K, V)> = map.into_iter().collect();
    entries.sort_by(|(a, _), (b, _)| order(a, b));
    entries
}

/// Refuse `keys` unless each is after the one before.
fn in_order<'a, K: Debug + 'a>(
    kind: &str,
    keys: impl IntoIterator<Item = &'a K>,
    order: fn(&K, &K) -> Ordering,
) -> Result<(), UnreadableCheckpoint> {
    let mut keys = keys.into_iter();
    let Some(mut before) = keys.next() else {
        return Ok(());
    };
    for key in keys {
        if order(before, key) != Ordering::Less {
            return Err(UnreadableCheckpoint::Unordered {
                kind: kind.to_string(),
                key: format!("{key:?}"),
            });
        }
        before = key;
    }
    Ok(())
}

impl CheckpointData {
    /// The data `state` holds.
    pub fn capture(state: NameServiceState) -> Result<Self, CaptureRefusal> {
        if state.restore.staging.is_some() {
            return Err(CaptureRefusal::RestoreStaged);
        }
        let mut retracted: Vec<RefKey> = state.retracted.into_iter().collect();
        retracted.sort_by(by_ref);
        let reached = state.collect.enabled || state.erasure.next_activation > 0;
        let erasure = reached.then(|| ErasureData {
            generations: sorted(state.erasure.generations, by_ref),
            activations: state.erasure.activations.into_iter().collect(),
            next_activation: state.erasure.next_activation,
            purged: state.erasure_cleanup.purged.into_keys().collect(),
            collecting: state.collect.enabled,
        });
        Ok(Self {
            refs: sorted(state.refs, by_ref),
            ledgers: sorted(state.ledgers, by_name),
            retracted,
            idempotency: sorted(state.idempotency, by_answer),
            status: sorted(state.status, by_name),
            config: sorted(state.config, by_name),
            graph_sources: sorted(state.graph_sources, by_name),
            bindings: sorted(state.bindings, by_name),
            dropped: sorted(state.dropped, by_name),
            fences: sorted(state.fences, by_ref),
            reasoning_indexes: sorted(state.reasoning_indexes, by_name),
            erasure,
        })
    }

    /// Refuse entries of one kind out of key order: a checkpoint holding a
    /// key twice would install one of them silently.
    fn check_order(&self) -> Result<(), UnreadableCheckpoint> {
        fn keys<K, V>(entries: &[(K, V)]) -> impl Iterator<Item = &K> {
            entries.iter().map(|(key, _)| key)
        }
        in_order("refs", keys(&self.refs), by_ref)?;
        in_order("ledgers", keys(&self.ledgers), by_name)?;
        in_order("retracted", &self.retracted, by_ref)?;
        in_order("idempotency", keys(&self.idempotency), by_answer)?;
        in_order("status", keys(&self.status), by_name)?;
        in_order("config", keys(&self.config), by_name)?;
        in_order("graph_sources", keys(&self.graph_sources), by_name)?;
        in_order("bindings", keys(&self.bindings), by_name)?;
        in_order("dropped", keys(&self.dropped), by_name)?;
        in_order("fences", keys(&self.fences), by_ref)?;
        in_order("reasoning_indexes", keys(&self.reasoning_indexes), by_name)?;
        let Some(erasure) = &self.erasure else {
            return Ok(());
        };
        in_order("generations", keys(&erasure.generations), by_ref)?;
        in_order("activations", keys(&erasure.activations), u64::cmp)?;
        in_order("purged", &erasure.purged, u64::cmp)
    }
}

/// The restore part of [`NameServiceState`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RestoreState {
    /// A restore begun and neither committed nor aborted.
    pub staging: Option<Staging>,
    /// The restore that installed this group's data.
    pub restored: Option<RestoreRecord>,
}

/// A restore whose parts are being staged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Staging {
    pub operation: String,
    /// The [`checkpoint_digest`] of the file being restored.
    pub digest: String,
    pub parts: u32,
    /// The pieces of the file staged, by part number.
    pub received: BTreeMap<u32, Vec<u8>>,
}

/// A committed restore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreRecord {
    pub operation: String,
    /// The [`checkpoint_digest`] of the file installed.
    pub digest: String,
    /// Where the installed checkpoint was captured.
    pub source: CheckpointSource,
    /// The log index of the commit.
    pub log_index: u64,
}

/// Replicated restore commands. Variants are positional in the log: append
/// only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RestoreCommand {
    /// Stage a restore of the checkpoint file whose [`checkpoint_digest`]
    /// is `digest`, sent in `parts` pieces. Answered with the parts already
    /// staged, so a resumed operation sends only the rest.
    Begin {
        operation: String,
        digest: String,
        parts: u32,
    },
    /// Stage piece `number` of the file. The pieces joined in number order
    /// are the file.
    Part {
        operation: String,
        number: u32,
        #[serde(with = "serde_bytes")]
        bytes: Vec<u8>,
    },
    /// Install the staged file at once.
    Commit { operation: String },
    /// Discard the operation's staged parts.
    Abort { operation: String },
}

/// Why a restore command was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum RestoreRefusal {
    /// The group holds data a restore would mix with.
    #[error("the group holds data")]
    HoldsData,
    /// Another operation is staged, or installed this group's data.
    #[error("restore operation {operation} holds this group")]
    OtherOperation { operation: String },
    /// The operation is staged for, or installed, another file or part
    /// count.
    #[error("the operation is restoring another checkpoint file")]
    OtherCheckpoint,
    /// The operation has no staged parts.
    #[error("the operation has nothing staged")]
    NotStaged,
    /// The part number is not below the operation's part count.
    #[error("part {number} is past the operation's {parts} parts")]
    PartOutOfRange { number: u32, parts: u32 },
    /// The part is staged with other bytes.
    #[error("part {number} is staged with other bytes")]
    PartConflict { number: u32 },
    /// The commit came before these parts.
    #[error("parts {missing:?} are not staged")]
    MissingParts { missing: Vec<u32> },
    /// The staged parts joined are not the file the operation names: their
    /// digest is `found`.
    #[error("the staged parts have digest {found}, not the operation's")]
    DigestMismatch { found: String },
    /// The staged file is not a checkpoint this release reads.
    #[error(transparent)]
    Unreadable(UnreadableCheckpoint),
}

pub(super) fn apply(
    state: &mut NameServiceState,
    command: RestoreCommand,
    log_index: u64,
) -> Response {
    let refused = |reason| Response::RestoreRefused { reason };
    let other = |operation: &str| {
        refused(RestoreRefusal::OtherOperation {
            operation: operation.to_string(),
        })
    };
    match command {
        RestoreCommand::Begin {
            operation,
            digest,
            parts,
        } => {
            if let Some(done) = &state.restore.restored {
                return if done.operation != operation {
                    other(&done.operation)
                } else if done.digest != digest {
                    refused(RestoreRefusal::OtherCheckpoint)
                } else {
                    Response::Restored {
                        log_index: done.log_index,
                    }
                };
            }
            match &state.restore.staging {
                Some(s) if s.operation != operation => other(&s.operation),
                Some(s) if s.digest != digest || s.parts != parts => {
                    refused(RestoreRefusal::OtherCheckpoint)
                }
                Some(s) => Response::RestoreStaging {
                    received: s.received.keys().copied().collect(),
                },
                None if holds_data(state) => refused(RestoreRefusal::HoldsData),
                None => {
                    state.restore.staging = Some(Staging {
                        operation,
                        digest,
                        parts,
                        received: BTreeMap::new(),
                    });
                    Response::RestoreStaging {
                        received: Vec::new(),
                    }
                }
            }
        }
        RestoreCommand::Part {
            operation,
            number,
            bytes,
        } => {
            let staging = match staged(state, &operation) {
                Ok(staging) => staging,
                Err(response) => return *response,
            };
            if number >= staging.parts {
                return refused(RestoreRefusal::PartOutOfRange {
                    number,
                    parts: staging.parts,
                });
            }
            match staging.received.entry(number) {
                Entry::Vacant(slot) => {
                    slot.insert(bytes);
                }
                Entry::Occupied(staged) if *staged.get() != bytes => {
                    return refused(RestoreRefusal::PartConflict { number });
                }
                Entry::Occupied(_) => {}
            }
            Response::RestorePartStaged { number }
        }
        RestoreCommand::Commit { operation } => {
            let staging = match staged(state, &operation) {
                Ok(staging) => staging,
                Err(response) => return *response,
            };
            let missing: Vec<u32> = (0..staging.parts)
                .filter(|n| !staging.received.contains_key(n))
                .collect();
            if !missing.is_empty() {
                return refused(RestoreRefusal::MissingParts { missing });
            }
            if holds_data(state) {
                return refused(RestoreRefusal::HoldsData);
            }
            let staging = state.restore.staging.as_ref().expect("staged above");
            let mut file = Vec::with_capacity(staging.received.values().map(Vec::len).sum());
            for piece in staging.received.values() {
                file.extend_from_slice(piece);
            }
            let found = checkpoint_digest(&file);
            if found != staging.digest {
                return refused(RestoreRefusal::DigestMismatch { found });
            }
            let checkpoint = match NameServiceCheckpoint::from_json(&file) {
                Ok(checkpoint) => checkpoint,
                Err(unreadable) => return refused(RestoreRefusal::Unreadable(unreadable)),
            };
            drop(file);
            let staging = state.restore.staging.take().expect("staged above");
            install(state, checkpoint.data, log_index);
            state.restore.restored = Some(RestoreRecord {
                operation: staging.operation,
                digest: staging.digest,
                source: checkpoint.source,
                log_index,
            });
            Response::Restored { log_index }
        }
        RestoreCommand::Abort { operation } => {
            match (&state.restore.staging, &state.restore.restored) {
                (Some(s), _) if s.operation != operation => other(&s.operation),
                (Some(_), _) => {
                    state.restore.staging = None;
                    Response::RestoreAborted
                }
                (None, Some(done)) if done.operation == operation => Response::Restored {
                    log_index: done.log_index,
                },
                (None, _) => Response::RestoreAborted,
            }
        }
    }
}

/// The operation's staging, or the response to give instead: the commit's
/// answer once it has committed.
fn staged<'a>(
    state: &'a mut NameServiceState,
    operation: &str,
) -> Result<&'a mut Staging, Box<Response>> {
    let restored = state.restore.restored.as_ref();
    match state.restore.staging.as_mut() {
        Some(s) if s.operation == operation => Ok(s),
        Some(s) => Err(Box::new(Response::RestoreRefused {
            reason: RestoreRefusal::OtherOperation {
                operation: s.operation.clone(),
            },
        })),
        None => Err(Box::new(match restored {
            Some(done) if done.operation == operation => Response::Restored {
                log_index: done.log_index,
            },
            _ => Response::RestoreRefused {
                reason: RestoreRefusal::NotStaged,
            },
        })),
    }
}

/// Whether `state` holds anything a restore would mix with: anything but
/// what a new group has before its first write.
fn holds_data(state: &NameServiceState) -> bool {
    !(state.refs.is_empty()
        && state.ledgers.is_empty()
        && state.retracted.is_empty()
        && state.idempotency.is_empty()
        && state.queues.is_empty()
        && state.status.is_empty()
        && state.config.is_empty()
        && state.graph_sources.is_empty()
        && state.bindings.is_empty()
        && state.dropped.is_empty()
        && state.fences.is_empty()
        && state.reasoning_indexes.is_empty()
        && state.erasure.generations.is_empty()
        && state.erasure.next_activation == 0
        && !state.collect.enabled)
}

/// Move `data` into `state`, which holds none. Log indexes recorded by the
/// group that wrote the checkpoint mean nothing in this one: a ref and a
/// ledger are recorded as arriving at `log_index`, and so is the index head
/// revision of every branch with an index. Idempotency answers keep their
/// recorded index: eviction orders by it only among answers recorded in the
/// same millisecond, and breaks a tie it leaves on the key. Every member
/// installs the erasures and cleans after the purged ones again, as each
/// starts with what no earlier run reported.
fn install(state: &mut NameServiceState, data: CheckpointData, log_index: u64) {
    for (key, mut entry) in data.refs {
        entry.last_advanced_index = log_index;
        if entry.index.is_some() {
            state.index_seqs.insert(key.clone(), log_index);
        }
        state.refs.insert(key, entry);
    }
    for (name, mut ledger) in data.ledgers {
        ledger.created_index = log_index;
        state.ledgers.insert(name, ledger);
    }
    state.retracted.extend(data.retracted);
    state.idempotency.extend(data.idempotency);
    state.status.extend(data.status);
    state.config.extend(data.config);
    state.graph_sources.extend(data.graph_sources);
    state.bindings.extend(data.bindings);
    state.dropped.extend(data.dropped);
    state.fences.extend(data.fences);
    state.reasoning_indexes.extend(data.reasoning_indexes);
    if let Some(erasure) = data.erasure {
        state.erasure.generations.extend(erasure.generations);
        for (number, mut activation) in erasure.activations {
            activation.log_index = log_index;
            state.erasure.activations.insert(number, activation);
        }
        state.erasure.next_activation = erasure.next_activation;
        let purged = erasure.purged.into_iter().map(|n| (n, log_index));
        state.erasure_cleanup.purged.extend(purged);
        // A member that applies a restore checks its writes too.
        state.collect.enabled |= erasure.collecting;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::super::{
        apply, ApplyRecord, BodyKind, Cleaned, ClearMarker, ClearReason, CollectCommand,
        CollectState, Command, ConfigUpdate, ErasureState, Incarnation, IndexState, Installed,
        NewLedger, PoisonReason, PoisonRecord, QueueSubmission, RecordedTally, StoredConfigPayload,
    };
    use super::*;
    use crate::IdempotencyKey;
    use fluree_db_api::PolicyStats;
    use fluree_db_core::ContentId;
    use fluree_db_nameservice::GraphSourceType;
    use std::collections::{BTreeMap, HashMap};

    const OPERATION: &str = "restore-1";
    const SOURCE: CheckpointSource = CheckpointSource {
        term: 4,
        index: 900,
    };

    fn cid(seed: u8) -> ContentId {
        ContentId::new(fluree_db_api::ContentKind::Commit, &[seed])
    }

    fn cache_key(ledger_id: &str, key: &str) -> IdempotencyCacheKey {
        IdempotencyCacheKey::new(ledger_id, IdempotencyKey::new(key).unwrap())
    }

    /// A group's state holding one of everything a checkpoint keeps, and of
    /// everything it leaves behind.
    pub(crate) fn source_state() -> NameServiceState {
        let mut state = NameServiceState::new();
        for (index, ledger) in [(10, "a/db"), (11, "b/db")] {
            apply(
                &mut state,
                Command::CreateLedger(NewLedger {
                    ledger_id: ledger.into(),
                    branch: "main".into(),
                    created_at_millis: 1_000,
                }),
                index,
            );
        }
        state.refs.insert(
            RefKey::new("a/db", "main"),
            RefEntry {
                head: cid(1),
                t: 7,
                last_advanced_at_millis: 2_000,
                last_advanced_index: 40,
                index: Some(IndexState { head: cid(2), t: 5 }),
                source_branch: None,
                branches: 1,
            },
        );
        state.refs.insert(
            RefKey::new("b/db", "main"),
            RefEntry {
                head: cid(3),
                t: 2,
                last_advanced_at_millis: 2_100,
                last_advanced_index: 41,
                index: None,
                source_branch: None,
                branches: 0,
            },
        );
        state.index_seqs.insert(RefKey::new("a/db", "main"), 42);
        state.retracted.insert(RefKey::new("b/db", "main"));
        state.idempotency.insert(
            cache_key("a/db:main", "k1"),
            ApplyOutcome::Applied(ApplyRecord {
                request_cid: cid(4),
                body_cid: cid(5),
                body_kind: BodyKind::JsonLdInsert,
                recorded_at_millis: 3_000,
                head: cid(1),
                t: 7,
                recorded_index: 43,
                tally: Some(RecordedTally {
                    time: Some("1.5ms".into()),
                    fuel: Some(12.25),
                    policy: Some(
                        (0..16)
                            .map(|n| {
                                let stats = PolicyStats {
                                    executed: n,
                                    allowed: n,
                                };
                                (format!("urn:policy:{n}"), stats)
                            })
                            .collect(),
                    ),
                    reasoning: None,
                }),
                flake_count: 3,
            }),
        );
        state.idempotency.insert(
            cache_key("a/db:main", "k2"),
            ApplyOutcome::Failed(PoisonRecord {
                request_cid: cid(6),
                body_cid: cid(6),
                reason: PoisonReason::BodyMalformed {
                    error: "bad".into(),
                },
                recorded_index: 44,
                recorded_at_millis: 3_100,
            }),
        );
        state.status.insert(
            "a/db:main".into(),
            StoredStatus {
                v: 2,
                state: "ready".into(),
                extra: BTreeMap::new(),
            },
        );
        apply(
            &mut state,
            Command::PushConfig(Box::new(ConfigUpdate {
                ledger_id: "a/db:main".into(),
                expected: None,
                new: StoredConfig {
                    v: 1,
                    payload: Some(StoredConfigPayload {
                        default_context: Some(cid(7)),
                        config_id: None,
                        extra: BTreeMap::new(),
                    }),
                },
            })),
            45,
        );
        apply(
            &mut state,
            Command::PublishGraphSource {
                name: "search".into(),
                branch: "main".into(),
                source_type: GraphSourceType::Bm25,
                config: "{}".into(),
                dependencies: vec!["a/db:main".into()],
            },
            46,
        );
        for (name, json) in [("a/db", r#"{"instance":"i-a"}"#), ("b/db", "{}")] {
            state.bindings.insert(
                name.into(),
                VersionedJson {
                    version: 3,
                    json: Some(json.into()),
                },
            );
        }
        state.dropped.insert(
            "i-old".into(),
            VersionedJson {
                version: 1,
                json: Some(r#"{"name":"c/db"}"#.into()),
            },
        );
        state.fences.insert(
            RefKey::new("a/db", "main"),
            FenceState {
                fence: 9,
                frozen: false,
                source_branch: None,
                children: 0,
            },
        );
        state.reasoning_indexes.insert(
            "a/db:main".into(),
            StoredReasoningIndexes {
                v: 1,
                json: "[]".into(),
            },
        );
        state.erasure.generations = [(RefKey::new("a/db", "main"), 2)].into();
        for number in [0, 1] {
            state.erasure.activations.insert(
                number,
                Activation {
                    manifest: format!("m{number}"),
                    holders: vec![RefKey::new("a/db", "main")],
                    log_index: 46 + number,
                    applied_at_millis: 3_100,
                },
            );
        }
        state.erasure.next_activation = 2;
        state.erasure_cleanup.purged = [(0, 47)].into();
        state.collect.enabled = true;
        // What belongs to this group alone.
        let incarnation = Incarnation {
            process: 1,
            storage: 1,
        };
        state.erasure.tracking = true;
        state.erasure.holder_set = 5;
        state.erasure.holds = [(RefKey::new("b/db", "main"), 9_000)].into();
        state.erasure.installed = [(
            1,
            Installed {
                through: 2,
                incarnation,
            },
        )]
        .into();
        state.erasure_cleanup.cleaned = [(
            1,
            Cleaned {
                applied: 47,
                incarnation,
            },
        )]
        .into();
        apply(
            &mut state,
            Command::Collect(CollectCommand::Condemn {
                intent: "condemned".into(),
            }),
            47,
        );
        apply(
            &mut state,
            Command::EnqueueCommand(QueueSubmission {
                ledger_id: "a/db".into(),
                branch: "main".into(),
                idempotency: Some(cache_key("a/db:main", "queued")),
                request_cid: cid(8),
                body_cid: cid(8),
                body_kind: BodyKind::JsonLdInsert,
                applied_at_millis: 3_200,
            }),
            47,
        );
        state.recently_cleared.insert(
            RefKey::new("b/db", "main"),
            ClearMarker {
                reason: ClearReason::BranchRetracted,
                applied_at_millis: 3_300,
            },
        );
        state.configured_voters = [1, 2, 3].into();
        state.worker_eligible_voters = [1, 2].into();
        state.membership_index = 8;
        state
    }

    /// A group just formed: its membership applied, nothing written.
    fn new_group() -> NameServiceState {
        let mut state = NameServiceState::new();
        state.configured_voters = [7, 8].into();
        state.worker_eligible_voters = [7, 8].into();
        state.membership_index = 1;
        state
    }

    /// `state`'s data as a checkpoint file captured at [`SOURCE`].
    fn file_of(state: NameServiceState) -> Vec<u8> {
        NameServiceCheckpoint::new(SOURCE, CheckpointData::capture(state).unwrap()).to_json()
    }

    fn file() -> Vec<u8> {
        file_of(source_state())
    }

    /// `file` in pieces small enough that it takes several.
    fn pieces(file: &[u8]) -> Vec<Vec<u8>> {
        let pieces: Vec<Vec<u8>> = file.chunks(256).map(<[u8]>::to_vec).collect();
        assert!(pieces.len() > 3, "the fixture must span several parts");
        pieces
    }

    fn restore(command: RestoreCommand) -> Command {
        Command::Restore(command)
    }

    /// Begin restoring `file` in `parts` pieces.
    fn begin(file: &[u8], parts: usize) -> Command {
        restore(RestoreCommand::Begin {
            operation: OPERATION.into(),
            digest: checkpoint_digest(file),
            parts: parts as u32,
        })
    }

    fn part(number: usize, bytes: &[u8]) -> Command {
        restore(RestoreCommand::Part {
            operation: OPERATION.into(),
            number: number as u32,
            bytes: bytes.to_vec(),
        })
    }

    fn commit() -> Command {
        restore(RestoreCommand::Commit {
            operation: OPERATION.into(),
        })
    }

    fn abort(operation: &str) -> Command {
        restore(RestoreCommand::Abort {
            operation: operation.into(),
        })
    }

    fn refused(reason: RestoreRefusal) -> Response {
        Response::RestoreRefused { reason }
    }

    /// Stage every piece of `file` into `state` from `index` on, then
    /// commit: the commit's log index.
    fn restore_all(state: &mut NameServiceState, file: &[u8], mut index: u64) -> u64 {
        let pieces = pieces(file);
        assert_eq!(
            apply(state, begin(file, pieces.len()), index),
            Response::RestoreStaging {
                received: Vec::new()
            }
        );
        for (number, piece) in pieces.iter().enumerate() {
            index += 1;
            assert_eq!(
                apply(state, part(number, piece), index),
                Response::RestorePartStaged {
                    number: number as u32
                }
            );
        }
        index += 1;
        assert_eq!(
            apply(state, commit(), index),
            Response::Restored { log_index: index }
        );
        index
    }

    /// `data` as a group that installed it at `log_index` holds it.
    fn installed_at(mut data: CheckpointData, log_index: u64) -> CheckpointData {
        for (_, entry) in &mut data.refs {
            entry.last_advanced_index = log_index;
        }
        for (_, ledger) in &mut data.ledgers {
            ledger.created_index = log_index;
        }
        for (_, activation) in &mut data.erasure.as_mut().unwrap().activations {
            activation.log_index = log_index;
        }
        data
    }

    #[test]
    fn a_restore_installs_the_data_and_keeps_the_groups_own_state() {
        let data = CheckpointData::capture(source_state()).unwrap();
        let file = file();
        let mut target = new_group();
        let committed = restore_all(&mut target, &file, 2);

        assert_eq!(
            CheckpointData::capture(target.clone()).unwrap(),
            installed_at(data, committed),
            "everything a checkpoint keeps arrives, recorded at the commit"
        );
        assert_eq!(
            target.idempotency[&cache_key("a/db:main", "k1")].recorded_index(),
            43,
            "answers keep the index their group recorded"
        );
        assert_eq!(
            target.index_seqs,
            HashMap::from([(RefKey::new("a/db", "main"), committed)]),
            "every index head changed at the commit"
        );
        assert!(target.queues.is_empty() && target.recently_cleared.is_empty());
        assert!(!target
            .idempotency
            .contains_key(&cache_key("a/db:main", "queued")));
        assert_eq!(target.configured_voters, [7, 8].into());
        assert_eq!(target.worker_eligible_voters, [7, 8].into());
        assert_eq!(target.membership_index, 1);
        assert_eq!(
            target.erasure,
            ErasureState {
                generations: target.erasure.generations.clone(),
                activations: target.erasure.activations.clone(),
                next_activation: 2,
                ..Default::default()
            },
            "no member of this group has installed the erasures yet"
        );
        assert_eq!(
            target.erasure_cleanup.purged,
            [(0, committed)].into(),
            "each member cleans after the purge again"
        );
        assert!(target.erasure_cleanup.cleaned.is_empty());
        assert_eq!(
            target.collect,
            CollectState {
                enabled: true,
                ..Default::default()
            }
        );
        assert_eq!(
            target.restore,
            RestoreState {
                staging: None,
                restored: Some(RestoreRecord {
                    operation: OPERATION.into(),
                    digest: checkpoint_digest(&file),
                    source: SOURCE,
                    log_index: committed,
                }),
            }
        );
    }

    #[test]
    fn nothing_is_visible_until_the_commit() {
        let file = file();
        let pieces = pieces(&file);
        let mut target = new_group();
        apply(&mut target, begin(&file, pieces.len()), 2);
        for (number, piece) in pieces.iter().enumerate() {
            apply(&mut target, part(number, piece), 3 + number as u64);
        }
        assert!(!holds_data(&target));
        assert_eq!(
            CheckpointData::capture(target.clone()),
            Err(CaptureRefusal::RestoreStaged)
        );
        let bytes = target.to_snapshot().unwrap();
        assert_eq!(NameServiceState::from_snapshot(&bytes).unwrap(), target);
    }

    #[test]
    fn a_group_holding_data_refuses_a_restore() {
        let file = file();
        let mut source = source_state();
        assert_eq!(
            apply(&mut source, begin(&file, 1), 100),
            refused(RestoreRefusal::HoldsData)
        );

        // Data written while the restore is staged refuses its commit.
        let mut target = new_group();
        apply(&mut target, begin(&file, 1), 2);
        apply(&mut target, part(0, &file), 3);
        apply(
            &mut target,
            Command::CreateLedger(NewLedger {
                ledger_id: "late/db".into(),
                branch: "main".into(),
                created_at_millis: 0,
            }),
            4,
        );
        assert_eq!(
            apply(&mut target, commit(), 5),
            refused(RestoreRefusal::HoldsData)
        );
    }

    #[test]
    fn a_resumed_restore_reports_what_is_staged_and_commits_once() {
        let file = file();
        let pieces = pieces(&file);
        let count = pieces.len();
        let mut target = new_group();
        apply(&mut target, begin(&file, count), 2);
        apply(&mut target, part(1, &pieces[1]), 3);
        assert_eq!(
            apply(&mut target, begin(&file, count), 4),
            Response::RestoreStaging { received: vec![1] }
        );
        assert_eq!(
            apply(&mut target, part(1, &pieces[1]), 5),
            Response::RestorePartStaged { number: 1 }
        );
        assert_eq!(
            apply(&mut target, commit(), 6),
            refused(RestoreRefusal::MissingParts {
                missing: (0..count as u32).filter(|n| *n != 1).collect()
            })
        );
        let mut index = 7;
        for (number, piece) in pieces.iter().enumerate() {
            apply(&mut target, part(number, piece), index);
            index += 1;
        }
        assert_eq!(
            apply(&mut target, commit(), index),
            Response::Restored { log_index: index }
        );
        let installed = target.clone();
        assert_eq!(
            CheckpointData::capture(target.clone()).unwrap(),
            installed_at(CheckpointData::capture(source_state()).unwrap(), index)
        );
        let committed = Response::Restored { log_index: index };
        assert_eq!(apply(&mut target, commit(), index + 1), committed);
        assert_eq!(
            apply(&mut target, begin(&file, count), index + 2),
            committed
        );
        assert_eq!(
            apply(&mut target, part(0, &pieces[0]), index + 3),
            committed
        );
        assert_eq!(target, installed, "a repeat changes nothing");
    }

    /// A commit whose answer was lost, then an abort to clean up: the abort
    /// must not report the restore undone.
    #[test]
    fn an_abort_after_the_commit_reports_the_commit() {
        let file = file();
        let mut target = new_group();
        let committed = restore_all(&mut target, &file, 2);
        let installed = target.clone();
        assert_eq!(
            apply(&mut target, abort(OPERATION), committed + 1),
            Response::Restored {
                log_index: committed
            }
        );
        assert_eq!(target, installed);
        assert_eq!(
            apply(&mut target, abort("restore-2"), committed + 2),
            Response::RestoreAborted,
            "an operation with nothing staged has nothing to abort"
        );
    }

    /// A resumed operation sent another file of the same size: it must not
    /// combine the two.
    #[test]
    fn another_file_never_joins_the_one_an_operation_names() {
        let file = file();
        let mut changed = source_state();
        changed.dropped.insert(
            "i-old".into(),
            VersionedJson {
                version: 1,
                json: Some(r#"{"name":"d/db"}"#.into()),
            },
        );
        let other_file = file_of(changed);
        assert_eq!(other_file.len(), file.len());
        let other_pieces = pieces(&other_file);
        let pieces = pieces(&file);
        let count = pieces.len();
        let other = |number: usize| other_pieces[number].clone();
        let differing = (0..count)
            .find(|n| other(*n) != pieces[*n])
            .expect("the files differ in some piece");

        // The piece where they differ, from the other file.
        let mut target = new_group();
        apply(&mut target, begin(&file, count), 2);
        apply(&mut target, part(differing, &other(differing)), 3);
        assert_eq!(
            apply(&mut target, begin(&other_file, count), 4),
            refused(RestoreRefusal::OtherCheckpoint)
        );
        assert_eq!(
            apply(&mut target, part(differing, &pieces[differing]), 5),
            refused(RestoreRefusal::PartConflict {
                number: differing as u32
            })
        );
        assert_eq!(
            target.restore.staging.as_ref().unwrap().received[&(differing as u32)],
            other(differing),
            "the piece staged first is kept"
        );

        // The rest, alike in both: the joined bytes are the other file.
        let mut index = 6;
        for number in (0..count).filter(|n| *n != differing) {
            apply(&mut target, part(number, &pieces[number]), index);
            index += 1;
        }
        assert_eq!(
            apply(&mut target, commit(), index),
            refused(RestoreRefusal::DigestMismatch {
                found: checkpoint_digest(&other_file)
            })
        );
        assert!(!holds_data(&target));
        assert_eq!(
            apply(&mut target, abort(OPERATION), index + 1),
            Response::RestoreAborted
        );

        // After the commit, the operation answers only for its own file.
        let committed = restore_all(&mut target, &file, index + 2);
        assert_eq!(
            apply(&mut target, begin(&other_file, count), committed + 1),
            refused(RestoreRefusal::OtherCheckpoint)
        );
    }

    #[test]
    fn a_file_that_is_not_a_checkpoint_is_refused_at_the_commit() {
        let mut target = new_group();
        let unreadable = br#"{"format": 1, "source": {"term": 1, "index": 1}}"#;
        apply(&mut target, begin(unreadable, 1), 2);
        apply(&mut target, part(0, unreadable), 3);
        assert!(matches!(
            apply(&mut target, commit(), 4),
            Response::RestoreRefused {
                reason: RestoreRefusal::Unreadable(UnreadableCheckpoint::Malformed(_))
            }
        ));
        assert!(target.restore.restored.is_none() && !holds_data(&target));
    }

    #[test]
    fn one_operation_at_a_time() {
        let other = |operation: &str| {
            refused(RestoreRefusal::OtherOperation {
                operation: operation.into(),
            })
        };
        let file = file();
        let mut target = new_group();
        apply(&mut target, begin(&file, 2), 2);
        let second = RestoreCommand::Begin {
            operation: "restore-2".into(),
            digest: checkpoint_digest(&file),
            parts: 1,
        };
        assert_eq!(
            apply(&mut target, restore(second.clone()), 3),
            other(OPERATION)
        );
        assert_eq!(
            apply(&mut target, begin(&file, 3), 4),
            refused(RestoreRefusal::OtherCheckpoint)
        );
        assert_eq!(
            apply(&mut target, part(2, b"x"), 5),
            refused(RestoreRefusal::PartOutOfRange {
                number: 2,
                parts: 2
            })
        );
        assert_eq!(apply(&mut target, abort("restore-2"), 6), other(OPERATION));
        assert_eq!(
            apply(&mut target, abort(OPERATION), 7),
            Response::RestoreAborted
        );
        assert_eq!(
            apply(&mut target, commit(), 8),
            refused(RestoreRefusal::NotStaged)
        );

        assert_eq!(
            apply(&mut target, restore(second), 9),
            Response::RestoreStaging {
                received: Vec::new()
            }
        );
        apply(
            &mut target,
            restore(RestoreCommand::Part {
                operation: "restore-2".into(),
                number: 0,
                bytes: file.clone(),
            }),
            10,
        );
        apply(
            &mut target,
            restore(RestoreCommand::Commit {
                operation: "restore-2".into(),
            }),
            11,
        );
        assert_eq!(apply(&mut target, begin(&file, 2), 12), other("restore-2"));
    }

    /// A release from before erasures were carried would drop them, and
    /// serve what they erased: it must refuse the file.
    #[test]
    fn only_a_checkpoint_with_erasures_is_in_the_second_format() {
        let mut state = source_state();
        let with =
            NameServiceCheckpoint::new(SOURCE, CheckpointData::capture(state.clone()).unwrap());
        assert_eq!(with.format, 2);
        assert_eq!(NameServiceCheckpoint::from_json(&with.to_json()), Ok(with));

        state.erasure = ErasureState::default();
        state.erasure_cleanup = Default::default();
        state.collect = CollectState::default();
        let without = NameServiceCheckpoint::new(SOURCE, CheckpointData::capture(state).unwrap());
        assert_eq!(without.format, 1);
        let json = String::from_utf8(without.to_json()).unwrap();
        assert!(!json.contains("erasure"), "{json}");
        assert_eq!(
            NameServiceCheckpoint::from_json(json.as_bytes()),
            Ok(without)
        );
    }

    /// A key held twice would install one of its entries silently.
    #[test]
    fn entries_out_of_key_order_are_refused() {
        let mut checkpoint =
            NameServiceCheckpoint::new(SOURCE, CheckpointData::capture(source_state()).unwrap());
        let first = checkpoint.data.ledgers[0].clone();
        checkpoint.data.ledgers.insert(1, first);
        assert_eq!(
            NameServiceCheckpoint::from_json(&checkpoint.to_json()),
            Err(UnreadableCheckpoint::Unordered {
                kind: "ledgers".into(),
                key: r#""a/db""#.into(),
            })
        );
        checkpoint.data.ledgers.remove(1);
        checkpoint.data.retracted = vec![RefKey::new("b/db", "main"), RefKey::new("a/db", "x")];
        assert!(matches!(
            NameServiceCheckpoint::from_json(&checkpoint.to_json()),
            Err(UnreadableCheckpoint::Unordered { kind, .. }) if kind == "retracted"
        ));
    }
}
