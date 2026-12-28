//! Raft state machine — the replicated nameservice.
//!
//! The state machine is the authoritative source of:
//!
//! - Ledger lifecycle (which ledgers exist, their governance config,
//!   their branches) — [`NameServiceState::ledgers`].
//! - Branch heads (the canonical commit hash for each `ledger:branch`)
//!   — [`NameServiceState::refs`].
//! - Replicated idempotency cache, so cross-leader retries dedup —
//!   [`NameServiceState::idempotency`].
//!
//! All state is small, in-memory, and serializable as one blob for
//! snapshot/restore. Commit and transaction-body bytes live in the
//! content store — the state machine only carries content ids.
//!
//! [`apply`] is the entry point: pure logic over `&mut NameServiceState`,
//! a [`Command`], and the log index the command was committed at;
//! returns a [`Response`] describing the outcome.

use crate::raft::NodeId;
use crate::IdempotencyCacheKey;
use fluree_db_api::{ContentId, PolicyStats, TrackingTally};
use fluree_db_core::ledger_id::{format_ledger_id, split_ledger_id};
use fluree_db_nameservice::{
    ConfigPayload, ConfigValue, GraphSourceRecord, GraphSourceType, RefKind, RefValue,
    StatusPayload, StatusValue,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use thiserror::Error;

mod collect;
mod erasure;
mod restore;
pub use collect::{CollectCommand, CollectState, Intent};
pub use erasure::{
    generation, holder_state, view_generation, ActivateErasure, Activation, ActivationRefusal,
    Cleaned, CleanupState, ErasureCommand, ErasureState, HolderState, Incarnation, Installed,
};
/// A state holding one of everything a checkpoint keeps and leaves behind.
#[cfg(test)]
pub(crate) use restore::tests::source_state as checkpoint_fixture;
pub use restore::{
    checkpoint_digest, CaptureRefusal, CheckpointData, CheckpointSource, NameServiceCheckpoint,
    RestoreCommand, RestoreRecord, RestoreRefusal, RestoreState, Staging, UnreadableCheckpoint,
    CHECKPOINT_FORMAT,
};

/// Postcard-friendly mirror of [`TrackingTally`].
///
/// `TrackingTally` uses `#[serde(skip_serializing_if = "Option::is_none")]`
/// — intended for JSON, but postcard is a positional binary format
/// and silently drops the corresponding fields at deserialize time.
/// We mirror the shape here without the skip attribute and convert
/// at the consensus boundary. Carried on [`AdvanceRefArgs`] and
/// cached in [`ApplyRecord`] so idempotent retries return the
/// original submission's tally.
///
/// The nested `reasoning` field uses [`RecordedReasoningTally`] for
/// the same reason — `fluree_db_core::tracking::ReasoningTally` has
/// its own skip-on-None field (`capped_reason`) that would silently
/// drop on the wire.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RecordedTally {
    pub time: Option<String>,
    pub fuel: Option<f64>,
    /// In key order, so equal checkpoints write equal bytes. Postcard
    /// encodes any map alike, so records written as a hash map decode.
    pub policy: Option<BTreeMap<String, PolicyStats>>,
    pub reasoning: Option<RecordedReasoningTally>,
}

/// Postcard-friendly mirror of
/// [`fluree_db_core::tracking::ReasoningTally`]. See
/// [`RecordedTally`] for why a mirror is needed; this type strips the
/// `skip_serializing_if` on `capped_reason` so the field always rides
/// at the same byte offset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedReasoningTally {
    pub capped: bool,
    pub capped_reason: Option<String>,
    pub derived_facts: u64,
    pub iterations: u64,
    pub duration_ms: u64,
}

impl From<&fluree_db_core::tracking::ReasoningTally> for RecordedReasoningTally {
    fn from(r: &fluree_db_core::tracking::ReasoningTally) -> Self {
        Self {
            capped: r.capped,
            capped_reason: r.capped_reason.clone(),
            // Absent only in a policy-restricted tally, which no recorded
            // submission carries (a write evaluates no reasoning).
            derived_facts: r.derived_facts.unwrap_or_default(),
            iterations: r.iterations.unwrap_or_default(),
            duration_ms: r.duration_ms,
        }
    }
}

impl From<RecordedReasoningTally> for fluree_db_core::tracking::ReasoningTally {
    fn from(r: RecordedReasoningTally) -> Self {
        fluree_db_core::tracking::ReasoningTally {
            capped: r.capped,
            capped_reason: r.capped_reason,
            derived_facts: Some(r.derived_facts),
            iterations: Some(r.iterations),
            duration_ms: r.duration_ms,
            // Not carried: adding them would change the positional wire form
            // of records already in the log. A retried submission reports the
            // cap without naming its rules, which rule set ran, or over
            // which data.
            capped_rules: Vec::new(),
            pending_rules: Vec::new(),
            evaluation_time: None,
            rules_fired: std::collections::BTreeMap::new(),
            rule_set: None,
            rules: Vec::new(),
            rules_source: None,
            data: None,
            index: None,
        }
    }
}

impl From<&TrackingTally> for RecordedTally {
    fn from(t: &TrackingTally) -> Self {
        Self {
            time: t.time.clone(),
            fuel: t.fuel,
            policy: t
                .policy
                .as_ref()
                .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
            reasoning: t.reasoning.as_deref().map(RecordedReasoningTally::from),
        }
    }
}

impl From<RecordedTally> for TrackingTally {
    fn from(r: RecordedTally) -> Self {
        TrackingTally {
            time: r.time,
            fuel: r.fuel,
            policy: r.policy.map(|p| p.into_iter().collect()),
            // `policy_enforcement` is a read-path signal and is never set on a
            // transaction tally, so it is deliberately absent from the recorded
            // mirror — adding a field would shift every postcard byte offset.
            policy_enforcement: None,
            reasoning: r.reasoning.map(|r| Box::new(r.into())),
            // Likewise read-path only (SQL pushdown statements, and the count
            // of any the response elided).
            sql: None,
            sql_elided: None,
        }
    }
}

/// Composite identity of a single branch within a ledger.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RefKey {
    pub ledger_name: String,
    pub branch: String,
}

impl RefKey {
    pub fn new(ledger_name: impl Into<String>, branch: impl Into<String>) -> Self {
        Self {
            ledger_name: ledger_name.into(),
            branch: branch.into(),
        }
    }

    /// Canonical `name:branch` ledger ID.
    pub fn ledger_id(&self) -> String {
        format_ledger_id(&self.ledger_name, &self.branch)
    }

    /// The same id, validated, for consumers keyed by [`LedgerId`].
    pub fn id(&self) -> Result<fluree_db_core::LedgerId, fluree_db_core::LedgerIdParseError> {
        fluree_db_core::LedgerId::from_persisted_parts(&self.ledger_name, &self.branch)
    }
}

/// Latest published index for a branch: the content id of the
/// index root plus the logical time it covers up through. Bundled
/// so the "head present" and "t present" cases can't drift apart
/// at the type level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexState {
    /// Content id of the index root blob.
    pub head: ContentId,
    /// Logical time the index covers up through. Always `<=` the
    /// containing [`RefEntry::t`] (we never publish an index over
    /// commits we haven't applied) and strictly monotonic across
    /// [`Command::AdvanceIndexHead`] applies.
    pub t: i64,
}

/// Authoritative head for one branch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefEntry {
    /// Content id of the commit blob this branch currently points at.
    pub head: ContentId,
    /// Logical time of the head commit.
    pub t: i64,
    /// Leader-supplied wall-clock at advancement, milliseconds since
    /// the Unix epoch. Metadata only — not used for equality,
    /// ordering, or eviction decisions.
    pub last_advanced_at_millis: u64,
    /// Log index at which the advancement was committed by Raft.
    /// Source of truth for time-of-event lookups and any index-based
    /// eviction policy.
    pub last_advanced_index: u64,
    /// Latest published index head + t for this branch, or `None`
    /// if no index has been built yet. Advanced by
    /// [`Command::AdvanceIndexHead`] (typically driven by the
    /// indexer running on the current leader).
    pub index: Option<IndexState>,
    /// Branch this one was forked from, or `None` for roots and for
    /// branches that came into being through [`Command::AdvanceRef`]'s
    /// self-healing path. Always serialized — postcard is positional
    /// and would drop a `skip_serializing_if` field on the wire.
    pub source_branch: Option<String>,
    /// Count of child branches forked from this one via
    /// [`Command::CreateBranch`]. [`Command::DropBranch`] refuses to
    /// remove a branch whose `branches` count is non-zero.
    pub branches: u32,
}

/// Lifecycle record for one ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRecord {
    /// Leader-supplied wall-clock at creation, milliseconds since the
    /// Unix epoch. Metadata only.
    pub created_at_millis: u64,
    /// Log index at which the ledger was created.
    pub created_index: u64,
    /// Branches registered on this ledger. Populated by
    /// [`Command::CreateLedger`] (on init) and the self-healing branch
    /// add inside [`Command::AdvanceRef`]. Drained by
    /// [`Command::PurgeBranch`]; an empty `branches` list triggers
    /// removal of the `LedgerRecord` so the ledger name can be reused.
    pub branches: Vec<String>,
}

/// Replicated idempotency cache entry: enough state to answer a
/// duplicate submission, but no leader-side details. A different
/// leader handling a retry can't reconstruct full typed receipts
/// (per-op fields like Merge's `commits_copied` aren't replicated),
/// so this layer carries a minimal kit (op kind, commit identity,
/// tally) — enough for status lookups to answer "yes it committed"
/// after a leader transition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApplyRecord {
    /// CAS identifier of the [`crate::QueuedRequest`] envelope this
    /// commit was staged from (see `Command::EnqueueCommand`). Held
    /// so the adapter can release the envelope blob on cache eviction.
    pub request_cid: ContentId,
    /// Idempotency comparison key — a hash over the canonical body
    /// only (see [`QueuedRequest::canonical_body_bytes`]). Compared
    /// against the new submission's body CID under the same
    /// idempotency key; a mismatch surfaces as
    /// [`Response::BodyHashMismatch`].
    pub body_cid: ContentId,
    /// Which operation kind staged this commit. Carried so a
    /// post-leader-transition status lookup can reconstruct the
    /// right `OperationReceipt` variant from the replicated state;
    /// the in-process moka cache holds the full typed receipt, this
    /// only marks the variant.
    pub body_kind: BodyKind,
    /// Wall-clock at which the cache entry was recorded, milliseconds
    /// since the Unix epoch. Used by `Command::EvictIdempotency` to
    /// age out entries past their TTL.
    pub recorded_at_millis: u64,
    /// Head commit produced by the original submission.
    pub head: ContentId,
    /// Logical time of that commit.
    pub t: i64,
    /// Log index at which the cache entry was recorded.
    pub recorded_index: u64,
    /// Tracking accounting from the original submission. `None` if
    /// the original didn't request tracking; carried so idempotent
    /// retries return what the original asked for.
    pub tally: Option<RecordedTally>,
    /// Flake count from the original submission. Carried so
    /// idempotent retries (post-cache-eviction or post-leader-
    /// transition) return the same flake count the original
    /// observed instead of a degraded zero. Only meaningful for
    /// [`BodyKind`] variants whose commits produce flakes.
    pub flake_count: u64,
}

/// Cached outcome of a previously-processed request, keyed in
/// [`NameServiceState::idempotency`] by its [`IdempotencyCacheKey`].
/// One enum spanning both success and failure cases — `K` was
/// processed once, here's what happened. Retries with the same
/// `K` and matching `request_cid` short-circuit to the cached
/// outcome without re-running.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ApplyOutcome {
    /// Request applied successfully; head advanced to the
    /// referenced commit.
    Applied(ApplyRecord),
    /// Request was poisoned — permanent failure or retry budget
    /// exhausted. Future retries with the same `K` get the
    /// cached failure.
    Failed(PoisonRecord),
}

impl ApplyOutcome {
    /// Envelope CID held by this outcome — the full
    /// [`crate::QueuedRequest`] blob the adapter releases on
    /// idempotency eviction.
    pub fn request_cid(&self) -> &ContentId {
        match self {
            ApplyOutcome::Applied(r) => &r.request_cid,
            ApplyOutcome::Failed(r) => &r.request_cid,
        }
    }

    /// Canonical-body CID used to detect "same key, different body"
    /// misuse at idempotency-cache lookup time.
    pub fn body_cid(&self) -> &ContentId {
        match self {
            ApplyOutcome::Applied(r) => &r.body_cid,
            ApplyOutcome::Failed(r) => &r.body_cid,
        }
    }

    /// Wall-clock the entry was recorded at, in millis since epoch.
    pub fn recorded_at_millis(&self) -> u64 {
        match self {
            ApplyOutcome::Applied(r) => r.recorded_at_millis,
            ApplyOutcome::Failed(r) => r.recorded_at_millis,
        }
    }

    /// Raft log index that recorded the entry: a tiebreaker for
    /// eviction ordering. Unique among entries this group recorded
    /// (each apply produces at most one); a restored entry keeps the
    /// index its own group recorded.
    pub fn recorded_index(&self) -> u64 {
        match self {
            ApplyOutcome::Applied(r) => r.recorded_index,
            ApplyOutcome::Failed(r) => r.recorded_index,
        }
    }
}

/// One pending transactor request awaiting worker processing. The
/// body itself lives in shared CAS — only the CID and a kind
/// discriminator travel through Raft. See the design doc for the
/// full rationale.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    pub queue_id: u64,
    /// Log index at which [`Command::EnqueueCommand`] applied.
    pub enqueued_index: u64,
    /// Leader-supplied wall-clock at enqueue, milliseconds since
    /// the Unix epoch.
    pub enqueued_at_millis: u64,
    /// Idempotency key if the caller supplied one. The matching
    /// body-CID check uses [`Self::body_cid`].
    pub idempotency: Option<IdempotencyCacheKey>,
    /// CAS identifier of the [`crate::QueuedRequest`] envelope
    /// holding the body and per-request context. Written by the
    /// proposing committer before the [`Command::EnqueueCommand`]
    /// proposal — guaranteed present once the entry lands.
    pub request_cid: ContentId,
    /// Hash over the canonical body bytes (see
    /// [`crate::QueuedRequest::canonical_body_bytes`]). Used for
    /// the in-flight "same key, different body" check so callers
    /// can retry without their transient per-request fields
    /// (timestamps, tracking) tripping a false mismatch.
    pub body_cid: ContentId,
    /// Discriminator the worker uses to choose its processing
    /// path (stage vs verify-pushed-chain).
    pub body_kind: BodyKind,
}

// `BodyKind` and `From<&TransactionBody> for BodyKind` live at the
// crate root so non-raft consumers (e.g. `SubmissionState::Committed`)
// can reference them without enabling the `raft` feature. The state
// machine just imports them.
pub use crate::BodyKind;

/// Failure outcome recorded when a worker poisons a queue entry.
/// Distinct from [`ApplyRecord`] (which only records successes)
/// so the two cases are unambiguous at lookup time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoisonRecord {
    pub request_cid: ContentId,
    /// Canonical-body CID for idempotency comparison. See
    /// [`ApplyRecord::body_cid`] — same semantics.
    pub body_cid: ContentId,
    pub reason: PoisonReason,
    pub recorded_index: u64,
    pub recorded_at_millis: u64,
}

/// Why a queue entry was poisoned. Carried in [`PoisonRecord`]
/// and in [`crate::SubmissionError`] flavours surfaced to clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PoisonReason {
    /// Worker exhausted its retry budget on transient errors.
    /// `attempts` is the actual final retry count.
    StagingFailed { error: String, attempts: u32 },
    /// Body refused at staging time — invalid JSON-LD / Turtle /
    /// SPARQL, schema violation, etc.
    BodyMalformed { error: String },
    /// Policy or SHACL rejected the staged commit.
    PolicyViolation { error: String },
    /// Body referenced a ledger that doesn't exist.
    LedgerNotFound { ledger_id: String },
    /// Push body's `commit_chain[0].parent` didn't match the
    /// branch's head at worker check time.
    PushCasFailed {
        head_at_worker: Option<ContentId>,
        expected_by_chain: Option<ContentId>,
    },
    /// Worker panicked. Last-resort variant; the rest are typed
    /// to encourage operator-friendly error reporting.
    WorkerPanic { message: String },
    /// The transaction's novelty is at or above the ledger's novelty
    /// ceiling, so it cannot commit however far novelty drains.
    /// (Appended: variants are positional.)
    NoveltyDeltaTooLarge { error: String },
}

/// Reason a head-mutating admin command cleared a per-branch
/// queue. Recorded inside [`ClearMarker`] so the next worker's
/// [`Command::ApplyHead`] sees a meaningful
/// [`DesyncReason::QueueCleared`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClearReason {
    BranchDropped,
    BranchPurged,
    BranchHeadReset,
    /// Branch was soft-dropped via `RetractLedger`. The queue is
    /// drained alongside flipping the `retracted` flag so an
    /// already-staged worker can't race a head-advance past the
    /// retraction point.
    BranchRetracted,
}

/// Short-lived marker a head-mutating admin command stamps when
/// it clears a non-empty queue. [`Command::ApplyHead`] /
/// [`Command::PoisonQueueEntry`] consume it to surface a
/// meaningful [`DesyncReason::QueueCleared`] instead of the
/// fallback `InvariantViolated`. `applied_at_millis` lets
/// [`Command::EvictIdempotency`] sweep markers that no worker ever
/// consumed (no in-flight propose at clear time) so the map can't
/// grow unbounded across cluster lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearMarker {
    pub reason: ClearReason,
    pub applied_at_millis: u64,
}

/// Bounds the replicated cost of the per-branch queues. Held on
/// [`NameServiceState`] so the apply path consults the same values
/// on every node. No wiring sets it today — every node uses
/// [`QueueConfig::default`], which keeps it deterministic across the
/// cluster; a configuration surface would have to replicate the
/// values (e.g. via a command) so all nodes agree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConfig {
    /// Maximum queue depth per `RefKey`. Isolates branches from
    /// each other.
    pub per_branch_cap: usize,
    /// Maximum sum across every branch. Safety net for "N branches
    /// each at cap."
    pub global_cap: usize,
}

impl QueueConfig {
    /// Defaults documented in `docs/design/raft-command-queue.md`.
    pub const DEFAULT_PER_BRANCH: usize = 1024;
    pub const DEFAULT_GLOBAL: usize = 16384;
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            per_branch_cap: Self::DEFAULT_PER_BRANCH,
            global_cap: Self::DEFAULT_GLOBAL,
        }
    }
}

/// State machine state. Serializable as a single blob for
/// snapshotting (see [`NameServiceState::to_snapshot`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NameServiceState {
    pub refs: HashMap<RefKey, RefEntry>,
    pub ledgers: HashMap<String, LedgerRecord>,
    /// Branches marked retracted (soft-dropped) but not yet purged.
    /// The branch's [`LedgerRecord`] entry and [`RefEntry`] (if born)
    /// stay in place so the name can't be reused until
    /// [`Command::PurgeBranch`] runs.
    pub retracted: HashSet<RefKey>,
    /// One cache spanning successful and failed applies — see
    /// [`ApplyOutcome`]. A retry of `K` with matching `request_cid`
    /// returns the cached variant without re-running.
    pub idempotency: HashMap<IdempotencyCacheKey, ApplyOutcome>,
    /// Per-branch FIFO of transactor work pending worker processing.
    /// See `docs/design/raft-command-queue.md`.
    #[serde(default)]
    pub queues: HashMap<RefKey, VecDeque<QueueEntry>>,
    /// Monotonic generator for [`QueueEntry::queue_id`]. State-machine
    /// local; never exposed to clients.
    #[serde(default)]
    pub next_queue_id: u64,
    /// Short-lived markers a head-mutating admin command leaves so
    /// the next [`Command::ApplyHead`] for that branch reports a
    /// meaningful [`DesyncReason::QueueCleared`]. Cleared by the
    /// `ApplyHead` apply that observes them, or swept by
    /// [`Command::EvictIdempotency`] past their TTL.
    #[serde(default)]
    pub recently_cleared: HashMap<RefKey, ClearMarker>,
    /// Lifetime count of idempotency entries removed by
    /// `Command::EvictIdempotency`.
    #[serde(default)]
    pub evicted_idempotency_count: u64,
    /// Queue depth limits. Configured at bootstrap and replicated
    /// in state so every node enforces the same caps.
    #[serde(default)]
    pub queue_config: QueueConfig,
    /// Per-`alias:branch` operational status pushed via
    /// [`fluree_db_nameservice::StatusPublisher::push_status_fenced`]. The
    /// read path falls back to [`StatusValue::initial`] when the
    /// branch is registered but no record lives here.
    #[serde(default)]
    pub status: HashMap<String, StoredStatus>,
    /// Per-`alias:branch` configuration pushed via
    /// [`fluree_db_nameservice::ConfigPublisher::push_config_fenced`]. The
    /// read path falls back to [`ConfigValue::unborn`] when the
    /// branch is registered but no record lives here.
    #[serde(default)]
    pub config: HashMap<String, StoredConfig>,
    /// Non-ledger graph source records (BM25, Vector, Geo, R2RML,
    /// Iceberg) keyed by `name:branch`. Mutated through the three
    /// [`fluree_db_nameservice::GraphSourcePublisher`] commands:
    /// [`Command::PublishGraphSource`] upserts the config side
    /// (preserving any existing index pointer; a retraction is cleared,
    /// so a create after a drop comes back active),
    /// [`Command::PublishGraphSourceIndex`] advances the index
    /// pointer with strict monotonicity, and
    /// [`Command::RetractGraphSource`] flips the retracted flag.
    #[serde(default)]
    pub graph_sources: HashMap<String, GraphSourceRecord>,
    /// Subset of the configured voter set the cluster considers
    /// eligible to host commit workers. Read by the per-node worker
    /// supervisor's `compute_desired_owners` as the rendezvous-hash
    /// input; mutated by [`Command::SetWorkerEligibility`] proposed
    /// from the current leader's liveness monitor. Empty when the
    /// state machine hasn't observed an explicit eligibility yet —
    /// the supervisor falls back to the raft membership in that
    /// case so a fresh cluster works without explicit init.
    pub worker_eligible_voters: BTreeSet<NodeId>,
    /// The currently-configured voter set, mirrored from the raft
    /// `last_membership` by the state-machine adapter on every
    /// `EntryPayload::Membership` apply. Held here so apply paths
    /// stay pure — [`apply_set_worker_eligibility`]'s validation and
    /// quorum check both read it directly instead of threading the
    /// voter set through the `apply` signature. The adapter resets
    /// [`worker_eligible_voters`](Self::worker_eligible_voters) to
    /// this set on every membership change so newly-added voters
    /// start eligible and removed voters disappear from both sets.
    pub configured_voters: BTreeSet<NodeId>,
    /// Name bindings, keyed by ledger name. Appended after every
    /// field above, so a snapshot taken before bindings still decodes
    /// through [`NameServiceStateV1`].
    pub bindings: HashMap<String, VersionedJson>,
    /// The dropped-ledger registry, keyed by instance id.
    pub dropped: HashMap<String, VersionedJson>,
    /// The fence and frozen flag of each branch created under a binding.
    pub fences: HashMap<RefKey, FenceState>,
    /// Permanent erasure: generations, holds and activations.
    pub erasure: ErasureState,
    /// Collection's open intents.
    pub collect: CollectState,
    /// What members cleaned after a purge; see [`CleanupState`].
    pub erasure_cleanup: CleanupState,
    /// The log index of the membership in force: what a check of every
    /// member, such as collection's enabling, is bound to.
    pub membership_index: u64,
    /// Per-`name:branch` reasoning-indexes documents, as JSON.
    pub reasoning_indexes: HashMap<String, StoredReasoningIndexes>,
    /// Each branch's index head revision, the record's `index_seq`: the log
    /// index of the command that last changed the head. It rises with every
    /// change, and every member derives the same one whichever snapshot it
    /// restored from; a head no member saw change since a snapshot without
    /// revisions has none (`0`).
    pub index_seqs: HashMap<RefKey, u64>,
    /// A checkpoint restore staged or committed; see [`RestoreCommand`].
    /// Appended after every field above, so a snapshot taken before it
    /// still decodes through [`NameServiceStateV2`].
    pub restore: RestoreState,
}

/// A branch's reasoning-indexes document: its compare-and-swap version and the
/// document as JSON, which postcard cannot carry structurally (it holds
/// internally tagged enums and open JSON).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredReasoningIndexes {
    pub v: i64,
    pub json: String,
}

/// A name binding or dropped-ledger entry: its version, and the value as
/// JSON, since postcard cannot carry the flattened shapes those types
/// serialize to. A deleted item keeps its version with `json: None`, so
/// versions never repeat for a key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedJson {
    pub version: u64,
    pub json: Option<String>,
}

/// The fence a branch's writers must present, and whether a drop has
/// frozen the branch.
///
/// Lineage normally lives on the branch's [`RefEntry`], which exists only
/// once the branch has a head. While it is unborn, its source branch and
/// child count are kept here, and its first head moves them onto the entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceState {
    pub fence: u64,
    pub frozen: bool,
    pub source_branch: Option<String>,
    pub children: u32,
}

/// An unborn branch's source branch and child count, for the [`RefEntry`]
/// its first head creates.
fn unborn_lineage(state: &NameServiceState, key: &RefKey) -> (Option<String>, u32) {
    state
        .fences
        .get(key)
        .map(|f| (f.source_branch.clone(), f.children))
        .unwrap_or_default()
}

/// A branch record for [`Command::InsertBranchRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FencedBranchRecord {
    pub key: RefKey,
    /// `None` only for a record written before fencing.
    pub fence: Option<u64>,
    pub frozen: bool,
    pub retracted: bool,
    /// Commit head and its t; `None` for an unborn branch.
    pub head: Option<(ContentId, i64)>,
    pub index: Option<IndexState>,
    pub source_branch: Option<String>,
    pub branches: u32,
    pub applied_at_millis: u64,
}

/// [`NameServiceState`] as snapshotted before name bindings. Postcard is
/// positional, so a snapshot an earlier release took decodes only in this
/// shape.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct NameServiceStateV1 {
    refs: HashMap<RefKey, RefEntry>,
    ledgers: HashMap<String, LedgerRecord>,
    retracted: HashSet<RefKey>,
    idempotency: HashMap<IdempotencyCacheKey, ApplyOutcome>,
    queues: HashMap<RefKey, VecDeque<QueueEntry>>,
    next_queue_id: u64,
    recently_cleared: HashMap<RefKey, ClearMarker>,
    evicted_idempotency_count: u64,
    queue_config: QueueConfig,
    status: HashMap<String, StoredStatus>,
    config: HashMap<String, StoredConfig>,
    graph_sources: HashMap<String, GraphSourceRecord>,
    worker_eligible_voters: BTreeSet<NodeId>,
    configured_voters: BTreeSet<NodeId>,
}

impl From<NameServiceStateV1> for NameServiceState {
    fn from(v1: NameServiceStateV1) -> Self {
        Self {
            refs: v1.refs,
            ledgers: v1.ledgers,
            retracted: v1.retracted,
            idempotency: v1.idempotency,
            queues: v1.queues,
            next_queue_id: v1.next_queue_id,
            recently_cleared: v1.recently_cleared,
            evicted_idempotency_count: v1.evicted_idempotency_count,
            queue_config: v1.queue_config,
            status: v1.status,
            config: v1.config,
            graph_sources: v1.graph_sources,
            worker_eligible_voters: v1.worker_eligible_voters,
            configured_voters: v1.configured_voters,
            bindings: HashMap::new(),
            dropped: HashMap::new(),
            fences: HashMap::new(),
            erasure: ErasureState::default(),
            collect: CollectState::default(),
            erasure_cleanup: CleanupState::default(),
            membership_index: 0,
            reasoning_indexes: HashMap::new(),
            index_seqs: HashMap::new(),
            restore: RestoreState::default(),
        }
    }
}

/// [`NameServiceState`] as snapshotted before restores: every field up to
/// [`NameServiceState::index_seqs`].
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
struct NameServiceStateV2 {
    refs: HashMap<RefKey, RefEntry>,
    ledgers: HashMap<String, LedgerRecord>,
    retracted: HashSet<RefKey>,
    idempotency: HashMap<IdempotencyCacheKey, ApplyOutcome>,
    queues: HashMap<RefKey, VecDeque<QueueEntry>>,
    next_queue_id: u64,
    recently_cleared: HashMap<RefKey, ClearMarker>,
    evicted_idempotency_count: u64,
    queue_config: QueueConfig,
    status: HashMap<String, StoredStatus>,
    config: HashMap<String, StoredConfig>,
    graph_sources: HashMap<String, GraphSourceRecord>,
    worker_eligible_voters: BTreeSet<NodeId>,
    configured_voters: BTreeSet<NodeId>,
    bindings: HashMap<String, VersionedJson>,
    dropped: HashMap<String, VersionedJson>,
    fences: HashMap<RefKey, FenceState>,
    erasure: ErasureState,
    collect: CollectState,
    erasure_cleanup: CleanupState,
    membership_index: u64,
    reasoning_indexes: HashMap<String, StoredReasoningIndexes>,
    index_seqs: HashMap<RefKey, u64>,
}

impl From<NameServiceStateV2> for NameServiceState {
    fn from(v2: NameServiceStateV2) -> Self {
        Self {
            refs: v2.refs,
            ledgers: v2.ledgers,
            retracted: v2.retracted,
            idempotency: v2.idempotency,
            queues: v2.queues,
            next_queue_id: v2.next_queue_id,
            recently_cleared: v2.recently_cleared,
            evicted_idempotency_count: v2.evicted_idempotency_count,
            queue_config: v2.queue_config,
            status: v2.status,
            config: v2.config,
            graph_sources: v2.graph_sources,
            worker_eligible_voters: v2.worker_eligible_voters,
            configured_voters: v2.configured_voters,
            bindings: v2.bindings,
            dropped: v2.dropped,
            fences: v2.fences,
            erasure: v2.erasure,
            collect: v2.collect,
            erasure_cleanup: v2.erasure_cleanup,
            membership_index: v2.membership_index,
            reasoning_indexes: v2.reasoning_indexes,
            index_seqs: v2.index_seqs,
            restore: RestoreState::default(),
        }
    }
}

/// Replicated commands the state machine accepts.
///
/// One operation per variant — kept narrow so [`apply`] is
/// straightforward to reason about.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    /// Advance the published index head for a branch. Driven by the
    /// indexer running on the current leader after it finishes a
    /// build. Apply enforces strict monotonicity and rejects index
    /// claims for commits the state machine hasn't applied yet.
    AdvanceIndexHead(NewIndexHead),
    /// Rewrite the published index head for a branch with relaxed
    /// monotonicity: accepts `new.t == existing.t` so an admin
    /// reindex can land a fresh root at the same commit watermark.
    /// `new.t < existing.t` is still rejected, and the
    /// commits-not-yet-applied guard from
    /// [`Self::AdvanceIndexHead`] still fires.
    RewriteIndexHead(NewIndexHead),
    /// Register a branch on a ledger. The branch starts unborn — no
    /// [`RefEntry`] is created until the first
    /// [`Command::ApplyHead`] for the branch.
    CreateLedger(NewLedger),
    /// Fork a new branch from an existing one. Increments the
    /// source branch's child counter and records parentage on the
    /// new [`RefEntry`]. The new branch is born with the source's
    /// current head (or `at_commit` if supplied).
    CreateBranch(NewBranch),
    /// Drop a branch created via [`Command::CreateBranch`] (or
    /// implicit branch creation through [`Command::ApplyHead`]),
    /// decrementing the parent's child counter when applicable.
    /// Refuses to remove a branch whose own `branches` count is
    /// non-zero. Unlike [`Command::PurgeBranch`], not idempotent on
    /// missing branches — returns `LedgerNotFound`.
    DropBranch {
        ledger_id: String,
        branch: String,
        /// Leader-supplied wall-clock at proposal time. Stamped into
        /// the [`recently_cleared`](NameServiceState::recently_cleared)
        /// marker so [`Command::EvictIdempotency`] can age out
        /// markers no worker ever consumed.
        applied_at_millis: u64,
    },
    /// Non-monotonic head reset for rebase/merge rollback. Sets
    /// head, t, and index from the supplied snapshot regardless of
    /// the branch's current values. A `commit_head_id: None`
    /// snapshot removes the [`RefEntry`] (branch becomes unborn).
    ResetHead {
        ledger_id: String,
        branch: String,
        snapshot: ResetHeadSnapshot,
        /// See [`Command::DropBranch::applied_at_millis`].
        applied_at_millis: u64,
    },
    /// Soft-drop a branch: mark it retracted but leave its
    /// [`LedgerRecord`] and [`RefEntry`] entries in place so the
    /// alias can't be reused. Drains the per-branch queue alongside
    /// the flag flip (head-mutating semantics — see
    /// [`Response::Retracted`]). Idempotent.
    RetractLedger {
        ledger_id: String,
        branch: String,
        /// See [`Command::DropBranch::applied_at_millis`].
        applied_at_millis: u64,
    },
    /// Hard-drop a branch: remove its [`RefEntry`], retraction mark,
    /// and entry from the parent [`LedgerRecord::branches`]. Removes
    /// the `LedgerRecord` itself when its branches list empties.
    /// Idempotent. Refuses with [`Response::BranchHasChildren`] if
    /// the branch still has children, like [`Self::DropBranch`] — a
    /// whole-ledger drop composes these leaf-first, so the guard
    /// never blocks it (the parent's child count is already 0).
    PurgeBranch {
        ledger_id: String,
        branch: String,
        /// See [`Command::DropBranch::applied_at_millis`].
        applied_at_millis: u64,
    },
    /// Signal that the named content blob is no longer referenced
    /// and may be released by the content store. The state machine
    /// doesn't mutate state on this — the entry's role is to let
    /// every node's content store act in sync.
    ReleaseContent { id: ContentId },
    /// Compare-and-set one branch's commit or index head. Mirrors
    /// the [`fluree_db_nameservice::RefPublisher::compare_and_set_ref_fenced`]
    /// contract: returns [`Response::RefCasConflict`] on mismatch
    /// and enforces per-kind monotonicity on the update
    /// (`new.t > current.t` for [`RefKind::CommitHead`],
    /// `new.t >= current.t` for [`RefKind::IndexHead`]).
    CompareAndSetRef(RefCas),
    /// CAS push for one branch's operational status. Mirrors the
    /// [`fluree_db_nameservice::StatusPublisher::push_status_fenced`]
    /// contract: returns [`Response::StatusConflict`] when `expected`
    /// doesn't match the current value, and enforces
    /// `new.v > current.v`. The current value is
    /// [`StoredStatus::initial`] when no record is present for a
    /// registered branch. Values travel in the postcard-safe
    /// [`StoredStatus`] form; proposers convert (see
    /// `RaftNameService::push_status`).
    PushStatus {
        ledger_id: String,
        expected: Option<StoredStatus>,
        new: StoredStatus,
    },
    /// CAS push for one branch's configuration. Mirrors the
    /// [`fluree_db_nameservice::ConfigPublisher::push_config_fenced`]
    /// contract: returns [`Response::ConfigConflict`] when `expected`
    /// doesn't match the current value, and enforces
    /// `new.v > current.v`. The current value is
    /// [`StoredConfig::unborn`] when no record is present for a
    /// registered branch. The args are boxed because the payload
    /// text can dominate the enum's size otherwise.
    PushConfig(Box<ConfigUpdate>),
    /// Upsert a graph source's config-side fields (source type,
    /// config blob, dependencies). On an existing record the index
    /// pointer (`index_id`, `index_t`) and `retracted` flag are
    /// preserved.
    PublishGraphSource {
        name: String,
        branch: String,
        source_type: GraphSourceType,
        config: String,
        dependencies: Vec<String>,
    },
    /// Advance a graph source's index pointer with strict
    /// monotonicity (`new_index_t > existing_index_t`). The state
    /// machine returns [`Response::GraphSourceNotFound`] when no
    /// record exists — config must be published first.
    PublishGraphSourceIndex {
        name: String,
        branch: String,
        index_id: ContentId,
        index_t: i64,
    },
    /// Mark a graph source as retracted. Idempotent — a no-op on a
    /// missing or already-retracted record returns
    /// [`Response::GraphSourceAlreadyRetracted`].
    RetractGraphSource { name: String, branch: String },
    /// Append a transactor request to the per-branch queue. Apply
    /// checks idempotency, the in-flight queue, and the queue
    /// depth caps; on success appends a [`QueueEntry`] and returns
    /// [`Response::Enqueued`]. See `docs/design/raft-command-queue.md`.
    EnqueueCommand(QueueSubmission),
    /// Advance a branch head from a worker-staged commit. Pops the
    /// per-branch queue front (must match `queue_id`), records the
    /// idempotency outcome from the entry, and signals waiters.
    /// Replaces the role of `Command::AdvanceRef` in the queue
    /// migration path.
    ApplyHead(StagedHead),
    /// Worker gave up on a queue entry. Pops the front, records
    /// the failure in the poisoned-idempotency map keyed by the
    /// entry's idempotency key, and signals the waiter with an
    /// abort outcome.
    PoisonQueueEntry(EntryPoisoning),
    /// Periodic leader-proposed eviction of stale idempotency
    /// records. Removes entries whose `recorded_at_millis` is
    /// older than `cutoff_millis`, bounded per apply by an
    /// internal batch size.
    ///
    /// `marker_cutoff_millis` bounds a parallel sweep over
    /// [`NameServiceState::recently_cleared`]: any marker stamped
    /// before this watermark is dropped on the assumption that
    /// every worker propose racing the original admin clear has
    /// already landed or stranded. Held separately from
    /// `cutoff_millis` because markers have a much shorter useful
    /// life than idempotency cache entries.
    EvictIdempotency {
        cutoff_millis: u64,
        marker_cutoff_millis: u64,
    },
    /// Flip a voter's entry in
    /// [`NameServiceState::worker_eligible_voters`]. Proposed by the
    /// current leader's liveness monitor based on observed openraft
    /// replication state: a sustained outage flips the voter to
    /// ineligible (no new worker assignments rendezvous to it);
    /// restored contact flips it back to eligible.
    SetWorkerEligibility(WorkerEligibility),
    /// Compare-and-swap a name binding: see
    /// [`fluree_db_nameservice::LedgerRegistry::cas_binding`].
    CasBinding {
        name: String,
        expected: Option<u64>,
        json: Option<String>,
    },
    /// Compare-and-swap a dropped-ledger registry entry: see
    /// [`fluree_db_nameservice::LedgerRegistry::cas_dropped`].
    CasDropped {
        instance: String,
        expected: Option<u64>,
        json: Option<String>,
    },
    /// Register a branch with its fence, unless the branch exists.
    InsertBranchRecord(FencedBranchRecord),
    /// Freeze a branch if it carries `fence`, draining its queue.
    FreezeBranch {
        key: RefKey,
        fence: u64,
        applied_at_millis: u64,
    },
    /// Remove a branch and everything kept for it if it carries `fence`.
    /// Unlike [`Self::PurgeBranch`], does not refuse a branch with
    /// children: a drop removes every branch of the ledger.
    DeleteBranch {
        key: RefKey,
        fence: u64,
        applied_at_millis: u64,
    },
    /// `command`, a write to one branch, by a writer holding `fence`:
    /// applied only while the branch carries that fence and is not
    /// frozen. The same write unwrapped is an unfenced write, which a
    /// fenced branch refuses. See [`fenced_branch`] for the writes
    /// covered.
    Fenced { fence: u64, command: Box<Command> },
    /// Give a branch registered before fencing its first fence; applied
    /// when it carries none or already carries `fence`.
    AdoptBranch { key: RefKey, fence: u64 },
    /// Clear a retracted graph source's index pointer, so one created
    /// again under its name can publish from `t` 0. A no-op on a live or
    /// missing record.
    ResetGraphSourceIndex { name: String, branch: String },
    /// Clear a branch's frozen mark if it carries `fence`: a drop that froze
    /// it and wrote nothing else is undone. (Appended: variants are
    /// positional in the log.)
    ThawBranch { key: RefKey, fence: u64 },
    /// `command` staged on a view of the listed branches at these erasure
    /// generations: applied only while each branch still holds its
    /// generation. A write to a branch an erasure has reached must be
    /// wrapped; see [`erasure`]. Outermost: it may wrap a
    /// [`Self::Fenced`] write, not the other way round.
    AtGeneration {
        generations: Vec<(RefKey, u64)>,
        command: Box<Command>,
    },
    /// Permanent erasure; see [`ErasureCommand`].
    Erasure(ErasureCommand),
    /// Collection; see [`CollectCommand`].
    Collect(CollectCommand),
    /// `command` from a writer that began having loaded every intent
    /// numbered below `seen`: refused once an intent from `seen` on is
    /// deleting, since the writer may have stored one of its addresses
    /// unchecked. Outermost: it may wrap [`Self::AtGeneration`].
    Seen { seen: u64, command: Box<Command> },
    /// Clear the index head of `key`'s branch if it is frozen: a purge
    /// released its index, and nothing loads a frozen branch.
    ClearFrozenIndex { key: RefKey },
    /// [`Self::PublishGraphSourceIndex`], also replacing a head at the same
    /// `t`: an index rebuilt from the same state, as a purge rebuilds one.
    RewriteGraphSourceIndex {
        name: String,
        branch: String,
        index_id: ContentId,
        index_t: i64,
    },
    /// Compare-and-swap a branch's reasoning-indexes document on its version.
    /// Always wrapped in [`Command::Fenced`]. (Appended: variants are
    /// positional in the log.)
    PushReasoningIndexes {
        ledger_id: String,
        expected_v: i64,
        new: StoredReasoningIndexes,
    },
    /// Complete the queue front of a branch with no head whose entry
    /// changed nothing; see [`NoOpCompletion`]. (Appended: variants are
    /// positional in the log.)
    CompleteNoOp(NoOpCompletion),
    /// Checkpoint restore into a new group; see [`RestoreCommand`].
    /// (Appended: variants are positional in the log.)
    Restore(RestoreCommand),
}

impl Command {
    /// The write a wrapper carries, once the state machine has admitted it.
    pub fn admitted(&self) -> &Command {
        match self {
            Command::Seen { command, .. }
            | Command::AtGeneration { command, .. }
            | Command::Fenced { command, .. } => command.admitted(),
            command => command,
        }
    }
}

/// Postcard-safe JSON value tree with deterministic encoding:
/// objects are `BTreeMap`s, so equal values have equal structure —
/// and equal postcard bytes — at every depth, with no text
/// canonicalization anywhere. Mirrors the JSON data model because
/// `serde_json::Value` itself can't ride the raft log:
/// `Value`'s `Deserialize` requires a self-describing format, which
/// postcard is not.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CanonicalValue {
    Null,
    Bool(bool),
    /// JSON integers keep their `i64`/`u64` split so the full
    /// `u64` range round-trips exactly.
    Int(i64),
    UInt(u64),
    /// Finite by construction: JSON cannot represent NaN or ∞
    /// (`serde_json` maps them to null), so trees built by
    /// [`Self::from_json`] never contain them and structural
    /// equality has no NaN hole.
    Float(f64),
    String(String),
    Array(Vec<CanonicalValue>),
    Object(BTreeMap<String, CanonicalValue>),
}

impl From<&serde_json::Value> for CanonicalValue {
    fn from(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Self::Int(i)
                } else if let Some(u) = n.as_u64() {
                    Self::UInt(u)
                } else {
                    // `as_f64` is Some for every remaining Number.
                    Self::Float(n.as_f64().unwrap_or_default())
                }
            }
            serde_json::Value::String(s) => Self::String(s.clone()),
            serde_json::Value::Array(items) => Self::Array(items.iter().map(Self::from).collect()),
            serde_json::Value::Object(map) => Self::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), Self::from(v)))
                    .collect(),
            ),
        }
    }
}

impl From<&CanonicalValue> for serde_json::Value {
    fn from(value: &CanonicalValue) -> Self {
        match value {
            CanonicalValue::Null => Self::Null,
            CanonicalValue::Bool(b) => Self::Bool(*b),
            CanonicalValue::Int(i) => Self::from(*i),
            CanonicalValue::UInt(u) => Self::from(*u),
            CanonicalValue::Float(f) => Self::from(*f),
            CanonicalValue::String(s) => Self::String(s.clone()),
            CanonicalValue::Array(items) => Self::Array(items.iter().map(Self::from).collect()),
            CanonicalValue::Object(map) => Self::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), Self::from(v)))
                    .collect(),
            ),
        }
    }
}

/// Convert an HTTP-shaped extras map into the stored tree form.
fn extra_from_json(extra: &HashMap<String, serde_json::Value>) -> BTreeMap<String, CanonicalValue> {
    extra
        .iter()
        .map(|(k, v)| (k.clone(), CanonicalValue::from(v)))
        .collect()
}

/// Convert a stored extras tree back to the HTTP-shaped map.
fn extra_to_json(extra: &BTreeMap<String, CanonicalValue>) -> HashMap<String, serde_json::Value> {
    extra
        .iter()
        .map(|(k, v)| (k.clone(), serde_json::Value::from(v)))
        .collect()
}

/// Postcard-safe form of [`StatusValue`] carried in
/// [`Command::PushStatus`] and held in [`NameServiceState::status`].
///
/// `StatusPayload` is HTTP-shaped — `#[serde(flatten)]` over an
/// arbitrary metadata map — which postcard's known-length format
/// cannot encode, so neither the raft log nor state snapshots can
/// carry it directly. The typed fields are mirrored here (the
/// exhaustive destructuring in [`Self::from_value`] turns any
/// HTTP-schema field change into a compile error at the conversion)
/// and the open metadata map becomes a [`CanonicalValue`] tree, so
/// the CAS comparison in `apply_versioned_push` is structural — no
/// serialization in the equality path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredStatus {
    pub v: i64,
    pub state: String,
    pub extra: BTreeMap<String, CanonicalValue>,
}

impl From<&StatusValue> for StoredStatus {
    fn from(value: &StatusValue) -> Self {
        // Exhaustive destructuring: a field added to the HTTP types
        // fails compilation here until it's mapped into the stored
        // form (or explicitly dropped).
        let StatusValue { v, payload } = value;
        let StatusPayload { state, extra } = payload;
        Self {
            v: *v,
            state: state.clone(),
            extra: extra_from_json(extra),
        }
    }
}

impl From<&StoredStatus> for StatusValue {
    fn from(stored: &StoredStatus) -> Self {
        Self::new(
            stored.v,
            StatusPayload {
                state: stored.state.clone(),
                extra: extra_to_json(&stored.extra),
            },
        )
    }
}

impl StoredStatus {
    /// Stored form of [`StatusValue::initial`] — the fallback the
    /// apply path compares an initial CAS push against.
    pub fn initial() -> Self {
        Self::from(&StatusValue::initial())
    }
}

/// Postcard-safe form of [`ConfigValue`] — same rationale and
/// structure as [`StoredStatus`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredConfig {
    pub v: i64,
    pub payload: Option<StoredConfigPayload>,
}

/// Mirror of [`ConfigPayload`]'s typed fields plus the stored form
/// of its open metadata map.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredConfigPayload {
    pub default_context: Option<ContentId>,
    pub config_id: Option<ContentId>,
    pub extra: BTreeMap<String, CanonicalValue>,
}

impl From<&ConfigValue> for StoredConfig {
    fn from(value: &ConfigValue) -> Self {
        // Exhaustive destructuring — see `From<&StatusValue>`.
        let ConfigValue { v, payload } = value;
        Self {
            v: *v,
            payload: payload.as_ref().map(|p| {
                let ConfigPayload {
                    default_context,
                    config_id,
                    extra,
                } = p;
                StoredConfigPayload {
                    default_context: default_context.clone(),
                    config_id: config_id.clone(),
                    extra: extra_from_json(extra),
                }
            }),
        }
    }
}

impl From<&StoredConfig> for ConfigValue {
    fn from(stored: &StoredConfig) -> Self {
        Self::new(
            stored.v,
            stored.payload.as_ref().map(|p| ConfigPayload {
                default_context: p.default_context.clone(),
                config_id: p.config_id.clone(),
                extra: extra_to_json(&p.extra),
            }),
        )
    }
}

impl StoredConfig {
    /// Stored form of [`ConfigValue::unborn`] — the fallback the
    /// apply path compares an initial CAS push against.
    pub fn unborn() -> Self {
        Self {
            v: 0,
            payload: None,
        }
    }
}

/// Payload for [`Command::PushConfig`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigUpdate {
    pub ledger_id: String,
    pub expected: Option<StoredConfig>,
    pub new: StoredConfig,
}

/// Payload for [`Command::EnqueueCommand`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueSubmission {
    pub ledger_id: String,
    pub branch: String,
    pub idempotency: Option<IdempotencyCacheKey>,
    /// CAS identifier of the [`crate::QueuedRequest`] envelope the
    /// leader wrote before proposing. The worker reads it back to
    /// recover the body and per-request context.
    pub request_cid: ContentId,
    /// Hash over the canonical body bytes (see
    /// [`crate::QueuedRequest::canonical_body_bytes`]). The state
    /// machine compares this — not [`Self::request_cid`] — against
    /// the cached or in-flight entry's `body_cid` when checking
    /// idempotency, so per-request transient fields in the envelope
    /// don't trip a false [`Response::BodyHashMismatch`] on retry.
    pub body_cid: ContentId,
    pub body_kind: BodyKind,
    pub applied_at_millis: u64,
}

/// Payload for [`Command::ApplyHead`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedHead {
    pub ledger_id: String,
    pub branch: String,
    /// Queue entry this commit was staged from. Apply rejects
    /// with [`DesyncReason::WrongFront`] if this doesn't match
    /// the per-branch queue's front.
    pub queue_id: u64,
    pub commit_id: ContentId,
    pub commit_t: i64,
    pub applied_at_millis: u64,
    /// Optional tracking tally from the staging run. Only meaningful
    /// for transact submissions and recorded in the idempotency
    /// cache so a later [`IdempotencyHit`] returns the same tally
    /// the original submission produced — without it, retries see
    /// `tally: None` even when the first call observed one.
    #[serde(default)]
    pub tally: Option<RecordedTally>,
    /// Flake count from the staged commit. Recorded in
    /// [`ApplyRecord::flake_count`] so a later [`IdempotencyHit`]
    /// returns the same count the original produced instead of a
    /// degraded zero.
    pub flake_count: u64,
}

/// Payload for [`Command::CompleteNoOp`]: the queue entry a worker staged
/// against a branch with no head, and that changed nothing.
///
/// [`Command::ApplyHead`] completes a no-op on a branch with a head by
/// republishing that head. A branch with none has nothing to republish,
/// and an `ApplyHead` there would create its head. The entry is recorded
/// with [`fluree_db_transact::CommitReceipt::no_op`]'s receipt at `t` 0, the receipt the same
/// transaction gets outside a cluster.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoOpCompletion {
    pub ledger_id: String,
    pub branch: String,
    pub queue_id: u64,
    pub applied_at_millis: u64,
    /// See [`StagedHead::tally`].
    pub tally: Option<RecordedTally>,
}

/// Payload for [`Command::PoisonQueueEntry`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryPoisoning {
    pub ledger_id: String,
    pub branch: String,
    pub queue_id: u64,
    pub reason: PoisonReason,
    pub applied_at_millis: u64,
}

/// Payload for [`Command::SetWorkerEligibility`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerEligibility {
    /// Voter whose entry in
    /// [`NameServiceState::worker_eligible_voters`] is being toggled.
    pub voter: NodeId,
    /// Desired post-apply membership of `voter` in the set:
    /// `true` inserts (idempotent), `false` removes (idempotent).
    pub eligible: bool,
    /// Leader's wall-clock at propose, milliseconds since epoch.
    /// Metadata only — the apply doesn't use it for any ordering or
    /// eviction decision; carried for parity with the other state-
    /// mutating commands and as an audit hook.
    pub applied_at_millis: u64,
}

/// Payload for [`Command::AdvanceIndexHead`].
///
/// Strict monotonic update: the new `t` must be greater than the
/// branch's current `index_t`, and must not exceed the branch's
/// current commit `t` (we never publish an index that claims to
/// cover commits the state machine hasn't applied).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewIndexHead {
    pub ledger_id: String,
    pub branch: String,
    /// Content id of the new index root blob.
    pub new_index_head: ContentId,
    /// Logical time the new index covers up through.
    pub t: i64,
    /// Leader's wall-clock at proposal, milliseconds since epoch.
    pub applied_at_millis: u64,
}

/// Payload for [`Command::CompareAndSetRef`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefCas {
    pub ledger_id: String,
    pub branch: String,
    pub kind: RefKind,
    pub expected: Option<RefValue>,
    pub new: RefValue,
    /// Leader's wall-clock at proposal, milliseconds since epoch.
    pub applied_at_millis: u64,
}

/// Payload for [`Command::CreateLedger`], which registered a branch before
/// name bindings. Nothing proposes it now; it stays so a log written then
/// still replays.
///
/// `ledger_id` is the bare ledger name (no branch suffix); `branch`
/// names the branch to register on that ledger.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewLedger {
    pub ledger_id: String,
    pub branch: String,
    pub created_at_millis: u64,
}

/// Payload for [`Command::CreateBranch`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewBranch {
    pub ledger_id: String,
    /// New branch name to create.
    pub branch: String,
    /// Existing branch this one forks from. Must have a born
    /// [`RefEntry`] or apply returns `SourceBranchNotFound`.
    pub source_branch: String,
    /// Optional starting commit. `None` means "fork from source's
    /// current head"; `Some((id, t))` overrides with a specific
    /// historical commit on the source's chain.
    pub at_commit: Option<(ContentId, i64)>,
    /// Leader's wall-clock at proposal, milliseconds since epoch.
    pub applied_at_millis: u64,
}

/// Payload for [`Command::ResetHead`]. Mirrors
/// [`fluree_db_nameservice::NsRecordSnapshot`] in a postcard-friendly
/// shape so the apply path can reconstruct the desired state without
/// taking a direct dependency on the read-side type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetHeadSnapshot {
    pub commit_head_id: Option<ContentId>,
    pub commit_t: i64,
    pub index_head_id: Option<ContentId>,
    pub index_t: i64,
}

/// State-machine apply outcome. The leader's pipeline builds a typed
/// caller-facing receipt from this plus its pipeline-local context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Response {
    /// [`Command::AdvanceIndexHead`] succeeded. Carries the new
    /// index head + t so the proposing publisher can confirm what
    /// was committed.
    IndexAdvanced { index_t: i64, index_head: ContentId },
    /// [`Command::AdvanceIndexHead`] was no-op'd because the
    /// branch's published index already covers the proposed t (or
    /// further). Not an error — usually means a concurrent indexer
    /// got there first, or the proposer is retrying after partial
    /// success.
    IndexStale {
        /// Current published index t for the branch — strictly
        /// greater than or equal to the proposed t.
        current_t: i64,
    },
    /// [`Command::AdvanceIndexHead`] proposed an `index_t` that
    /// exceeds the branch's current `commit_t`. The proposer is
    /// trying to publish an index over commits the state machine
    /// hasn't applied — usually means the indexer raced ahead of
    /// the leader's apply or applied state from an older snapshot.
    /// The proposer should re-stage from the current commit head.
    IndexAhead {
        /// Branch's current commit t.
        commit_t: i64,
        /// The proposed (rejected) index t.
        proposed_t: i64,
    },
    /// [`Command::CompareAndSetRef`] succeeded — the branch's
    /// commit or index head matches `new`.
    RefCasUpdated,
    /// [`Command::CompareAndSetRef`] refused because `expected` didn't
    /// match the branch's current ref. `actual` carries the
    /// post-mismatch value the caller decides what to do with —
    /// retry, surface the conflict, or diverge.
    RefCasConflict { actual: Option<RefValue> },
    /// [`Command::PushStatus`] succeeded.
    StatusUpdated,
    /// [`Command::PushStatus`] refused — `expected` didn't match or
    /// `new.v` failed the monotonic guard. `actual` carries the
    /// current value when the branch is known; `None` when the
    /// ledger or branch isn't registered.
    StatusConflict { actual: Option<StoredStatus> },
    /// [`Command::PushConfig`] succeeded.
    ConfigUpdated,
    /// [`Command::PushConfig`] refused — see [`Self::StatusConflict`]
    /// for the analogous semantics.
    ConfigConflict { actual: Option<StoredConfig> },
    /// [`Command::PublishGraphSource`] upserted the record.
    GraphSourcePublished,
    /// [`Command::PublishGraphSourceIndex`] advanced the index
    /// pointer on the named record.
    GraphSourceIndexAdvanced { index_t: i64 },
    /// [`Command::PublishGraphSourceIndex`] was rejected because the
    /// proposed `index_t` is at or below the record's current value.
    GraphSourceIndexStale { current_t: i64 },
    /// [`Command::PublishGraphSourceIndex`] was rejected because no
    /// graph source record exists at the named id.
    GraphSourceNotFound { graph_source_id: String },
    /// [`Command::RetractGraphSource`] flipped a record from active
    /// to retracted.
    GraphSourceRetracted { graph_source_id: String },
    /// [`Command::RetractGraphSource`] was a no-op — the record was
    /// already retracted or didn't exist. Idempotent.
    GraphSourceAlreadyRetracted { graph_source_id: String },
    /// [`Command::CreateLedger`] succeeded. `ledger_id` is the full
    /// `name:branch` form.
    Created { ledger_id: String },
    /// [`Command::CreateLedger`] or [`Command::CreateBranch`] failed
    /// because the branch is already registered (whether retracted
    /// or not).
    AlreadyExists { ledger_id: String },
    /// [`Command::CreateBranch`] succeeded.
    BranchCreated {
        ledger_id: String,
        head: ContentId,
        t: i64,
    },
    /// [`Command::CreateBranch`] couldn't find a born source branch
    /// to fork from.
    SourceBranchNotFound { ledger_id: String },
    /// [`Command::DropBranch`] succeeded. `parent_branches` is the
    /// updated child count of the dropped branch's source (or `None`
    /// if the dropped branch had no recorded parent — root or
    /// self-healed). `released_envelopes` carries
    /// `(ledger_id, request_cid)` pairs from queue entries cleared
    /// by the admin action; the wrapper releases them on every node.
    BranchDropped {
        ledger_id: String,
        parent_branches: Option<u32>,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::DropBranch`] refused because the branch still has
    /// children forked from it. Caller must drop the children first.
    BranchHasChildren { ledger_id: String, children: u32 },
    /// [`Command::ResetHead`] succeeded — the branch's head, t, and
    /// index were rewritten from the supplied snapshot. See
    /// [`Self::BranchDropped`] for `released_envelopes` semantics.
    HeadReset {
        ledger_id: String,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::RetractLedger`] flipped a branch from active to
    /// retracted. Carries `released_envelopes` from the queue clear
    /// that runs alongside the flag flip — same shape as the other
    /// head-mutating admin commands.
    Retracted {
        ledger_id: String,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::RetractLedger`] was a no-op — the branch was
    /// already retracted, or didn't exist. Idempotent.
    AlreadyRetracted { ledger_id: String },
    /// A write command (`EnqueueCommand` / `ApplyHead` / `ResetHead`)
    /// targeted a branch flagged retracted by `RetractLedger`. Writes
    /// are rejected so the visible `retracted: true` status on
    /// `lookup` can't be silently undone — a branch only becomes
    /// writable again via `PurgeBranch` + a fresh `CreateLedger` /
    /// `CreateBranch`.
    LedgerRetracted { ledger_id: String },
    /// [`Command::PurgeBranch`] removed a registered branch (any
    /// retraction state). See [`Self::BranchDropped`] for
    /// `released_envelopes` semantics.
    Purged {
        ledger_id: String,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::PurgeBranch`] was a no-op — the branch wasn't
    /// registered. Idempotent at the trait layer; carried as a
    /// distinct variant so event emission can skip it.
    AlreadyPurged { ledger_id: String },
    /// Command referenced a ledger that doesn't exist in the state
    /// machine.
    LedgerNotFound { ledger_id: String },
    /// [`Command::EnqueueCommand`] carried an idempotency key already
    /// recorded for a different envelope CID. A client bug; surfaces
    /// rather than silently dedup.
    BodyHashMismatch,
    /// [`Command::EnqueueCommand`] appended a fresh entry to the
    /// per-branch queue. Worker will pick it up.
    Enqueued { ledger_id: String, queue_id: u64 },
    /// [`Command::EnqueueCommand`] short-circuited on a cached
    /// outcome from a previous successful apply. The caller's
    /// idempotency key matched and the body CID matched.
    IdempotencyHit { record: ApplyRecord },
    /// [`Command::EnqueueCommand`] short-circuited on a cached
    /// failure outcome. Same matching rules as
    /// [`Self::IdempotencyHit`].
    IdempotencyFailed { record: PoisonRecord },
    /// [`Command::EnqueueCommand`] found the same idempotency key
    /// (and matching body CID) already in flight in the queue.
    /// Caller waits on the existing `queue_id`.
    InFlight { ledger_id: String, queue_id: u64 },
    /// [`Command::EnqueueCommand`] was rejected because the queue
    /// depth cap is reached. Caller backs off and retries.
    QueueFull {
        ledger_id: String,
        depth: usize,
        cap: usize,
        scope: QueueFullScope,
    },
    /// [`Command::ApplyHead`] popped the queue front and advanced
    /// the branch head.
    ///
    /// `released_envelope` carries the popped entry's `request_cid`
    /// when the entry had no idempotency key — nothing else records
    /// it, so the wrapper releases the envelope blob now. A keyed
    /// entry's envelope is instead held by its idempotency
    /// [`ApplyRecord`] and released at eviction, so this is `None`.
    HeadApplied {
        ledger_id: String,
        commit_id: ContentId,
        commit_t: i64,
        released_envelope: Option<ContentId>,
    },
    /// [`Command::ApplyHead`] or [`Command::PoisonQueueEntry`]
    /// found the queue front didn't match `queue_id`. State
    /// unchanged; worker recovers per `reason`.
    QueueDesync {
        ledger_id: String,
        requested_queue_id: u64,
        reason: DesyncReason,
    },
    /// [`Command::PoisonQueueEntry`] popped the front and
    /// recorded the failure.
    ///
    /// `released_envelope` follows the same rule as
    /// [`Self::HeadApplied`]: `Some(request_cid)` for a keyless
    /// entry (released now), `None` for a keyed entry (held by its
    /// [`PoisonRecord`] until eviction).
    Poisoned {
        ledger_id: String,
        queue_id: u64,
        reason: PoisonReason,
        released_envelope: Option<ContentId>,
    },
    /// [`Command::EvictIdempotency`] removed `removed` entries.
    /// `released_envelopes` carries `(ledger_id, request_cid)` pairs
    /// the wrapper releases from the per-ledger content store.
    EvictionApplied {
        removed: usize,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::SetWorkerEligibility`] applied. `changed` is
    /// `true` when the apply actually mutated
    /// [`NameServiceState::worker_eligible_voters`], `false` when
    /// the voter's membership in the set already matched the
    /// requested `eligible` flag — distinguishing the two lets the
    /// leader's monitor log a state flip without confusing it with
    /// an idempotent re-propose.
    WorkerEligibilitySet {
        voter: NodeId,
        eligible: bool,
        changed: bool,
    },
    /// [`Command::SetWorkerEligibility`] was rejected without
    /// mutating state. `reason` carries the specific failure mode
    /// so the leader's monitor can react (back off, re-evaluate
    /// targets, etc.) instead of treating every refusal the same.
    WorkerEligibilityRefused {
        voter: NodeId,
        eligible: bool,
        reason: EligibilityRefusal,
    },
    /// Command was understood but no state change resulted (e.g.,
    /// [`Command::ReleaseContent`]).
    NoOp,
    /// A registry compare-and-swap wrote; `version` is `None` after a
    /// delete.
    RegistryCasUpdated { version: Option<u64> },
    /// A registry compare-and-swap found another version.
    RegistryCasConflict { actual: Option<VersionedJson> },
    /// [`Command::InsertBranchRecord`] registered the branch.
    BranchRecordInserted,
    /// [`Command::InsertBranchRecord`] found the branch already there.
    BranchRecordExists,
    /// A fenced branch command found no such branch.
    FenceMissing,
    /// A fenced branch command found another fence, or none.
    FenceMismatch,
    /// A fenced branch command applied.
    FenceApplied,
    /// A [`Command::Fenced`] write found its branch frozen.
    FenceFrozen,
    /// [`Command::FreezeBranch`] froze the branch.
    BranchFrozen {
        ledger_id: String,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::DeleteBranch`] removed the branch.
    BranchDeleted {
        ledger_id: String,
        released_envelopes: Vec<(String, ContentId)>,
    },
    /// [`Command::ResetGraphSourceIndex`] cleared the index pointer.
    GraphSourceIndexReset,
    /// A write staged on a view of erasure generation `presented` (`None`:
    /// presented none) of a branch now at `current`. Nothing applied; the
    /// writer stages again on a current view.
    ErasureGenerationMoved {
        ledger_id: String,
        current: u64,
        presented: Option<u64>,
    },
    /// A head advance on a branch held while an erasure activation is
    /// prepared. The queue entry stays at the front.
    ErasureHeld {
        ledger_id: String,
        until_millis: u64,
    },
    /// [`ErasureCommand::Hold`] or [`ErasureCommand::Release`] applied.
    ErasureHoldApplied,
    /// [`ErasureCommand::Activate`] applied as activation `activation`.
    ErasureActivated { activation: u64 },
    /// [`ErasureCommand::Activate`] refused; nothing changed.
    ErasureActivationRefused { refusal: ActivationRefusal },
    /// [`ErasureCommand::Ready`] recorded.
    ErasureReadyRecorded,
    /// [`ErasureCommand::Ready`] claimed an activation not applied yet.
    ErasureActivationUnknown { activation: u64 },
    /// [`ErasureCommand::Track`] applied.
    ErasureTracking,
    /// [`CollectCommand::Condemn`] applied, or found the intent open, as
    /// intent `number`.
    Condemned { number: u64 },
    /// [`CollectCommand::Spare`]: the address stays.
    Spared,
    /// [`CollectCommand::Spare`] after deletion began; the writer waits for
    /// the intent to close.
    SpareRefused { number: u64 },
    /// Intent `number` is not open: completed, so nothing of it remains to
    /// be deleted.
    IntentClosed { number: u64 },
    /// [`CollectCommand::Delete`] began deletion; `spared` stays.
    Deleting { spared: Vec<String> },
    /// A [`Command::Seen`] write began before loading intent `deleting`,
    /// whose deletion has begun; or, with `None`, a write carried no `Seen`
    /// once the cluster collects. Nothing applied; the writer stages again.
    CollectionMoved { deleting: Option<u64> },
    /// [`CollectCommand::Enable`] applied.
    CollectionEnabled,
    /// [`Command::ClearFrozenIndex`]: whether the branch was frozen, and
    /// its index head cleared.
    FrozenIndexCleared { cleared: bool },
    /// [`ErasureCommand::Purged`] recorded, at log index `index` (the first
    /// such record, for one proposed again).
    ErasurePurgeRecorded { index: u64 },
    /// [`ErasureCommand::Cleaned`] recorded.
    ErasureCleanedRecorded,
    /// [`CollectCommand::Enable`] checked the members of a membership since
    /// replaced (`current` is its log index); nothing changed.
    MembershipMoved { current: u64 },
    /// [`Command::PushReasoningIndexes`] wrote the document.
    ReasoningIndexesUpdated,
    /// [`Command::PushReasoningIndexes`] found another version; `actual` is
    /// `None` when the branch is not registered.
    ReasoningIndexesConflict {
        actual: Option<StoredReasoningIndexes>,
    },
    /// [`RestoreCommand::Begin`] staged the restore, or found it staged
    /// holding the parts listed.
    RestoreStaging { received: Vec<u32> },
    /// [`RestoreCommand::Part`] staged the part, or found it staged.
    RestorePartStaged { number: u32 },
    /// The restore committed at `log_index`, now or before.
    Restored { log_index: u64 },
    /// A [`RestoreCommand`] was refused.
    RestoreRefused { reason: RestoreRefusal },
    /// [`RestoreCommand::Abort`] left nothing staged.
    RestoreAborted,
}

/// Which cap [`Response::QueueFull`] tripped — useful so clients
/// can distinguish "this branch is hot" from "the cluster is
/// saturated."
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueFullScope {
    PerBranch,
    Global,
}

/// Why [`Response::WorkerEligibilityRefused`] fired.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EligibilityRefusal {
    /// `voter` isn't in [`NameServiceState::configured_voters`].
    /// Either the command was proposed against a stale view of
    /// membership, or the proposer is targeting a learner — either
    /// way the apply refuses to mutate worker eligibility for a
    /// non-voter.
    VoterNotConfigured,
}

/// Why [`Response::QueueDesync`] fired. See the design doc.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DesyncReason {
    /// Some other proposal popped the entry the worker was
    /// trying to apply. `actual_queue_id` is the entry now at the
    /// front — always a real queued id, since an empty queue
    /// surfaces as [`Self::InvariantViolated`], not this variant.
    WrongFront { actual_queue_id: u64 },
    /// Per-branch queue was drained by a head-mutating admin
    /// command between the worker's stage and apply.
    QueueCleared { reason: ClearReason },
    /// Proposed `commit_t` doesn't strictly advance the branch's
    /// current head. Fires when a worker stages on a stale local
    /// view (a Fluree handle that lags the replicated `state.refs`
    /// — post-leader-flip cold replica, backed-up event listener),
    /// so the staged commit's `t` lands at or below the head the
    /// state machine already published. The queue entry is left at
    /// the front so the worker can retry once its local view
    /// catches up.
    HeadNotMonotonic { current_t: i64, proposed_t: i64 },
    /// State-machine invariant violation — apply was reached
    /// without a matching admin clear marker, but the queue is
    /// missing or empty. Surfaces as an error for investigation
    /// rather than silent recovery.
    InvariantViolated { description: String },
}

/// Errors raised during snapshot serialization or restore.
#[derive(Debug, Error)]
pub enum SnapshotError {
    #[error("snapshot postcard error: {0}")]
    Postcard(#[from] postcard::Error),
}

impl NameServiceState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Serialize the full state machine state for use as a Raft
    /// snapshot.
    pub fn to_snapshot(&self) -> Result<Vec<u8>, SnapshotError> {
        Ok(postcard::to_allocvec(self)?)
    }

    /// This state as a 4.x release snapshots it ([`NameServiceStateV1`]),
    /// without anything appended since.
    #[cfg(test)]
    pub(crate) fn to_v1_snapshot(&self) -> Vec<u8> {
        postcard::to_allocvec(&NameServiceStateV1 {
            refs: self.refs.clone(),
            ledgers: self.ledgers.clone(),
            retracted: self.retracted.clone(),
            idempotency: self.idempotency.clone(),
            queues: self.queues.clone(),
            next_queue_id: self.next_queue_id,
            recently_cleared: self.recently_cleared.clone(),
            evicted_idempotency_count: self.evicted_idempotency_count,
            queue_config: self.queue_config,
            status: self.status.clone(),
            config: self.config.clone(),
            graph_sources: self.graph_sources.clone(),
            worker_eligible_voters: self.worker_eligible_voters.clone(),
            configured_voters: self.configured_voters.clone(),
        })
        .expect("a state encodes")
    }

    /// `snapshot`, of a state with no reasoning indexes, index counts or
    /// restore, cut short within its erasure state: without the empty
    /// reasoning-indexes and index-count maps appended after it (one byte
    /// each), the empty restore state (two), and one byte more.
    #[cfg(test)]
    pub(crate) fn cut_within_erasure_state(snapshot: &[u8]) -> &[u8] {
        &snapshot[..snapshot.len() - 5]
    }

    /// This state as a release before restores snapshots it
    /// ([`NameServiceStateV2`]), without the restore state.
    #[cfg(test)]
    pub(crate) fn to_v2_snapshot(&self) -> Vec<u8> {
        postcard::to_allocvec(&NameServiceStateV2 {
            refs: self.refs.clone(),
            ledgers: self.ledgers.clone(),
            retracted: self.retracted.clone(),
            idempotency: self.idempotency.clone(),
            queues: self.queues.clone(),
            next_queue_id: self.next_queue_id,
            recently_cleared: self.recently_cleared.clone(),
            evicted_idempotency_count: self.evicted_idempotency_count,
            queue_config: self.queue_config,
            status: self.status.clone(),
            config: self.config.clone(),
            graph_sources: self.graph_sources.clone(),
            worker_eligible_voters: self.worker_eligible_voters.clone(),
            configured_voters: self.configured_voters.clone(),
            bindings: self.bindings.clone(),
            dropped: self.dropped.clone(),
            fences: self.fences.clone(),
            erasure: self.erasure.clone(),
            collect: self.collect.clone(),
            erasure_cleanup: self.erasure_cleanup.clone(),
            membership_index: self.membership_index,
            reasoning_indexes: self.reasoning_indexes.clone(),
            index_seqs: self.index_seqs.clone(),
        })
        .expect("a state encodes")
    }

    /// Restore state machine state from snapshot bytes produced by
    /// [`Self::to_snapshot`].
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self, SnapshotError> {
        // Newest layout first: postcard ignores trailing bytes, so an
        // older layout would decode a newer snapshot and drop its tail.
        // For the same reason an older layout is taken only when it is the
        // whole snapshot: a damaged newer one must not restore without
        // its tail.
        fn whole<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Option<T> {
            match postcard::take_from_bytes(bytes) {
                Ok((value, [])) => Some(value),
                _ => None,
            }
        }
        match postcard::from_bytes(bytes) {
            Ok(state) => Ok(state),
            Err(e) => whole::<NameServiceStateV2>(bytes)
                .map(Self::from)
                .or_else(|| whole::<NameServiceStateV1>(bytes).map(Self::from))
                .ok_or(e.into()),
        }
    }
}

/// Apply a replicated command to the state machine. Pure logic — no
/// I/O. `log_index` is the index of the Raft log entry that carried
/// this command, used as a deterministic alternative to wall-clock
/// time for any state-machine bookkeeping that needs it.
pub fn apply(state: &mut NameServiceState, command: Command, log_index: u64) -> Response {
    let command = match command {
        Command::Seen { seen, command } => match collect::refused_by(state, seen) {
            Some(deleting) => {
                return Response::CollectionMoved {
                    deleting: Some(deleting),
                }
            }
            None => *command,
        },
        command if collect::unfenced(state, &command) => {
            return Response::CollectionMoved { deleting: None }
        }
        command => command,
    };
    let (command, generations) = match command {
        Command::AtGeneration {
            generations,
            command,
        } => (*command, Some(generations)),
        command => (command, None),
    };
    if let Some(refused) = erasure::admit(state, &command, generations.as_deref()) {
        return refused;
    }
    let adds_holders = erasure::adds_holders(&command);
    let importing = erasure::importing(state, &command);
    let refs = state.refs.len();
    let index_key = index_branch(&command);
    let index_before = index_key
        .as_ref()
        .map(|(key, _)| state.refs.get(key).and_then(|r| r.index.clone()));
    let response = apply_fenced(state, command, log_index);
    if let (Some((key, ends)), Some(before)) = (index_key, index_before) {
        note_index_change(state, key, ends, before, log_index);
    }
    let imported = importing
        .is_some_and(|(key, before)| state.refs.get(&key).map(|r| &r.head) != before.as_ref());
    if state.erasure.tracking && (adds_holders || imported || state.refs.len() > refs) {
        state.erasure.holder_set += 1;
    }
    response
}

fn apply_fenced(state: &mut NameServiceState, command: Command, log_index: u64) -> Response {
    let (command, presented) = match command {
        Command::Fenced { fence, command } => (*command, Some(fence)),
        command => (command, None),
    };
    match fenced_branch(&command) {
        Some(key) => {
            if let Some(refused) = check_presented_fence(state, &key, presented) {
                return refused;
            }
        }
        None if presented.is_some() => return Response::FenceMismatch,
        None => {}
    }
    apply_admitted(state, command, log_index)
}

/// The branch whose index head `command` may change, and whether the
/// command ends the branch (a drop or a purge). A branch deleted outright
/// forgets its revision in `delete_branch`.
fn index_branch(command: &Command) -> Option<(RefKey, bool)> {
    match command {
        Command::Fenced { command, .. } => index_branch(command),
        Command::AdvanceIndexHead(args) | Command::RewriteIndexHead(args) => {
            Some((RefKey::new(&args.ledger_id, &args.branch), false))
        }
        Command::ResetHead {
            ledger_id, branch, ..
        } => Some((RefKey::new(ledger_id, branch), false)),
        Command::DropBranch {
            ledger_id, branch, ..
        }
        | Command::PurgeBranch {
            ledger_id, branch, ..
        } => Some((RefKey::new(ledger_id, branch), true)),
        Command::CompareAndSetRef(args) => {
            Some((RefKey::new(&args.ledger_id, &args.branch), false))
        }
        Command::ClearFrozenIndex { key } => Some((key.clone(), false)),
        Command::InsertBranchRecord(record) => Some((record.key.clone(), false)),
        _ => None,
    }
}

/// Record that `key`'s index head changed from `before` at `log_index` in
/// [`NameServiceState::index_seqs`]. A reset to an unborn branch, which
/// removes its ref, is a change like any other; a drop or purge that
/// removes the branch's ref forgets its revision, which a branch created
/// again under the name does not need: its revisions are later log indexes.
fn note_index_change(
    state: &mut NameServiceState,
    key: RefKey,
    ends: bool,
    before: Option<IndexState>,
    log_index: u64,
) {
    let after = state.refs.get(&key).and_then(|r| r.index.clone());
    if ends && !state.refs.contains_key(&key) {
        state.index_seqs.remove(&key);
    } else if after != before {
        state.index_seqs.insert(key, log_index);
    }
}

/// The branch a write covered by the fence changes. The commit worker's
/// [`Command::ApplyHead`] is not covered: it names the queue entry it
/// applies, and a drop clears the branch's queue, so an entry staged
/// before a drop can never apply after it.
fn fenced_branch(command: &Command) -> Option<RefKey> {
    let of_id = |ledger_id: &str| {
        split_ledger_id(ledger_id)
            .ok()
            .map(|(name, branch)| RefKey::new(name, branch))
    };
    match command {
        Command::AdvanceIndexHead(args) | Command::RewriteIndexHead(args) => {
            Some(RefKey::new(&args.ledger_id, &args.branch))
        }
        Command::ResetHead {
            ledger_id, branch, ..
        } => Some(RefKey::new(ledger_id, branch)),
        Command::CompareAndSetRef(args) => Some(RefKey::new(&args.ledger_id, &args.branch)),
        Command::PushStatus { ledger_id, .. } => of_id(ledger_id),
        Command::PushConfig(args) => of_id(&args.ledger_id),
        Command::PushReasoningIndexes { ledger_id, .. } => of_id(ledger_id),
        _ => None,
    }
}

/// Refuse a write presenting `presented` unless `key`'s branch admits it:
/// a fenced branch takes only its own fence and nothing once frozen, and
/// an unfenced one takes only unfenced writes.
fn check_presented_fence(
    state: &NameServiceState,
    key: &RefKey,
    presented: Option<u64>,
) -> Option<Response> {
    match (state.fences.get(key), presented) {
        (Some(f), Some(p)) if f.fence == p && f.frozen => Some(Response::FenceFrozen),
        (Some(f), Some(p)) if f.fence == p => None,
        (Some(_), _) => Some(Response::FenceMismatch),
        (None, Some(_)) => Some(Response::FenceMissing),
        (None, None) => None,
    }
}

fn apply_admitted(state: &mut NameServiceState, command: Command, log_index: u64) -> Response {
    match command {
        Command::AdvanceIndexHead(args) => advance_index_head(state, args),
        Command::RewriteIndexHead(args) => rewrite_index_head(state, args),
        Command::CreateLedger(args) => create_ledger(state, log_index, args),
        Command::CreateBranch(args) => create_branch(state, log_index, args),
        Command::DropBranch {
            ledger_id,
            branch,
            applied_at_millis,
        } => drop_branch(state, ledger_id, branch, applied_at_millis),
        Command::ResetHead {
            ledger_id,
            branch,
            snapshot,
            applied_at_millis,
        } => reset_head(state, ledger_id, branch, snapshot, applied_at_millis),
        Command::RetractLedger {
            ledger_id,
            branch,
            applied_at_millis,
        } => retract_ledger(state, ledger_id, branch, applied_at_millis),
        Command::PurgeBranch {
            ledger_id,
            branch,
            applied_at_millis,
        } => purge_branch(state, ledger_id, branch, applied_at_millis),
        Command::ReleaseContent { id: _ } => Response::NoOp,
        Command::CompareAndSetRef(args) => apply_compare_and_set_ref(state, log_index, args),
        Command::PushStatus {
            ledger_id,
            expected,
            new,
        } => apply_versioned_push(&state.ledgers, &mut state.status, ledger_id, expected, new),
        Command::PushConfig(args) => {
            let ConfigUpdate {
                ledger_id,
                expected,
                new,
            } = *args;
            apply_versioned_push(&state.ledgers, &mut state.config, ledger_id, expected, new)
        }
        Command::PushReasoningIndexes {
            ledger_id,
            expected_v,
            new,
        } => apply_push_reasoning_indexes(state, ledger_id, expected_v, new),
        Command::PublishGraphSource {
            name,
            branch,
            source_type,
            config,
            dependencies,
        } => apply_publish_graph_source(state, name, branch, source_type, config, dependencies),
        Command::PublishGraphSourceIndex {
            name,
            branch,
            index_id,
            index_t,
        } => apply_publish_graph_source_index(state, name, branch, index_id, index_t, false),
        Command::RewriteGraphSourceIndex {
            name,
            branch,
            index_id,
            index_t,
        } => apply_publish_graph_source_index(state, name, branch, index_id, index_t, true),
        Command::ClearFrozenIndex { key } => {
            let frozen = state.fences.get(&key).is_some_and(|f| f.frozen);
            if frozen {
                if let Some(entry) = state.refs.get_mut(&key) {
                    entry.index = None;
                }
            }
            Response::FrozenIndexCleared { cleared: frozen }
        }
        Command::RetractGraphSource { name, branch } => {
            apply_retract_graph_source(state, name, branch)
        }
        // Queue-related commands. Apply paths land in subsequent
        // commits; see docs/design/raft-command-queue.md.
        Command::EnqueueCommand(args) => apply_enqueue_command(state, log_index, args),
        Command::ApplyHead(args) => apply_head(state, log_index, args),
        Command::CompleteNoOp(args) => apply_complete_no_op(state, log_index, args),
        Command::PoisonQueueEntry(args) => apply_poison_queue_entry(state, log_index, args),
        Command::EvictIdempotency {
            cutoff_millis,
            marker_cutoff_millis,
        } => apply_evict_idempotency(state, cutoff_millis, marker_cutoff_millis),
        Command::SetWorkerEligibility(args) => apply_set_worker_eligibility(state, args),
        Command::CasBinding {
            name,
            expected,
            json,
        } => cas_versioned_json(&mut state.bindings, name, expected, json),
        Command::CasDropped {
            instance,
            expected,
            json,
        } => cas_versioned_json(&mut state.dropped, instance, expected, json),
        Command::InsertBranchRecord(record) => insert_branch_record(state, log_index, record),
        Command::FreezeBranch {
            key,
            fence,
            applied_at_millis,
        } => freeze_branch(state, key, fence, applied_at_millis),
        Command::DeleteBranch {
            key,
            fence,
            applied_at_millis,
        } => delete_branch(state, key, fence, applied_at_millis),
        Command::AdoptBranch { key, fence } => adopt_branch(state, key, fence),
        Command::ThawBranch { key, fence } => {
            if let Some(refused) = check_fence(state, &key, fence) {
                return refused;
            }
            if let Some(f) = state.fences.get_mut(&key) {
                f.frozen = false;
            }
            Response::FenceApplied
        }
        Command::ResetGraphSourceIndex { name, branch } => {
            match state
                .graph_sources
                .get_mut(&format_ledger_id(&name, &branch))
            {
                Some(record) if record.retracted => {
                    record.index_id = None;
                    record.index_t = 0;
                    Response::GraphSourceIndexReset
                }
                _ => Response::NoOp,
            }
        }
        Command::Erasure(command) => erasure::apply(state, command, log_index),
        Command::Collect(command) => collect::apply(state, command, log_index),
        Command::Restore(command) => restore::apply(state, command, log_index),
        // A wrapper nested in a wrapper covers no single branch write.
        Command::Fenced { .. } | Command::AtGeneration { .. } | Command::Seen { .. } => {
            Response::FenceMismatch
        }
    }
}

/// Compare-and-swap one versioned item; see
/// [`fluree_db_nameservice::LedgerRegistry`] for the arguments.
fn cas_versioned_json(
    map: &mut HashMap<String, VersionedJson>,
    key: String,
    expected: Option<u64>,
    json: Option<String>,
) -> Response {
    let current = map.get(&key);
    let actual = current.filter(|v| v.json.is_some()).cloned();
    if actual.as_ref().map(|v| v.version) != expected {
        return Response::RegistryCasConflict { actual };
    }
    let version = current.map_or(1, |v| v.version + 1);
    let deleted = json.is_none();
    map.insert(key, VersionedJson { version, json });
    Response::RegistryCasUpdated {
        version: (!deleted).then_some(version),
    }
}

/// Whether `key` is a registered branch.
fn is_registered(state: &NameServiceState, key: &RefKey) -> bool {
    state
        .ledgers
        .get(&key.ledger_name)
        .is_some_and(|l| l.branches.iter().any(|b| b == &key.branch))
}

/// The outcome of checking `key`'s fence: `None` to proceed.
fn check_fence(state: &NameServiceState, key: &RefKey, fence: u64) -> Option<Response> {
    if !is_registered(state, key) {
        return Some(Response::FenceMissing);
    }
    match state.fences.get(key) {
        Some(f) if f.fence == fence => None,
        _ => Some(Response::FenceMismatch),
    }
}

fn insert_branch_record(
    state: &mut NameServiceState,
    log_index: u64,
    record: FencedBranchRecord,
) -> Response {
    let key = record.key;
    if is_registered(state, &key) {
        return Response::BranchRecordExists;
    }
    if !restoring(state, &key.ledger_name) {
        // A ledger new to the key: a retry it receives must not be
        // answered with an earlier ledger's receipt under the name.
        let ledger_id = key.ledger_id();
        state
            .idempotency
            .retain(|cached, _| cached.ledger_id != ledger_id);
    }
    state
        .ledgers
        .entry(key.ledger_name.clone())
        .or_insert_with(|| LedgerRecord {
            created_at_millis: record.applied_at_millis,
            created_index: log_index,
            branches: Vec::new(),
        })
        .branches
        .push(key.branch.clone());
    if let Some(source) = &record.source_branch {
        erasure::inherit(state, &key, &RefKey::new(&key.ledger_name, source));
    }
    let born = record.head.is_some();
    match record.head {
        Some((head, t)) => {
            state.refs.insert(
                key.clone(),
                RefEntry {
                    head,
                    t,
                    last_advanced_at_millis: record.applied_at_millis,
                    last_advanced_index: log_index,
                    index: record.index,
                    source_branch: record.source_branch.clone(),
                    branches: record.branches,
                },
            );
        }
        None => {
            state.refs.remove(&key);
        }
    }
    if record.retracted {
        state.retracted.insert(key.clone());
    } else {
        state.retracted.remove(&key);
    }
    match record.fence {
        Some(fence) => {
            state.fences.insert(
                key,
                FenceState {
                    fence,
                    frozen: record.frozen,
                    source_branch: if born { None } else { record.source_branch },
                    children: if born { 0 } else { record.branches },
                },
            );
        }
        None => {
            state.fences.remove(&key);
        }
    }
    Response::BranchRecordInserted
}

/// Whether `name`'s binding is a restore of a dropped ledger: the ledger
/// its idempotency answers were recorded for, which keeps them.
fn restoring(state: &NameServiceState, name: &str) -> bool {
    let instance = state
        .bindings
        .get(name)
        .and_then(|b| b.json.as_deref())
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|binding| binding.get("instance")?.as_str().map(str::to_string));
    instance.is_some_and(|instance| {
        state
            .dropped
            .get(&instance)
            .is_some_and(|entry| entry.json.is_some())
    })
}

fn freeze_branch(
    state: &mut NameServiceState,
    key: RefKey,
    fence: u64,
    applied_at_millis: u64,
) -> Response {
    if let Some(refused) = check_fence(state, &key, fence) {
        return refused;
    }
    if let Some(f) = state.fences.get_mut(&key) {
        f.frozen = true;
    }
    let released_envelopes =
        clear_queue_for_admin(state, &key, ClearReason::BranchRetracted, applied_at_millis);
    Response::BranchFrozen {
        ledger_id: key.ledger_id(),
        released_envelopes,
    }
}

fn delete_branch(
    state: &mut NameServiceState,
    key: RefKey,
    fence: u64,
    applied_at_millis: u64,
) -> Response {
    if let Some(refused) = check_fence(state, &key, fence) {
        return refused;
    }
    let full = key.ledger_id();
    state.refs.remove(&key);
    state.retracted.remove(&key);
    state.fences.remove(&key);
    state.status.remove(&full);
    state.config.remove(&full);
    state.reasoning_indexes.remove(&full);
    state.index_seqs.remove(&key);
    if let Some(ledger) = state.ledgers.get_mut(&key.ledger_name) {
        ledger.branches.retain(|b| b != &key.branch);
        if ledger.branches.is_empty() {
            state.ledgers.remove(&key.ledger_name);
        }
    }
    let released_envelopes =
        clear_queue_for_admin(state, &key, ClearReason::BranchPurged, applied_at_millis);
    Response::BranchDeleted {
        ledger_id: full,
        released_envelopes,
    }
}

/// The child count lives on the branch's [`RefEntry`], or on its
/// [`FenceState`] while it is unborn.
fn adopt_branch(state: &mut NameServiceState, key: RefKey, fence: u64) -> Response {
    if !is_registered(state, &key) {
        return Response::FenceMissing;
    }
    match state.fences.get(&key) {
        Some(f) if f.fence == fence => Response::FenceApplied,
        Some(_) => Response::FenceMismatch,
        None => {
            state.fences.insert(
                key,
                FenceState {
                    fence,
                    frozen: false,
                    source_branch: None,
                    children: 0,
                },
            );
            Response::FenceApplied
        }
    }
}

/// Apply [`Command::SetWorkerEligibility`]. Validate the voter is
/// configured, then insert or remove `voter` from
/// [`NameServiceState::worker_eligible_voters`] per the `eligible`
/// flag. Idempotent: a no-op apply returns `changed: false`.
///
/// Worker eligibility and raft voting quorum are independent
/// concerns — a peer can stop hosting workers without affecting
/// its raft vote. The apply path doesn't impose a "minimum
/// eligible count" floor; an operator or the liveness monitor can
/// drive eligibility to zero. Routing degrades gracefully (queues
/// stall until eligibility is restored) rather than refusing to
/// record the operator's intent.
fn apply_set_worker_eligibility(state: &mut NameServiceState, args: WorkerEligibility) -> Response {
    let WorkerEligibility {
        voter,
        eligible,
        applied_at_millis: _,
    } = args;

    if !state.configured_voters.contains(&voter) {
        return Response::WorkerEligibilityRefused {
            voter,
            eligible,
            reason: EligibilityRefusal::VoterNotConfigured,
        };
    }

    let changed = if eligible {
        state.worker_eligible_voters.insert(voter)
    } else {
        state.worker_eligible_voters.remove(&voter)
    };
    Response::WorkerEligibilitySet {
        voter,
        eligible,
        changed,
    }
}

fn create_ledger(state: &mut NameServiceState, log_index: u64, args: NewLedger) -> Response {
    let NewLedger {
        ledger_id,
        branch,
        created_at_millis,
    } = args;

    let ledger = state
        .ledgers
        .entry(ledger_id.clone())
        .or_insert_with(|| LedgerRecord {
            created_at_millis,
            created_index: log_index,
            branches: Vec::new(),
        });
    if ledger.branches.contains(&branch) {
        return Response::AlreadyExists {
            ledger_id: format_ledger_id(&ledger_id, &branch),
        };
    }
    ledger.branches.push(branch.clone());
    Response::Created {
        ledger_id: format_ledger_id(&ledger_id, &branch),
    }
}

fn retract_ledger(
    state: &mut NameServiceState,
    ledger_id: String,
    branch: String,
    applied_at_millis: u64,
) -> Response {
    let key = RefKey::new(&ledger_id, &branch);
    let full = format_ledger_id(&ledger_id, &branch);
    let is_known = state
        .ledgers
        .get(&ledger_id)
        .is_some_and(|l| l.branches.contains(&branch));
    if !is_known {
        // Missing ledger or branch — idempotent no-op at the trait
        // boundary. Reuse `AlreadyRetracted` so callers (and event
        // emission) treat the result uniformly.
        return Response::AlreadyRetracted { ledger_id: full };
    }
    if state.retracted.insert(key.clone()) {
        // Retraction is a head-mutating admin command: flip the
        // flag *and* drain the per-branch queue. Without the drain
        // an already-staged worker could land an `ApplyHead` past
        // the retraction point and silently un-retract the branch
        // (the head check happens at apply time, not at propose
        // time). Aborting in-flight waiters with `BranchRetracted`
        // gives proposers a clear signal to give up the slot.
        let released_envelopes =
            clear_queue_for_admin(state, &key, ClearReason::BranchRetracted, applied_at_millis);
        Response::Retracted {
            ledger_id: full,
            released_envelopes,
        }
    } else {
        Response::AlreadyRetracted { ledger_id: full }
    }
}

fn purge_branch(
    state: &mut NameServiceState,
    ledger_id: String,
    branch: String,
    applied_at_millis: u64,
) -> Response {
    let key = RefKey::new(&ledger_id, &branch);
    let full = format_ledger_id(&ledger_id, &branch);

    // Refuse a branch that still has children — the same lineage
    // guard `drop_branch` enforces. `purge_branch` already
    // maintains the parent side of the child-count invariant
    // (`decrement_child_count` below); this closes the other side so
    // a purge can't strand a child with a dangling `source_branch`.
    // A whole-ledger drop composes purges leaf-first, so by the time
    // a parent is purged its children are gone and its count is 0 —
    // the guard never blocks that path; it only catches an
    // out-of-order direct purge.
    if let Some(entry) = state.refs.get(&key) {
        if entry.branches > 0 {
            return Response::BranchHasChildren {
                ledger_id: full,
                children: entry.branches,
            };
        }
    }

    let removed_entry = state.refs.remove(&key);
    let removed_ref = removed_entry.is_some();
    let removed_source = removed_entry.and_then(|r| r.source_branch);
    let removed_retraction = state.retracted.remove(&key);
    let removed_branch = match state.ledgers.get_mut(&ledger_id) {
        Some(ledger) => {
            let before = ledger.branches.len();
            ledger.branches.retain(|b| b != &branch);
            let removed = ledger.branches.len() < before;
            if ledger.branches.is_empty() {
                state.ledgers.remove(&ledger_id);
            }
            removed
        }
        None => false,
    };
    if let Some(parent) = removed_source {
        decrement_child_count(state, &ledger_id, &parent);
    }
    let released_envelopes =
        clear_queue_for_admin(state, &key, ClearReason::BranchPurged, applied_at_millis);
    if removed_ref || removed_retraction || removed_branch {
        Response::Purged {
            ledger_id: full,
            released_envelopes,
        }
    } else {
        Response::AlreadyPurged { ledger_id: full }
    }
}

fn create_branch(state: &mut NameServiceState, log_index: u64, args: NewBranch) -> Response {
    let NewBranch {
        ledger_id,
        branch,
        source_branch,
        at_commit,
        applied_at_millis,
    } = args;
    let full = format_ledger_id(&ledger_id, &branch);

    let Some(ledger) = state.ledgers.get_mut(&ledger_id) else {
        return Response::LedgerNotFound { ledger_id };
    };
    if ledger.branches.contains(&branch) {
        return Response::AlreadyExists { ledger_id: full };
    }

    let source_key = RefKey::new(&ledger_id, &source_branch);
    let Some(source) = state.refs.get(&source_key) else {
        return Response::SourceBranchNotFound {
            ledger_id: format_ledger_id(&ledger_id, &source_branch),
        };
    };
    let (head, t) = at_commit.unwrap_or_else(|| (source.head.clone(), source.t));

    // Update LedgerRecord first so the borrow on `source` from
    // `state.refs` releases before we mutate refs further.
    state
        .ledgers
        .get_mut(&ledger_id)
        .expect("ledger checked above")
        .branches
        .push(branch.clone());

    // Bump the source's child count.
    if let Some(src) = state.refs.get_mut(&source_key) {
        src.branches = src.branches.saturating_add(1);
    }

    let key = RefKey::new(&ledger_id, &branch);
    state.refs.insert(
        key.clone(),
        RefEntry {
            head: head.clone(),
            t,
            last_advanced_at_millis: applied_at_millis,
            last_advanced_index: log_index,
            index: None,
            source_branch: Some(source_branch),
            branches: 0,
        },
    );
    erasure::inherit(state, &key, &source_key);

    Response::BranchCreated {
        ledger_id: full,
        head,
        t,
    }
}

fn drop_branch(
    state: &mut NameServiceState,
    ledger_id: String,
    branch: String,
    applied_at_millis: u64,
) -> Response {
    let key = RefKey::new(&ledger_id, &branch);
    let full = format_ledger_id(&ledger_id, &branch);

    let ledger_known = state
        .ledgers
        .get(&ledger_id)
        .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
    if !ledger_known {
        return Response::LedgerNotFound { ledger_id: full };
    }

    if let Some(entry) = state.refs.get(&key) {
        if entry.branches > 0 {
            return Response::BranchHasChildren {
                ledger_id: full,
                children: entry.branches,
            };
        }
    }

    let removed_source = state.refs.remove(&key).and_then(|r| r.source_branch);
    state.retracted.remove(&key);
    if let Some(ledger) = state.ledgers.get_mut(&ledger_id) {
        ledger.branches.retain(|b| b != &branch);
        if ledger.branches.is_empty() {
            state.ledgers.remove(&ledger_id);
        }
    }
    let parent_branches = removed_source
        .as_deref()
        .map(|parent| decrement_child_count(state, &ledger_id, parent));
    let released_envelopes =
        clear_queue_for_admin(state, &key, ClearReason::BranchDropped, applied_at_millis);

    Response::BranchDropped {
        ledger_id: full,
        parent_branches,
        released_envelopes,
    }
}

fn reset_head(
    state: &mut NameServiceState,
    ledger_id: String,
    branch: String,
    snapshot: ResetHeadSnapshot,
    applied_at_millis: u64,
) -> Response {
    let key = RefKey::new(&ledger_id, &branch);
    let full = format_ledger_id(&ledger_id, &branch);
    let ledger_known = state
        .ledgers
        .get(&ledger_id)
        .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
    if !ledger_known {
        return Response::LedgerNotFound { ledger_id: full };
    }
    // `reset_head` is a write — same semantics as `EnqueueCommand`
    // and `ApplyHead`. The retracted flag is a tombstone, so refuse
    // the reset until the branch is purged + re-created.
    if state.retracted.contains(&key) {
        return Response::LedgerRetracted { ledger_id: full };
    }

    let ResetHeadSnapshot {
        commit_head_id,
        commit_t,
        index_head_id,
        index_t,
    } = snapshot;

    let Some(head) = commit_head_id else {
        // Snapshot is unborn — remove the RefEntry; the branch keeps
        // its slot on `LedgerRecord.branches`.
        state.refs.remove(&key);
        let released_envelopes =
            clear_queue_for_admin(state, &key, ClearReason::BranchHeadReset, applied_at_millis);
        return Response::HeadReset {
            ledger_id: full,
            released_envelopes,
        };
    };

    let (prior_source, prior_branches) = state
        .refs
        .get(&key)
        .map(|r| (r.source_branch.clone(), r.branches))
        .unwrap_or_else(|| unborn_lineage(state, &key));
    let index = index_head_id.map(|head| IndexState { head, t: index_t });
    state.refs.insert(
        key.clone(),
        RefEntry {
            head,
            t: commit_t,
            last_advanced_at_millis: 0,
            last_advanced_index: 0,
            index,
            source_branch: prior_source,
            branches: prior_branches,
        },
    );
    let released_envelopes =
        clear_queue_for_admin(state, &key, ClearReason::BranchHeadReset, applied_at_millis);
    Response::HeadReset {
        ledger_id: full,
        released_envelopes,
    }
}

/// Clear a per-branch queue as a side effect of a head-mutating
/// admin command, and stamp a `recently_cleared` marker so any
/// in-flight `ApplyHead` / `PoisonQueueEntry` for the branch
/// surfaces a meaningful `QueueCleared` reason instead of
/// `InvariantViolated`. The marker is only stamped when the queue
/// actually held entries; an empty queue leaves the marker map
/// alone so the `InvariantViolated` signal stays diagnostic.
///
/// Drained entries' `request_cid` envelopes are returned so the
/// adapter can fan out CAS releases on every node — otherwise
/// admin-cleared envelopes leak in the content store with no path
/// to GC. Returns an empty vec when the queue was empty (no marker
/// stamped, no releases owed).
fn clear_queue_for_admin(
    state: &mut NameServiceState,
    ref_key: &RefKey,
    reason: ClearReason,
    applied_at_millis: u64,
) -> Vec<(String, ContentId)> {
    let Some(queue) = state.queues.remove(ref_key) else {
        return Vec::new();
    };
    if queue.is_empty() {
        return Vec::new();
    }
    state.recently_cleared.insert(
        ref_key.clone(),
        ClearMarker {
            reason,
            applied_at_millis,
        },
    );
    let ledger_id = ref_key.ledger_id();
    queue
        .into_iter()
        .map(|entry| (ledger_id.clone(), entry.request_cid))
        .collect()
}

/// Saturating decrement of a parent branch's child counter. Returns
/// the post-decrement count, or `0` if the parent is gone.
fn decrement_child_count(
    state: &mut NameServiceState,
    ledger_id: &str,
    parent_branch: &str,
) -> u32 {
    if let Some(parent) = state.refs.get_mut(&RefKey::new(ledger_id, parent_branch)) {
        parent.branches = parent.branches.saturating_sub(1);
        parent.branches
    } else {
        0
    }
}

fn advance_index_head(state: &mut NameServiceState, args: NewIndexHead) -> Response {
    set_index_head(state, args, |existing_t, new_t| new_t <= existing_t)
}

fn rewrite_index_head(state: &mut NameServiceState, args: NewIndexHead) -> Response {
    set_index_head(state, args, |existing_t, new_t| new_t < existing_t)
}

/// Install a new index head subject to `is_stale(existing_t, new_t)`
/// — the differing rule between [`advance_index_head`] (strict `<=`)
/// and [`rewrite_index_head`] (relaxed `<`). Shared body covers the
/// ledger / ref-entry / ahead-of-commit-t checks and the write.
fn set_index_head(
    state: &mut NameServiceState,
    args: NewIndexHead,
    is_stale: impl FnOnce(i64, i64) -> bool,
) -> Response {
    let NewIndexHead {
        ledger_id,
        branch,
        new_index_head,
        t,
        applied_at_millis,
    } = args;

    if !state.ledgers.contains_key(&ledger_id) {
        return Response::LedgerNotFound { ledger_id };
    }

    let ref_key = RefKey::new(&ledger_id, &branch);

    // Index publishes are writes — same tombstone semantics as the
    // commit-head paths (`EnqueueCommand`, `ApplyHead`, `ResetHead`,
    // `CompareAndSetRef`): a retracted branch's refs are frozen
    // until purge + re-create.
    if state.retracted.contains(&ref_key) {
        return Response::LedgerRetracted {
            ledger_id: format_ledger_id(&ledger_id, &branch),
        };
    }

    let Some(entry) = state.refs.get_mut(&ref_key) else {
        // No ref means no commits on this branch yet — nothing to
        // index. Reuse `LedgerNotFound` since `advance_ref`
        // does the same for the "no refs yet" case at the caller's
        // boundary, keeping the response surface narrow.
        return Response::LedgerNotFound { ledger_id };
    };

    if let Some(existing) = &entry.index {
        if is_stale(existing.t, t) {
            return Response::IndexStale {
                current_t: existing.t,
            };
        }
    }

    // The index can't claim to cover commits the state machine
    // hasn't applied. This shouldn't normally happen — the leader
    // runs the indexer against its own applied state — but a
    // leadership transition mid-build can race: a stepped-down
    // leader finishes a build after the new leader has reset to an
    // older state. Reject so the proposer re-stages.
    if t > entry.t {
        return Response::IndexAhead {
            commit_t: entry.t,
            proposed_t: t,
        };
    }

    entry.index = Some(IndexState {
        head: new_index_head.clone(),
        t,
    });
    entry.last_advanced_at_millis = applied_at_millis;

    Response::IndexAdvanced {
        index_t: t,
        index_head: new_index_head,
    }
}

/// Read the current commit or index ref value for `(ledger_id, branch)`
/// as a [`RefValue`]. Returns `None` when the ledger or branch isn't
/// registered. A registered branch with no `RefEntry` returns
/// `Some(RefValue { id: None, t: 0 })`.
fn current_ref_value(state: &NameServiceState, key: &RefKey, kind: RefKind) -> Option<RefValue> {
    if !state
        .ledgers
        .get(&key.ledger_name)
        .is_some_and(|l| l.branches.iter().any(|b| b == &key.branch))
    {
        return None;
    }
    let entry = state.refs.get(key);
    Some(match kind {
        RefKind::CommitHead => RefValue {
            id: entry.map(|e| e.head.clone()),
            t: entry.map(|e| e.t).unwrap_or(0),
        },
        RefKind::IndexHead => RefValue {
            id: entry.and_then(|e| e.index.as_ref()).map(|i| i.head.clone()),
            t: entry
                .and_then(|e| e.index.as_ref())
                .map(|i| i.t)
                .unwrap_or(0),
        },
    })
}

fn apply_compare_and_set_ref(
    state: &mut NameServiceState,
    log_index: u64,
    args: RefCas,
) -> Response {
    let RefCas {
        ledger_id,
        branch,
        kind,
        expected,
        new,
        applied_at_millis,
    } = args;
    let key = RefKey::new(&ledger_id, &branch);
    let full_ledger_id = format_ledger_id(&ledger_id, &branch);

    let Some(current) = current_ref_value(state, &key, kind) else {
        return Response::LedgerNotFound {
            ledger_id: full_ledger_id,
        };
    };

    // A CAS is a write — same semantics as `EnqueueCommand`,
    // `ApplyHead`, and `ResetHead`. The retracted flag is a
    // tombstone (the branch stays registered, so the lookup above
    // succeeds); refuse the write until the branch is purged +
    // re-created, or a matching `expected` would advance a
    // tombstoned head and silently un-retract it in effect.
    if state.retracted.contains(&key) {
        return Response::LedgerRetracted {
            ledger_id: full_ledger_id,
        };
    }

    // `expected = None` matches when the current ref has no `id`
    // (no `RefEntry`, or an `IndexHead` with no `index` field).
    let expected_matches = match expected.as_ref() {
        None => current.id.is_none(),
        Some(rv) => &current == rv,
    };
    if !expected_matches {
        return Response::RefCasConflict {
            actual: Some(current),
        };
    }

    // Commit heads are strictly monotonic in `t`; index heads
    // allow equal.
    let monotonic = match kind {
        RefKind::CommitHead => new.t > current.t,
        RefKind::IndexHead => new.t >= current.t,
    };
    if !monotonic {
        return Response::RefCasConflict {
            actual: Some(current),
        };
    }

    // Carry the existing entry's index / lineage / child-count
    // fields forward when overwriting a born ref; defaults when no
    // entry exists.
    let (prior_index, prior_source, prior_branches) = state
        .refs
        .get(&key)
        .map(|r| (r.index.clone(), r.source_branch.clone(), r.branches))
        .unwrap_or_else(|| {
            let (source, children) = unborn_lineage(state, &key);
            (None, source, children)
        });
    match kind {
        RefKind::CommitHead => {
            // `new.id = None` on a commit head is rejected as a
            // conflict; ref removal goes through
            // `Command::ResetHead { snapshot: unborn }`.
            let Some(head) = new.id.clone() else {
                return Response::RefCasConflict {
                    actual: Some(current),
                };
            };
            state.refs.insert(
                key,
                RefEntry {
                    head,
                    t: new.t,
                    last_advanced_at_millis: applied_at_millis,
                    last_advanced_index: log_index,
                    index: prior_index,
                    source_branch: prior_source,
                    branches: prior_branches,
                },
            );
        }
        RefKind::IndexHead => {
            // An `IndexHead` CAS on a branch with no `RefEntry`, or
            // proposing past the branch's commit `t`, surfaces as
            // `IndexAhead` — same shape `AdvanceIndexHead` returns.
            let Some(entry) = state.refs.get_mut(&key) else {
                return Response::IndexAhead {
                    commit_t: 0,
                    proposed_t: new.t,
                };
            };
            if new.t > entry.t {
                return Response::IndexAhead {
                    commit_t: entry.t,
                    proposed_t: new.t,
                };
            }
            entry.index = new.id.clone().map(|head| IndexState { head, t: new.t });
            entry.last_advanced_at_millis = applied_at_millis;
        }
    }

    Response::RefCasUpdated
}

/// A branch-scoped, CAS-updated value with a strictly-advancing
/// version — the stored form of the nameservice's status and
/// config values. Implementations supply the per-value pieces;
/// [`apply_versioned_push`] owns the shared contract.
trait VersionedValue: Clone + PartialEq {
    /// The value an absent record reads as, so an initial CAS push
    /// against a fresh branch lands.
    fn absent() -> Self;
    /// Monotonic version watermark; every push must strictly
    /// advance it.
    fn v(&self) -> i64;
    fn conflict(actual: Option<Self>) -> Response;
    fn updated() -> Response;
}

impl VersionedValue for StoredStatus {
    fn absent() -> Self {
        Self::initial()
    }
    fn v(&self) -> i64 {
        self.v
    }
    fn conflict(actual: Option<Self>) -> Response {
        Response::StatusConflict { actual }
    }
    fn updated() -> Response {
        Response::StatusUpdated
    }
}

impl VersionedValue for StoredConfig {
    fn absent() -> Self {
        Self::unborn()
    }
    fn v(&self) -> i64 {
        self.v
    }
    fn conflict(actual: Option<Self>) -> Response {
        Response::ConfigConflict { actual }
    }
    fn updated() -> Response {
        Response::ConfigUpdated
    }
}

/// Shared apply body for [`Command::PushStatus`] and
/// [`Command::PushConfig`]: validate the id and its branch
/// registration, CAS against the current record (an absent record
/// reads as [`VersionedValue::absent`], so an initial push lands
/// on a fresh branch), and require the pushed version to strictly
/// advance.
///
/// `values` is keyed by the command's `ledger_id` verbatim —
/// proposers canonicalize it to `name:branch` (see
/// `RaftNameService::push_status`); canonicalizing here instead
/// would make mixed-version nodes replay the same log entry to
/// different keys. The CAS equality is structural
/// ([`CanonicalValue`] trees with sorted maps), so logically equal
/// payloads compare equal regardless of construction order.
fn apply_versioned_push<T: VersionedValue>(
    ledgers: &HashMap<String, LedgerRecord>,
    values: &mut HashMap<String, T>,
    ledger_id: String,
    expected: Option<T>,
    new: T,
) -> Response {
    let Ok((name, branch)) = split_ledger_id(&ledger_id) else {
        return T::conflict(None);
    };
    let branch_registered = ledgers
        .get(&name)
        .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
    if !branch_registered {
        return T::conflict(None);
    }

    let current = values.get(&ledger_id).cloned().unwrap_or_else(T::absent);

    if expected.as_ref() != Some(&current) {
        return T::conflict(Some(current));
    }
    if new.v() <= current.v() {
        return T::conflict(Some(current));
    }
    values.insert(ledger_id, new);
    T::updated()
}

/// [`Command::PushReasoningIndexes`]: the version check only. An absent
/// document reads as version 0; the publication rules run in the proposer.
fn apply_push_reasoning_indexes(
    state: &mut NameServiceState,
    ledger_id: String,
    expected_v: i64,
    new: StoredReasoningIndexes,
) -> Response {
    let Ok((name, branch)) = split_ledger_id(&ledger_id) else {
        return Response::ReasoningIndexesConflict { actual: None };
    };
    let registered = state
        .ledgers
        .get(&name)
        .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
    if !registered {
        return Response::ReasoningIndexesConflict { actual: None };
    }
    let current = state.reasoning_indexes.get(&ledger_id).cloned();
    let current_v = current.as_ref().map_or(0, |c| c.v);
    if current_v != expected_v || new.v <= current_v {
        return Response::ReasoningIndexesConflict {
            actual: Some(current.unwrap_or(StoredReasoningIndexes {
                v: 0,
                json: String::new(),
            })),
        };
    }
    state.reasoning_indexes.insert(ledger_id, new);
    Response::ReasoningIndexesUpdated
}

fn apply_publish_graph_source(
    state: &mut NameServiceState,
    name: String,
    branch: String,
    source_type: GraphSourceType,
    config: String,
    dependencies: Vec<String>,
) -> Response {
    let graph_source_id = format_ledger_id(&name, &branch);
    match state.graph_sources.get_mut(&graph_source_id) {
        Some(record) => {
            // Existing record: config-side fields plus the retracted
            // flag, which publishing clears — a create after a drop
            // must come back active. The index pointer stays owned by
            // `Command::PublishGraphSourceIndex`.
            record.source_type = source_type;
            record.config = config;
            record.dependencies = dependencies;
            record.retracted = false;
        }
        None => {
            state.graph_sources.insert(
                graph_source_id,
                GraphSourceRecord::new(name, branch, source_type, config, dependencies),
            );
        }
    }
    Response::GraphSourcePublished
}

/// Publish a graph source's index head at a higher `t`, or at the same `t`
/// when `allow_equal`.
fn apply_publish_graph_source_index(
    state: &mut NameServiceState,
    name: String,
    branch: String,
    index_id: ContentId,
    index_t: i64,
    allow_equal: bool,
) -> Response {
    let graph_source_id = format_ledger_id(&name, &branch);
    let Some(record) = state.graph_sources.get_mut(&graph_source_id) else {
        return Response::GraphSourceNotFound { graph_source_id };
    };
    if index_t < record.index_t || (index_t == record.index_t && !allow_equal) {
        return Response::GraphSourceIndexStale {
            current_t: record.index_t,
        };
    }
    record.index_id = Some(index_id);
    record.index_t = index_t;
    Response::GraphSourceIndexAdvanced { index_t }
}

fn apply_retract_graph_source(
    state: &mut NameServiceState,
    name: String,
    branch: String,
) -> Response {
    let graph_source_id = format_ledger_id(&name, &branch);
    match state.graph_sources.get_mut(&graph_source_id) {
        Some(record) if !record.retracted => {
            record.retracted = true;
            Response::GraphSourceRetracted { graph_source_id }
        }
        _ => Response::GraphSourceAlreadyRetracted { graph_source_id },
    }
}

fn apply_enqueue_command(
    state: &mut NameServiceState,
    log_index: u64,
    args: QueueSubmission,
) -> Response {
    let QueueSubmission {
        ledger_id,
        branch,
        idempotency,
        request_cid,
        body_cid,
        body_kind,
        applied_at_millis,
    } = args;
    let full_ledger_id = format_ledger_id(&ledger_id, &branch);
    let ref_key = RefKey::new(&ledger_id, &branch);

    // 0. Reject submissions targeting a ledger/branch the state
    //    machine doesn't know. Without this the entry would sit in
    //    the queue and only fail at staging time (LedgerNotFound),
    //    burning a full propose + worker round trip for a check the
    //    state machine can answer immediately.
    let ledger_known = state
        .ledgers
        .get(&ledger_id)
        .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
    if !ledger_known {
        return Response::LedgerNotFound {
            ledger_id: full_ledger_id,
        };
    }

    // 0b. Reject submissions targeting a retracted branch. The
    //     `retracted` flag is a tombstone (the alias is held so it
    //     can't be reused); writes through here would silently
    //     resurrect the branch behind the operator's back. Retract
    //     drains the queue when it applies, so this check only
    //     triggers for enqueues that land after a retraction —
    //     never for entries that were already in flight at retract
    //     time (those get aborted with `BranchRetracted`).
    if state.retracted.contains(&ref_key) {
        return Response::LedgerRetracted {
            ledger_id: full_ledger_id,
        };
    }

    // 1. Idempotency cache — one lookup, branch on outcome variant.
    //    The body CID must match; mismatched bodies under the same
    //    key are a client bug we surface rather than silently dedup.
    //    Comparison uses the canonical body CID (not the full
    //    envelope's `request_cid`) so retries with per-request
    //    transient fields don't trip a false mismatch.
    if let Some(key) = idempotency.as_ref() {
        if let Some(outcome) = state.idempotency.get(key) {
            if outcome.body_cid() != &body_cid {
                return Response::BodyHashMismatch;
            }
            return match outcome {
                ApplyOutcome::Applied(record) => Response::IdempotencyHit {
                    record: record.clone(),
                },
                ApplyOutcome::Failed(record) => Response::IdempotencyFailed {
                    record: record.clone(),
                },
            };
        }
        // 2. In-flight queue scan. Same key + same body → ride the
        //    existing entry. Same key + different body → collision.
        if let Some(queue) = state.queues.get(&ref_key) {
            for entry in queue {
                if entry.idempotency.as_ref() == Some(key) {
                    return if entry.body_cid == body_cid {
                        Response::InFlight {
                            ledger_id: full_ledger_id,
                            queue_id: entry.queue_id,
                        }
                    } else {
                        Response::BodyHashMismatch
                    };
                }
            }
        }
    }

    // 3. Cap checks. Per-branch first (most isolation), then global.
    let per_branch_cap = state.queue_config.per_branch_cap;
    let per_branch_depth = state.queues.get(&ref_key).map(VecDeque::len).unwrap_or(0);
    if per_branch_depth >= per_branch_cap {
        return Response::QueueFull {
            ledger_id: full_ledger_id,
            depth: per_branch_depth,
            cap: per_branch_cap,
            scope: QueueFullScope::PerBranch,
        };
    }
    let global_cap = state.queue_config.global_cap;
    let global_depth: usize = state.queues.values().map(VecDeque::len).sum();
    if global_depth >= global_cap {
        return Response::QueueFull {
            ledger_id: full_ledger_id,
            depth: global_depth,
            cap: global_cap,
            scope: QueueFullScope::Global,
        };
    }

    // 4. Append. Clear any admin-clear marker first: it exists only
    //    to give a stale in-flight propose a meaningful
    //    `QueueCleared` reason while the queue is empty. Once a fresh
    //    entry is queued, a stale propose disambiguates as
    //    `WrongFront` against this entry's `queue_id` instead — and
    //    leaving the one-shot marker in place would make
    //    `pop_validated_front` spuriously abort the first apply of
    //    this very entry with `QueueCleared`.
    state.recently_cleared.remove(&ref_key);
    let queue_id = state.next_queue_id;
    state.next_queue_id = state.next_queue_id.wrapping_add(1);
    let entry = QueueEntry {
        queue_id,
        enqueued_index: log_index,
        enqueued_at_millis: applied_at_millis,
        idempotency,
        request_cid,
        body_cid,
        body_kind,
    };
    state.queues.entry(ref_key).or_default().push_back(entry);

    Response::Enqueued {
        ledger_id: full_ledger_id,
        queue_id,
    }
}

/// Validate the queue front against the worker's claim and pop it.
///
/// Both `ApplyHead` and `PoisonQueueEntry` consume the same front entry
/// after the same three-step check (admin-preemption marker, queue
/// existence, front-id match). On any mismatch this returns the
/// `Response::QueueDesync` the caller should propagate. The `Response`
/// is boxed because the `Ok` path is the hot one and `Response` is
/// large; only the rare desync branch pays the allocation.
fn pop_validated_front(
    state: &mut NameServiceState,
    ref_key: &RefKey,
    full_ledger_id: &str,
    requested_queue_id: u64,
) -> Result<QueueEntry, Box<Response>> {
    if let Some(marker) = state.recently_cleared.remove(ref_key) {
        return Err(Box::new(Response::QueueDesync {
            ledger_id: full_ledger_id.into(),
            requested_queue_id,
            reason: DesyncReason::QueueCleared {
                reason: marker.reason,
            },
        }));
    }

    let queue = match state.queues.get_mut(ref_key) {
        Some(q) if !q.is_empty() => q,
        _ => {
            return Err(Box::new(Response::QueueDesync {
                ledger_id: full_ledger_id.into(),
                requested_queue_id,
                reason: DesyncReason::InvariantViolated {
                    description: "queue missing or empty without recently_cleared marker".into(),
                },
            }));
        }
    };

    let actual_front = queue.front().expect("non-empty checked above").queue_id;
    if actual_front != requested_queue_id {
        return Err(Box::new(Response::QueueDesync {
            ledger_id: full_ledger_id.into(),
            requested_queue_id,
            reason: DesyncReason::WrongFront {
                actual_queue_id: actual_front,
            },
        }));
    }

    Ok(queue.pop_front().expect("non-empty checked above"))
}

/// Remove a branch's queue from `state.queues` if it has drained
/// empty. The normal pop path (unlike `clear_queue_for_admin`)
/// leaves the `VecDeque` behind otherwise, so without this every
/// branch that ever transacted retains an empty queue forever. A
/// missing queue and an empty one are already equivalent to
/// `pop_validated_front` (both surface `InvariantViolated`), so this
/// is behaviour-preserving.
fn drop_queue_if_empty(state: &mut NameServiceState, ref_key: &RefKey) {
    if state
        .queues
        .get(ref_key)
        .is_some_and(std::collections::VecDeque::is_empty)
    {
        state.queues.remove(ref_key);
    }
}

fn apply_head(state: &mut NameServiceState, log_index: u64, args: StagedHead) -> Response {
    let StagedHead {
        ledger_id,
        branch,
        queue_id,
        commit_id,
        commit_t,
        applied_at_millis,
        tally,
        flake_count,
    } = args;
    let full_ledger_id = format_ledger_id(&ledger_id, &branch);
    let ref_key = RefKey::new(&ledger_id, &branch);

    // Defense-in-depth against a retracted branch surviving with a
    // non-empty queue: `RetractLedger` drains the queue at flag-flip
    // time, so a clean state graph never reaches `apply_head` for a
    // retracted branch. The check here is so a future bug that
    // skips the drain can't silently advance the head past
    // retraction.
    if state.retracted.contains(&ref_key) {
        return Response::LedgerRetracted {
            ledger_id: full_ledger_id,
        };
    }

    let entry = match pop_validated_front(state, &ref_key, &full_ledger_id, queue_id) {
        Ok(entry) => entry,
        Err(resp) => return *resp,
    };

    // Monotonicity guard: refuse to overwrite a head whose `t` is
    // at least the proposed `commit_t`. Fires when a worker stages
    // on a stale local view (a Fluree handle lagging the replicated
    // `state.refs` — cold replica, backed-up event listener) and
    // produces a `commit_t` that wouldn't advance the published
    // head. Without this guard the apply would silently regress
    // `t` and replace the head's content lineage with a non-
    // descendant. Push the popped entry back at the front so the
    // worker retries once its local view catches up.
    //
    // One deliberate exception: the no-op completion. A worker that
    // staged a zero-change transaction completes its queue entry by
    // republishing the branch's CURRENT head unchanged (the
    // commit worker's no-change arm), which arrives here as
    // `commit_t == current_t` with `commit_id` equal to the stored
    // head. That is not a stale writer — it is the designed way an
    // entry that advances nothing leaves the queue. Rejecting it
    // (as this guard once did) pushed the entry back and stranded
    // the submission in a re-stage → reject loop, since re-staging
    // a no-op can only ever reproduce the same unchanged head.
    // The read copies `.t` and the head comparison out, so the
    // borrow ends before the `state.queues` push-back below.
    let mut noop_completion = false;
    if let Some((current_t, head_matches)) =
        state.refs.get(&ref_key).map(|r| (r.t, r.head == commit_id))
    {
        if commit_t == current_t && head_matches {
            noop_completion = true;
        } else if commit_t <= current_t {
            state
                .queues
                .get_mut(&ref_key)
                .expect("queue still present; just popped from it")
                .push_front(entry);
            return Response::QueueDesync {
                ledger_id: full_ledger_id,
                requested_queue_id: queue_id,
                reason: DesyncReason::HeadNotMonotonic {
                    current_t,
                    proposed_t: commit_t,
                },
            };
        }
    }

    // The entry is consumed for good now (the monotonic guard above
    // is the only path that pushes it back). Drop the queue if it
    // drained empty so `state.queues` holds one entry per *live*
    // branch, not one per branch that ever transacted — which also
    // keeps the global-depth `sum()` in `apply_enqueue_command`
    // proportional to live branches. `apply_enqueue_command`
    // re-creates the queue on the next submission.
    drop_queue_if_empty(state, &ref_key);

    // Advance the branch's `RefEntry`. Mutate the existing entry in
    // place so its index pointer + lineage (source/child count) stay
    // put without cloning them out and rebuilding; only a fresh
    // branch (no entry yet) takes the insert path. A no-op
    // completion advances nothing — the ref already IS this head.
    if !noop_completion {
        match state.refs.get_mut(&ref_key) {
            Some(existing) => {
                existing.head = commit_id.clone();
                existing.t = commit_t;
                existing.last_advanced_at_millis = applied_at_millis;
                existing.last_advanced_index = log_index;
            }
            None => {
                let (source_branch, branches) = unborn_lineage(state, &ref_key);
                state.refs.insert(
                    ref_key.clone(),
                    RefEntry {
                        head: commit_id.clone(),
                        t: commit_t,
                        last_advanced_at_millis: applied_at_millis,
                        last_advanced_index: log_index,
                        index: None,
                        source_branch,
                        branches,
                    },
                );
            }
        }
    }

    // Self-healing branch registration on the `LedgerRecord`,
    // matching `advance_ref`'s behaviour so the queue path doesn't
    // diverge.
    if let Some(ledger) = state.ledgers.get_mut(&ledger_id) {
        if !ledger.branches.contains(&branch) {
            ledger.branches.push(branch.clone());
        }
    }

    // Keyed entry: the idempotency record retains `request_cid` and
    // its eviction releases the envelope later. Keyless entry:
    // nothing will ever record it, so hand it to the wrapper for
    // release now — otherwise the envelope blob leaks in CAS.
    let released_envelope = match entry.idempotency {
        Some(key) => {
            state.idempotency.insert(
                key,
                ApplyOutcome::Applied(ApplyRecord {
                    request_cid: entry.request_cid,
                    body_cid: entry.body_cid,
                    body_kind: entry.body_kind,
                    recorded_at_millis: applied_at_millis,
                    head: commit_id.clone(),
                    t: commit_t,
                    recorded_index: log_index,
                    tally,
                    flake_count,
                }),
            );
            None
        }
        None => Some(entry.request_cid),
    };

    Response::HeadApplied {
        ledger_id: full_ledger_id,
        commit_id,
        commit_t,
        released_envelope,
    }
}

/// Pop the queue front of a branch with no head and record it as a
/// no-op; the branch keeps no head. See [`NoOpCompletion`].
fn apply_complete_no_op(
    state: &mut NameServiceState,
    log_index: u64,
    args: NoOpCompletion,
) -> Response {
    let NoOpCompletion {
        ledger_id,
        branch,
        queue_id,
        applied_at_millis,
        tally,
    } = args;
    let full_ledger_id = format_ledger_id(&ledger_id, &branch);
    let ref_key = RefKey::new(&ledger_id, &branch);
    if state.retracted.contains(&ref_key) {
        return Response::LedgerRetracted {
            ledger_id: full_ledger_id,
        };
    }
    let entry = match pop_validated_front(state, &ref_key, &full_ledger_id, queue_id) {
        Ok(entry) => entry,
        Err(resp) => return *resp,
    };
    // Staged on a view with no head while the branch has one: that view
    // lagged. The entry goes back to the front to be staged again.
    if let Some(current_t) = state.refs.get(&ref_key).map(|r| r.t) {
        state
            .queues
            .get_mut(&ref_key)
            .expect("queue still present; just popped from it")
            .push_front(entry);
        return Response::QueueDesync {
            ledger_id: full_ledger_id,
            requested_queue_id: queue_id,
            reason: DesyncReason::HeadNotMonotonic {
                current_t,
                proposed_t: 0,
            },
        };
    }
    drop_queue_if_empty(state, &ref_key);

    let commit_id = fluree_db_transact::CommitReceipt::no_op_commit_id();
    let released_envelope = match entry.idempotency {
        Some(key) => {
            state.idempotency.insert(
                key,
                ApplyOutcome::Applied(ApplyRecord {
                    request_cid: entry.request_cid,
                    body_cid: entry.body_cid,
                    body_kind: entry.body_kind,
                    recorded_at_millis: applied_at_millis,
                    head: commit_id.clone(),
                    t: 0,
                    recorded_index: log_index,
                    tally,
                    flake_count: 0,
                }),
            );
            None
        }
        None => Some(entry.request_cid),
    };
    Response::HeadApplied {
        ledger_id: full_ledger_id,
        commit_id,
        commit_t: 0,
        released_envelope,
    }
}

fn apply_poison_queue_entry(
    state: &mut NameServiceState,
    log_index: u64,
    args: EntryPoisoning,
) -> Response {
    let EntryPoisoning {
        ledger_id,
        branch,
        queue_id,
        reason,
        applied_at_millis,
    } = args;
    let full_ledger_id = format_ledger_id(&ledger_id, &branch);
    let ref_key = RefKey::new(&ledger_id, &branch);

    let entry = match pop_validated_front(state, &ref_key, &full_ledger_id, queue_id) {
        Ok(entry) => entry,
        Err(resp) => return *resp,
    };
    // Poison always consumes the front — drop the queue if it
    // drained empty (see `drop_queue_if_empty`).
    drop_queue_if_empty(state, &ref_key);

    // Keyless entries release their envelope now; keyed entries
    // hold it in the `PoisonRecord` until eviction. See
    // `apply_head`.
    let released_envelope = match entry.idempotency {
        Some(key) => {
            state.idempotency.insert(
                key,
                ApplyOutcome::Failed(PoisonRecord {
                    request_cid: entry.request_cid,
                    body_cid: entry.body_cid,
                    reason: reason.clone(),
                    recorded_index: log_index,
                    recorded_at_millis: applied_at_millis,
                }),
            );
            None
        }
        None => Some(entry.request_cid),
    };

    Response::Poisoned {
        ledger_id: full_ledger_id,
        queue_id,
        reason,
        released_envelope,
    }
}

/// Maximum entries removed by a single [`Command::EvictIdempotency`]
/// apply. Bounds the work each follower replays so a large backlog
/// can't stall replication; the periodic evictor schedules
/// additional commands when more remain.
const EVICT_BATCH_SIZE: usize = 1024;

fn apply_evict_idempotency(
    state: &mut NameServiceState,
    cutoff_millis: u64,
    marker_cutoff_millis: u64,
) -> Response {
    // HashMap iteration order is non-deterministic across replicas,
    // so we materialize the expired candidates and sort by
    // (recorded_at_millis, recorded_index, key) before truncating to
    // the batch cap. Each apply records at most one entry, so the
    // recorded index alone breaks ties among entries this group
    // recorded; a restore keeps the indexes another group recorded,
    // which can repeat one recorded here, and the key breaks those.
    let mut expired: Vec<(u64, u64, IdempotencyCacheKey)> = state
        .idempotency
        .iter()
        .filter_map(|(key, outcome)| {
            let recorded_at = outcome.recorded_at_millis();
            (recorded_at < cutoff_millis)
                .then(|| (recorded_at, outcome.recorded_index(), key.clone()))
        })
        .collect();
    expired.sort_by(|(a_at, a_idx, a_key), (b_at, b_idx, b_key)| {
        (a_at, a_idx, &a_key.ledger_id, a_key.key.as_str()).cmp(&(
            b_at,
            b_idx,
            &b_key.ledger_id,
            b_key.key.as_str(),
        ))
    });
    expired.truncate(EVICT_BATCH_SIZE);

    let mut released_envelopes = Vec::with_capacity(expired.len());
    for (_, _, key) in &expired {
        let ledger_id = key.ledger_id.clone();
        match state.idempotency.remove(key) {
            Some(ApplyOutcome::Applied(record)) => {
                released_envelopes.push((ledger_id, record.request_cid));
            }
            Some(ApplyOutcome::Failed(record)) => {
                released_envelopes.push((ledger_id, record.request_cid));
            }
            None => {}
        }
    }
    let removed = expired.len();
    state.evicted_idempotency_count += removed as u64;

    // Sweep stale `recently_cleared` markers in the same tick. No
    // batch cap: markers are tiny and capped at one per cleared
    // branch, so the sweep cost is bounded by cluster cardinality
    // rather than workload.
    state
        .recently_cleared
        .retain(|_, marker| marker.applied_at_millis >= marker_cutoff_millis);

    Response::EvictionApplied {
        removed,
        released_envelopes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IdempotencyKey;

    fn cid(seed: u8) -> ContentId {
        // Deterministic per-seed ContentId — `new` hashes the input
        // bytes, so distinct seeds produce distinct CIDs.
        ContentId::new(fluree_db_api::ContentKind::Commit, &[seed])
    }

    fn create_ledger(ledger_id: &str) -> Command {
        create_branch_cmd(ledger_id, "main")
    }

    fn create_branch_cmd(ledger_id: &str, branch: &str) -> Command {
        Command::CreateLedger(NewLedger {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            created_at_millis: 1_000,
        })
    }

    /// Init the ledger and seed `main` at `t=0, head=cid(0)`. Most
    /// pre-slim tests assumed init produced this initial ref;
    /// keeping the helper preserves their semantics with one extra
    /// `apply` call.
    fn create_ledger_with_genesis(state: &mut NameServiceState, ledger_id: &str) {
        apply(state, create_ledger(ledger_id), 1);
        seed_head(state, ledger_id, "main", cid(0), 0);
    }

    /// Direct state mutation that mirrors what `Command::ApplyHead`
    /// did for the legacy `Command::AdvanceRef` path — seeds a
    /// branch's head without going through the queue. Used by tests
    /// that need a populated branch head as setup but aren't
    /// exercising the apply pipeline itself.
    fn seed_head(
        state: &mut NameServiceState,
        ledger_id: &str,
        branch: &str,
        head: ContentId,
        t: i64,
    ) {
        if let Some(ledger) = state.ledgers.get_mut(ledger_id) {
            if !ledger.branches.iter().any(|b| b == branch) {
                ledger.branches.push(branch.to_string());
            }
        }
        let ref_key = RefKey::new(ledger_id, branch);
        let (prior_index, prior_source, prior_branches) = state
            .refs
            .get(&ref_key)
            .map(|r| (r.index.clone(), r.source_branch.clone(), r.branches))
            .unwrap_or_default();
        state.refs.insert(
            ref_key,
            RefEntry {
                head,
                t,
                last_advanced_at_millis: 2_000,
                last_advanced_index: 1,
                index: prior_index,
                source_branch: prior_source,
                branches: prior_branches,
            },
        );
    }

    #[test]
    fn create_ledger_registers_branch_unborn() {
        let mut state = NameServiceState::new();
        let resp = apply(&mut state, create_ledger("test/db"), 1);
        assert_eq!(
            resp,
            Response::Created {
                ledger_id: "test/db:main".into()
            }
        );
        // LedgerRecord is created with the branch registered, but no
        // RefEntry yet — the branch is unborn until the first
        // AdvanceRef populates it.
        assert_eq!(state.ledgers.len(), 1);
        assert_eq!(state.refs.len(), 0);
        let ledger = state.ledgers.get("test/db").expect("ledger record present");
        assert_eq!(ledger.branches, vec!["main".to_string()]);
        assert_eq!(ledger.created_index, 1);
    }

    #[test]
    fn create_ledger_registers_multiple_branches_on_same_ledger() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_branch_cmd("test/db", "main"), 1);
        let resp = apply(&mut state, create_branch_cmd("test/db", "feature"), 2);
        assert_eq!(
            resp,
            Response::Created {
                ledger_id: "test/db:feature".into()
            }
        );
        let ledger = state.ledgers.get("test/db").unwrap();
        assert_eq!(
            ledger.branches,
            vec!["main".to_string(), "feature".to_string()]
        );
    }

    #[test]
    fn create_ledger_returns_already_exists_on_duplicate_branch() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let resp = apply(&mut state, create_ledger("test/db"), 2);
        assert_eq!(
            resp,
            Response::AlreadyExists {
                ledger_id: "test/db:main".into()
            }
        );
        assert_eq!(state.ledgers.len(), 1);
    }

    #[test]
    fn create_ledger_returns_already_exists_even_when_branch_is_retracted() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        let resp = apply(&mut state, create_ledger("test/db"), 3);
        // Trait contract: retracted records hold the alias until
        // purged. Re-init has to fail so the caller is forced
        // through purge first.
        assert_eq!(
            resp,
            Response::AlreadyExists {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn retract_flips_active_branch_to_retracted() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let resp = apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        assert_eq!(
            resp,
            Response::Retracted {
                ledger_id: "test/db:main".into(),
                released_envelopes: Vec::new(),
            }
        );
        assert!(state.retracted.contains(&RefKey::new("test/db", "main")));
    }

    #[test]
    fn retract_drains_in_flight_queue_entries() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let _ = apply(&mut state, enqueue("test/db", "main", 7, None), 2);
        assert_eq!(
            state
                .queues
                .get(&RefKey::new("test/db", "main"))
                .map(VecDeque::len),
            Some(1)
        );

        let resp = apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 5_000,
            },
            3,
        );
        match resp {
            Response::Retracted {
                ledger_id,
                released_envelopes,
            } => {
                assert_eq!(ledger_id, "test/db:main");
                assert_eq!(released_envelopes.len(), 1);
            }
            other => panic!("expected Retracted, got {other:?}"),
        }
        // Queue was drained: a stuck worker can no longer race a
        // head-advance past the retraction.
        assert!(state
            .queues
            .get(&RefKey::new("test/db", "main"))
            .is_none_or(VecDeque::is_empty));
    }

    #[test]
    fn enqueue_rejects_retracted_branch_with_ledger_retracted() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        let resp = apply(&mut state, enqueue("test/db", "main", 9, None), 3);
        assert_eq!(
            resp,
            Response::LedgerRetracted {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn compare_and_set_ref_rejects_retracted_branch_with_ledger_retracted() {
        // The retracted flag is a tombstone and CAS is a write:
        // even a CAS whose `expected` matches the frozen head must
        // be refused, or a publisher holding the pre-retraction
        // head could advance a tombstoned branch and silently
        // un-retract it in effect.
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 5);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );

        let resp = apply(
            &mut state,
            Command::CompareAndSetRef(RefCas {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                kind: RefKind::CommitHead,
                expected: Some(RefValue {
                    id: Some(cid(1)),
                    t: 5,
                }),
                new: RefValue {
                    id: Some(cid(2)),
                    t: 6,
                },
                applied_at_millis: 0,
            }),
            3,
        );
        assert_eq!(
            resp,
            Response::LedgerRetracted {
                ledger_id: "test/db:main".into()
            }
        );

        // The frozen head is untouched.
        let entry = state
            .refs
            .get(&RefKey::new("test/db", "main"))
            .expect("retract keeps the ref entry");
        assert_eq!(entry.head, cid(1));
        assert_eq!(entry.t, 5);
    }

    #[test]
    fn advance_index_head_rejects_retracted_branch_with_ledger_retracted() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 5);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );

        let resp = apply(
            &mut state,
            Command::AdvanceIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(9),
                t: 5,
                applied_at_millis: 0,
            }),
            3,
        );
        assert_eq!(
            resp,
            Response::LedgerRetracted {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn rewrite_index_head_rejects_retracted_branch_with_ledger_retracted() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 5);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );

        let resp = apply(
            &mut state,
            Command::RewriteIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(9),
                t: 5,
                applied_at_millis: 0,
            }),
            3,
        );
        assert_eq!(
            resp,
            Response::LedgerRetracted {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn reset_head_rejects_retracted_branch_with_ledger_retracted() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        let resp = apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: Some(cid(42)),
                    commit_t: 99,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            3,
        );
        assert_eq!(
            resp,
            Response::LedgerRetracted {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn retract_already_retracted_is_idempotent_noop() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        let resp = apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            3,
        );
        assert_eq!(
            resp,
            Response::AlreadyRetracted {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn retract_unknown_branch_is_idempotent_noop() {
        let mut state = NameServiceState::new();
        // Even with no ledger record we report AlreadyRetracted so
        // the trait surface stays Ok.
        let resp = apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "missing".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            1,
        );
        assert_eq!(
            resp,
            Response::AlreadyRetracted {
                ledger_id: "missing:main".into()
            }
        );
    }

    #[test]
    fn purge_removes_branch_and_ref_and_retraction_mark() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            3,
        );
        assert!(state.refs.contains_key(&RefKey::new("test/db", "main")));
        assert!(state.retracted.contains(&RefKey::new("test/db", "main")));

        let resp = apply(
            &mut state,
            Command::PurgeBranch {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            4,
        );
        assert_eq!(
            resp,
            Response::Purged {
                ledger_id: "test/db:main".into(),
                released_envelopes: Vec::new(),
            }
        );
        assert!(!state.refs.contains_key(&RefKey::new("test/db", "main")));
        assert!(!state.retracted.contains(&RefKey::new("test/db", "main")));
        // Last branch on the ledger — the LedgerRecord drops too so
        // the name can be reused.
        assert!(!state.ledgers.contains_key("test/db"));
    }

    #[test]
    fn purge_keeps_ledger_record_when_other_branches_remain() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_branch_cmd("test/db", "main"), 1);
        apply(&mut state, create_branch_cmd("test/db", "feature"), 2);
        apply(
            &mut state,
            Command::PurgeBranch {
                ledger_id: "test/db".into(),
                branch: "feature".into(),
                applied_at_millis: 0,
            },
            3,
        );
        let ledger = state.ledgers.get("test/db").expect("record still present");
        assert_eq!(ledger.branches, vec!["main".to_string()]);
    }

    #[test]
    fn purge_missing_branch_is_idempotent() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            Command::PurgeBranch {
                ledger_id: "missing".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            1,
        );
        assert_eq!(
            resp,
            Response::AlreadyPurged {
                ledger_id: "missing:main".into()
            }
        );
    }

    #[test]
    fn purge_clears_the_alias_so_init_can_reuse_it() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(
            &mut state,
            Command::PurgeBranch {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        // After purge, init succeeds again — the alias was released.
        let resp = apply(&mut state, create_ledger("test/db"), 3);
        assert_eq!(
            resp,
            Response::Created {
                ledger_id: "test/db:main".into()
            }
        );
    }

    // ------------------------------------------------------------
    // CreateBranch / DropBranch / ResetHead
    // ------------------------------------------------------------

    fn create_branch_cmd_helper(
        ledger_id: &str,
        new_branch: &str,
        source_branch: &str,
        at_commit: Option<(ContentId, i64)>,
    ) -> Command {
        Command::CreateBranch(NewBranch {
            ledger_id: ledger_id.into(),
            branch: new_branch.into(),
            source_branch: source_branch.into(),
            at_commit,
            applied_at_millis: 2_000,
        })
    }

    #[test]
    fn create_branch_forks_from_source_head_when_at_commit_is_none() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 7);

        let resp = apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            3,
        );
        assert_eq!(
            resp,
            Response::BranchCreated {
                ledger_id: "test/db:feature".into(),
                head: cid(1),
                t: 7,
            }
        );
        let feature = state.refs.get(&RefKey::new("test/db", "feature")).unwrap();
        assert_eq!(feature.head, cid(1));
        assert_eq!(feature.source_branch, Some("main".to_string()));
        let main = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(main.branches, 1);
    }

    #[test]
    fn create_branch_uses_at_commit_when_supplied() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 7);

        let resp = apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", Some((cid(0), 0))),
            3,
        );
        assert_eq!(
            resp,
            Response::BranchCreated {
                ledger_id: "test/db:feature".into(),
                head: cid(0),
                t: 0,
            }
        );
    }

    #[test]
    fn create_branch_rejects_when_ledger_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            create_branch_cmd_helper("missing", "feature", "main", None),
            1,
        );
        assert_eq!(
            resp,
            Response::LedgerNotFound {
                ledger_id: "missing".into()
            }
        );
    }

    #[test]
    fn create_branch_rejects_when_source_unborn() {
        // The source branch exists in `LedgerRecord.branches` but
        // has no RefEntry yet — it's unborn, so it has no head to
        // fork from.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let resp = apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        assert_eq!(
            resp,
            Response::SourceBranchNotFound {
                ledger_id: "test/db:main".into()
            }
        );
    }

    #[test]
    fn create_branch_rejects_duplicate() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        let resp = apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            3,
        );
        assert_eq!(
            resp,
            Response::AlreadyExists {
                ledger_id: "test/db:feature".into()
            }
        );
    }

    #[test]
    fn drop_branch_removes_record_and_decrements_parent_counter() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        let resp = apply(
            &mut state,
            Command::DropBranch {
                ledger_id: "test/db".into(),
                branch: "feature".into(),
                applied_at_millis: 0,
            },
            3,
        );
        assert_eq!(
            resp,
            Response::BranchDropped {
                ledger_id: "test/db:feature".into(),
                parent_branches: Some(0),
                released_envelopes: Vec::new(),
            }
        );
        assert!(!state.refs.contains_key(&RefKey::new("test/db", "feature")));
        let main = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(main.branches, 0);
    }

    #[test]
    fn drop_branch_refuses_when_branch_has_children() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        // `main` has one child now — can't drop until the child is
        // dropped first.
        let resp = apply(
            &mut state,
            Command::DropBranch {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            3,
        );
        assert_eq!(
            resp,
            Response::BranchHasChildren {
                ledger_id: "test/db:main".into(),
                children: 1,
            }
        );
        // State untouched.
        assert!(state.refs.contains_key(&RefKey::new("test/db", "main")));
    }

    #[test]
    fn drop_branch_errors_when_branch_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            Command::DropBranch {
                ledger_id: "missing".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            1,
        );
        assert_eq!(
            resp,
            Response::LedgerNotFound {
                ledger_id: "missing:main".into()
            }
        );
    }

    #[test]
    fn drop_branch_returns_none_parent_for_root() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        // `main` was added via CreateLedger + AdvanceRef — no
        // recorded parent.
        let resp = apply(
            &mut state,
            Command::DropBranch {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                applied_at_millis: 0,
            },
            2,
        );
        assert_eq!(
            resp,
            Response::BranchDropped {
                ledger_id: "test/db:main".into(),
                parent_branches: None,
                released_envelopes: Vec::new(),
            }
        );
        // Last branch on the ledger — LedgerRecord drops too.
        assert!(!state.ledgers.contains_key("test/db"));
    }

    #[test]
    fn purge_decrements_parent_counter_when_branch_has_a_source() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        apply(
            &mut state,
            Command::PurgeBranch {
                ledger_id: "test/db".into(),
                branch: "feature".into(),
                applied_at_millis: 0,
            },
            3,
        );
        let main = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(main.branches, 0);
    }

    #[test]
    fn reset_head_rewrites_branch_state_from_snapshot() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(5), 10);
        apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);

        let resp = apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: Some(cid(0)),
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            4,
        );
        assert_eq!(
            resp,
            Response::HeadReset {
                ledger_id: "test/db:main".into(),
                released_envelopes: Vec::new(),
            }
        );
        let entry = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(entry.head, cid(0));
        assert_eq!(entry.t, 0);
        assert_eq!(entry.index, None);
    }

    #[test]
    fn reset_head_to_unborn_removes_the_ref_entry() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: None,
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            2,
        );
        assert!(!state.refs.contains_key(&RefKey::new("test/db", "main")));
        // The LedgerRecord still has the branch registered, so it's
        // considered unborn — lookup still surfaces it.
        let ledger = state.ledgers.get("test/db").unwrap();
        assert!(ledger.branches.contains(&"main".to_string()));
    }

    #[test]
    fn reset_head_returns_not_found_for_unknown_branch() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "missing".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: Some(cid(0)),
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            1,
        );
        assert_eq!(
            resp,
            Response::LedgerNotFound {
                ledger_id: "missing:main".into()
            }
        );
    }

    /// A ledger created under a name a dropped ledger held does not answer a
    /// retry with the dropped one's receipt; a restore of the dropped ledger
    /// is the same ledger, and keeps it.
    #[test]
    fn a_new_ledger_under_a_name_forgets_the_dropped_ones_idempotency() {
        let cached = IdempotencyCacheKey::new(
            "mydb:main",
            IdempotencyKey::new("k1").expect("test key fits cap"),
        );
        let receipt = ApplyOutcome::Applied(ApplyRecord {
            request_cid: cid(7),
            body_cid: cid(7),
            body_kind: BodyKind::JsonLdInsert,
            recorded_at_millis: 2_000,
            head: cid(2),
            t: 5,
            recorded_index: 3,
            tally: None,
            flake_count: 0,
        });
        let dropped = "01JB8ZK4X5Y6Z7A8B9C0D1E2F3";
        let insert = |state: &mut NameServiceState, instance: &str| {
            state.bindings.insert(
                "mydb".into(),
                VersionedJson {
                    version: 1,
                    json: Some(format!(r#"{{"instance":"{instance}"}}"#)),
                },
            );
            apply(
                state,
                Command::InsertBranchRecord(FencedBranchRecord {
                    key: RefKey::new("mydb", "main"),
                    fence: Some(7),
                    frozen: false,
                    retracted: false,
                    head: None,
                    index: None,
                    source_branch: None,
                    branches: 0,
                    applied_at_millis: 0,
                }),
                9,
            )
        };
        let with_entries = || {
            let mut state = NameServiceState::new();
            state.idempotency.insert(cached.clone(), receipt.clone());
            state.dropped.insert(
                dropped.into(),
                VersionedJson {
                    version: 2,
                    json: Some("{}".into()),
                },
            );
            state
        };

        let mut created = with_entries();
        assert_eq!(
            insert(&mut created, "01JB8ZK4X5Y6Z7A8B9C0D1E2F4"),
            Response::BranchRecordInserted
        );
        assert!(created.idempotency.is_empty());

        let mut restored = with_entries();
        assert_eq!(
            insert(&mut restored, dropped),
            Response::BranchRecordInserted
        );
        assert!(restored.idempotency.contains_key(&cached));
    }

    #[test]
    fn release_content_is_a_noop_at_state_machine_level() {
        let mut state = NameServiceState::new();
        let resp = apply(&mut state, Command::ReleaseContent { id: cid(0) }, 1);
        assert_eq!(resp, Response::NoOp);
        assert!(state.refs.is_empty());
        assert!(state.ledgers.is_empty());
    }

    #[test]
    fn snapshot_round_trip_preserves_state() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 1);
        seed_head(&mut state, "test/db", "feature", cid(2), 5);
        // Seed an idempotency entry too so the snapshot covers that
        // dimension of the state shape.
        state.idempotency.insert(
            IdempotencyCacheKey::new(
                "test/db",
                IdempotencyKey::new("k1").expect("test key fits cap"),
            ),
            ApplyOutcome::Applied(ApplyRecord {
                request_cid: cid(7),
                body_cid: cid(7),
                body_kind: BodyKind::JsonLdInsert,
                recorded_at_millis: 2_000,
                head: cid(2),
                t: 5,
                recorded_index: 3,
                tally: None,
                flake_count: 0,
            }),
        );
        apply(
            &mut state,
            Command::RetractLedger {
                ledger_id: "test/db".into(),
                branch: "feature".into(),
                applied_at_millis: 0,
            },
            4,
        );

        let bytes = state.to_snapshot().unwrap();
        let restored = NameServiceState::from_snapshot(&bytes).unwrap();
        assert_eq!(state, restored);
    }

    /// A snapshot an earlier release took, before name bindings were
    /// appended to the state, still restores: deployed clusters hold
    /// bare-postcard snapshots in that layout.
    #[test]
    fn pre_binding_snapshot_restores() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 1);
        let v1 = NameServiceStateV1 {
            refs: state.refs.clone(),
            ledgers: state.ledgers.clone(),
            retracted: state.retracted.clone(),
            idempotency: state.idempotency.clone(),
            queues: state.queues.clone(),
            next_queue_id: state.next_queue_id,
            recently_cleared: state.recently_cleared.clone(),
            evicted_idempotency_count: state.evicted_idempotency_count,
            queue_config: state.queue_config,
            status: state.status.clone(),
            config: state.config.clone(),
            graph_sources: state.graph_sources.clone(),
            worker_eligible_voters: state.worker_eligible_voters.clone(),
            configured_voters: state.configured_voters.clone(),
        };
        let bytes = postcard::to_allocvec(&v1).unwrap();
        assert_eq!(NameServiceState::from_snapshot(&bytes).unwrap(), state);

        // And a snapshot in the current layout is not mistaken for the old
        // one once it holds lifecycle state.
        apply(
            &mut state,
            Command::CasBinding {
                name: "test/db".into(),
                expected: None,
                json: Some("{}".into()),
            },
            5,
        );
        let restored = NameServiceState::from_snapshot(&state.to_snapshot().unwrap()).unwrap();
        assert_eq!(restored.bindings.len(), 1);
    }

    /// A snapshot taken before restores still restores, and a release
    /// from before restores reads a snapshot taken after: it ignores the
    /// restore state at the tail, which no group it runs in ever holds.
    #[test]
    fn snapshots_decode_across_the_restore_state() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 1);
        state.index_seqs.insert(RefKey::new("test/db", "main"), 3);
        state.membership_index = 2;

        let before = state.to_v2_snapshot();
        assert!(
            postcard::from_bytes::<NameServiceState>(&before).is_err(),
            "the current layout cannot read it alone"
        );
        assert_eq!(NameServiceState::from_snapshot(&before).unwrap(), state);

        let after = state.to_snapshot().unwrap();
        let read_by_earlier: NameServiceState = postcard::from_bytes::<NameServiceStateV2>(&after)
            .expect("an earlier release decodes it")
            .into();
        assert_eq!(read_by_earlier, state);
    }

    /// Eviction removes the same answers on every replica even when a
    /// restore leaves answers tied on time and recorded index: replicas hold
    /// the same answers in different map orders, and the batch cap cuts
    /// through the tie.
    #[test]
    fn eviction_agrees_across_replicas_on_tied_answers() {
        let answer = |seed: u8| {
            ApplyOutcome::Applied(ApplyRecord {
                request_cid: cid(seed),
                body_cid: cid(seed),
                body_kind: BodyKind::JsonLdInsert,
                recorded_at_millis: 1_000,
                head: cid(seed),
                t: 1,
                recorded_index: 5,
                tally: None,
                flake_count: 0,
            })
        };
        let answers: Vec<(IdempotencyCacheKey, ApplyOutcome)> = (0..EVICT_BATCH_SIZE * 2)
            .map(|n| {
                (
                    IdempotencyCacheKey::new(
                        "test/db:main",
                        IdempotencyKey::new(format!("k{n}")).unwrap(),
                    ),
                    answer((n % 251) as u8),
                )
            })
            .collect();
        let replica = |order: &mut dyn Iterator<Item = (IdempotencyCacheKey, ApplyOutcome)>| {
            let mut state = NameServiceState::new();
            state.idempotency = order.collect();
            apply(
                &mut state,
                Command::EvictIdempotency {
                    cutoff_millis: 2_000,
                    marker_cutoff_millis: 0,
                },
                9,
            );
            let mut kept: Vec<String> = state
                .idempotency
                .keys()
                .map(|k| k.key.as_str().to_string())
                .collect();
            kept.sort();
            kept
        };
        let first = replica(&mut answers.clone().into_iter());
        let second = replica(&mut answers.into_iter().rev());
        assert_eq!(first.len(), EVICT_BATCH_SIZE);
        assert_eq!(first, second);
    }

    /// Reasoning-indexes documents survive a snapshot.
    #[test]
    fn snapshots_keep_reasoning_indexes() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 1);
        let response = apply(
            &mut state,
            Command::PushReasoningIndexes {
                ledger_id: "test/db:main".into(),
                expected_v: 0,
                new: StoredReasoningIndexes {
                    v: 1,
                    json: "{\"v\":1}".into(),
                },
            },
            7,
        );
        assert_eq!(response, Response::ReasoningIndexesUpdated);
        let bytes = state.to_snapshot().unwrap();
        let restored = NameServiceState::from_snapshot(&bytes).unwrap();
        assert_eq!(restored.reasoning_indexes.len(), 1);
        // A damaged one is refused.
        assert!(NameServiceState::from_snapshot(&bytes[..bytes.len() - 1]).is_err());
    }

    // -------------------------------------------------------------
    // AdvanceIndexHead — apply path
    // -------------------------------------------------------------

    fn advance_index(ledger_id: &str, branch: &str, head: ContentId, t: i64) -> Command {
        Command::AdvanceIndexHead(NewIndexHead {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            new_index_head: head,
            t,
            applied_at_millis: 3_000,
        })
    }

    /// Set up a ledger with `main` at commit_t=10 — the baseline for
    /// the index tests below.
    fn ledger_with_commit_at_t10() -> NameServiceState {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(1), 10);
        state
    }

    fn ref_entry<'a>(state: &'a NameServiceState, ledger: &str, branch: &str) -> &'a RefEntry {
        state
            .refs
            .get(&RefKey::new(ledger, branch))
            .expect("ref present")
    }

    /// Every member derives a branch's index head revision from the log:
    /// two restored from snapshots without revisions, taken either side of
    /// a publication, agree once they replay to the same entry. A reset to
    /// an unborn branch is a change too, so the revision keeps rising.
    #[test]
    fn index_head_revisions_agree_across_restores() {
        let key = RefKey::new("test/db", "main");
        let mut early = ledger_with_commit_at_t10();
        let mut late = early.clone();
        apply(&mut late, advance_index("test/db", "main", cid(42), 10), 5);
        late.index_seqs.clear();
        apply(&mut early, advance_index("test/db", "main", cid(42), 10), 5);
        for state in [&mut early, &mut late] {
            let rewrite = Command::RewriteIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(43),
                t: 10,
                applied_at_millis: 3_000,
            });
            apply(state, rewrite, 9);
        }
        assert_eq!(early.index_seqs.get(&key), Some(&9));
        assert_eq!(late.index_seqs, early.index_seqs);

        let reset = Command::ResetHead {
            ledger_id: "test/db".into(),
            branch: "main".into(),
            snapshot: ResetHeadSnapshot {
                commit_head_id: None,
                commit_t: 0,
                index_head_id: None,
                index_t: 0,
            },
            applied_at_millis: 4_000,
        };
        apply(&mut early, reset, 11);
        assert!(!early.refs.contains_key(&key), "an unborn branch");
        assert_eq!(early.index_seqs.get(&key), Some(&11));
        seed_head(&mut early, "test/db", "main", cid(1), 10);
        apply(
            &mut early,
            advance_index("test/db", "main", cid(44), 10),
            12,
        );
        assert_eq!(early.index_seqs.get(&key), Some(&12));
    }

    /// A dropped branch takes its index head revision with it, so no
    /// snapshot keeps an entry for a branch that is gone.
    #[test]
    fn a_dropped_branch_forgets_its_index_head_revision() {
        let mut state = ledger_with_commit_at_t10();
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        seed_head(&mut state, "test/db", "feature", cid(1), 10);
        apply(
            &mut state,
            advance_index("test/db", "feature", cid(42), 10),
            4,
        );
        let key = RefKey::new("test/db", "feature");
        assert_eq!(state.index_seqs.get(&key), Some(&4));
        apply(
            &mut state,
            Command::DropBranch {
                ledger_id: "test/db".into(),
                branch: "feature".into(),
                applied_at_millis: 0,
            },
            5,
        );
        assert!(!state.refs.contains_key(&key));
        assert!(!state.index_seqs.contains_key(&key));
    }

    #[test]
    fn advance_index_head_writes_into_existing_ref() {
        let mut state = ledger_with_commit_at_t10();
        let resp = apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);

        assert_eq!(
            resp,
            Response::IndexAdvanced {
                index_t: 10,
                index_head: cid(42),
            }
        );
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(42),
                t: 10
            })
        );
        // Commit head untouched.
        assert_eq!(entry.head, cid(1));
        assert_eq!(entry.t, 10);
    }

    #[test]
    fn advance_index_head_is_strictly_monotonic() {
        let mut state = ledger_with_commit_at_t10();
        apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);

        // Re-proposing the same t is stale (not advanced again).
        let resp = apply(&mut state, advance_index("test/db", "main", cid(43), 10), 4);
        assert_eq!(resp, Response::IndexStale { current_t: 10 });

        // Lower t is also stale.
        let resp = apply(&mut state, advance_index("test/db", "main", cid(44), 5), 5);
        assert_eq!(resp, Response::IndexStale { current_t: 10 });

        // State unchanged after the failed advances.
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(42),
                t: 10
            })
        );
    }

    #[test]
    fn advance_index_head_rejects_index_t_beyond_commit_t() {
        let mut state = ledger_with_commit_at_t10();
        // Branch is at commit_t=10; proposing index over t=15 means
        // the indexer's claim to have indexed commits 11..=15 has
        // no commits to back it on this node's state.
        let resp = apply(&mut state, advance_index("test/db", "main", cid(99), 15), 3);
        assert_eq!(
            resp,
            Response::IndexAhead {
                commit_t: 10,
                proposed_t: 15,
            }
        );
        // No write happened.
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(entry.index, None);
    }

    #[test]
    fn advance_index_head_rejects_when_ledger_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(&mut state, advance_index("nope/db", "main", cid(7), 1), 1);
        assert_eq!(
            resp,
            Response::LedgerNotFound {
                ledger_id: "nope/db".into()
            }
        );
    }

    #[test]
    fn advance_index_head_rejects_when_branch_has_no_ref() {
        // Ledger exists (its `main` ref was created), but `dev` has
        // never been touched — there's nothing to index there.
        let mut state = ledger_with_commit_at_t10();
        let resp = apply(&mut state, advance_index("test/db", "dev", cid(7), 1), 3);
        assert_eq!(
            resp,
            Response::LedgerNotFound {
                ledger_id: "test/db".into()
            }
        );
    }

    #[test]
    fn advance_ref_carries_index_head_forward_across_commits() {
        // Publish an index at t=10, then advance commit to t=20. The
        // index head should travel with the ref entry: the next
        // commit doesn't index itself, but it shouldn't lose the
        // pointer to the latest index either.
        let mut state = ledger_with_commit_at_t10();
        apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);
        seed_head(&mut state, "test/db", "main", cid(2), 20);

        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(entry.head, cid(2));
        assert_eq!(entry.t, 20);
        // Index still points at the t=10 root.
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(42),
                t: 10
            })
        );
    }

    // -------------------------------------------------------------
    // RewriteIndexHead — apply path
    // -------------------------------------------------------------

    fn rewrite_index(ledger_id: &str, branch: &str, head: ContentId, t: i64) -> Command {
        Command::RewriteIndexHead(NewIndexHead {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            new_index_head: head,
            t,
            applied_at_millis: 3_000,
        })
    }

    #[test]
    fn rewrite_index_head_accepts_same_t_with_new_root() {
        let mut state = ledger_with_commit_at_t10();
        apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);

        // Same t, different root — strict advance would reject, rewrite lands.
        let resp = apply(&mut state, rewrite_index("test/db", "main", cid(43), 10), 4);
        assert_eq!(
            resp,
            Response::IndexAdvanced {
                index_t: 10,
                index_head: cid(43),
            }
        );
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(43),
                t: 10
            })
        );
    }

    #[test]
    fn rewrite_index_head_still_rejects_lower_t() {
        let mut state = ledger_with_commit_at_t10();
        apply(&mut state, advance_index("test/db", "main", cid(42), 10), 3);

        let resp = apply(&mut state, rewrite_index("test/db", "main", cid(44), 5), 4);
        assert_eq!(resp, Response::IndexStale { current_t: 10 });
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(42),
                t: 10
            })
        );
    }

    #[test]
    fn rewrite_index_head_rejects_index_t_beyond_commit_t() {
        let mut state = ledger_with_commit_at_t10();
        let resp = apply(&mut state, rewrite_index("test/db", "main", cid(99), 15), 3);
        assert_eq!(
            resp,
            Response::IndexAhead {
                commit_t: 10,
                proposed_t: 15,
            }
        );
        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(entry.index, None);
    }

    #[test]
    fn rewrite_index_head_rejects_when_ledger_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(&mut state, rewrite_index("missing", "main", cid(99), 1), 1);
        assert!(matches!(resp, Response::LedgerNotFound { .. }));
    }

    // ====================================================================
    // EnqueueCommand
    // ====================================================================

    fn enqueue(
        ledger_id: &str,
        branch: &str,
        body_seed: u8,
        idempotency: Option<IdempotencyCacheKey>,
    ) -> Command {
        Command::EnqueueCommand(QueueSubmission {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            idempotency,
            request_cid: cid(body_seed),
            body_cid: cid(body_seed),
            body_kind: BodyKind::JsonLdInsert,
            applied_at_millis: 1_000,
        })
    }

    fn body_kid(key: &str) -> IdempotencyCacheKey {
        IdempotencyCacheKey::new(
            "test/db:main",
            IdempotencyKey::new(key).expect("test key fits cap"),
        )
    }

    #[test]
    fn enqueue_appends_entry_and_returns_queue_id() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let resp = apply(&mut state, enqueue("test/db", "main", 7, None), 1);
        let queue_id = match resp {
            Response::Enqueued {
                ledger_id,
                queue_id,
            } => {
                assert_eq!(ledger_id, "test/db:main");
                queue_id
            }
            other => panic!("expected Enqueued, got {other:?}"),
        };
        let key = RefKey::new("test/db", "main");
        assert_eq!(state.queues.get(&key).unwrap().len(), 1);
        let front = state.queues.get(&key).unwrap().front().unwrap();
        assert_eq!(front.queue_id, queue_id);
        assert_eq!(front.request_cid, cid(7));
        assert_eq!(state.next_queue_id, queue_id + 1);
    }

    #[test]
    fn enqueue_idempotency_hit_short_circuits_on_cached_success() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let key = body_kid("k1");
        // Pre-populate a cached success record with request_cid set.
        state.idempotency.insert(
            key.clone(),
            ApplyOutcome::Applied(ApplyRecord {
                request_cid: cid(7),
                body_cid: cid(7),
                body_kind: BodyKind::JsonLdInsert,
                recorded_at_millis: 500,
                head: cid(42),
                t: 5,
                recorded_index: 9,
                tally: None,
                flake_count: 0,
            }),
        );
        let resp = apply(
            &mut state,
            enqueue("test/db", "main", 7, Some(key.clone())),
            10,
        );
        match resp {
            Response::IdempotencyHit { record } => {
                assert_eq!(record.head, cid(42));
                assert_eq!(record.t, 5);
            }
            other => panic!("expected IdempotencyHit, got {other:?}"),
        }
        // Nothing appended.
        assert!(state.queues.is_empty());
    }

    #[test]
    fn enqueue_body_hash_mismatch_on_same_key_different_body() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let key = body_kid("k1");
        state.idempotency.insert(
            key.clone(),
            ApplyOutcome::Applied(ApplyRecord {
                request_cid: cid(7),
                body_cid: cid(7),
                body_kind: BodyKind::JsonLdInsert,
                recorded_at_millis: 500,
                head: cid(42),
                t: 5,
                recorded_index: 9,
                tally: None,
                flake_count: 0,
            }),
        );
        let resp = apply(
            &mut state,
            enqueue(
                "test/db",
                "main",
                8, // different body
                Some(key),
            ),
            10,
        );
        assert_eq!(resp, Response::BodyHashMismatch);
    }

    #[test]
    fn enqueue_in_flight_when_key_already_queued() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let key = body_kid("k1");
        let first = apply(
            &mut state,
            enqueue("test/db", "main", 7, Some(key.clone())),
            1,
        );
        let queue_id = match first {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("first enqueue not Enqueued: {other:?}"),
        };
        let second = apply(&mut state, enqueue("test/db", "main", 7, Some(key)), 2);
        match second {
            Response::InFlight {
                queue_id: q,
                ledger_id,
            } => {
                assert_eq!(q, queue_id);
                assert_eq!(ledger_id, "test/db:main");
            }
            other => panic!("expected InFlight, got {other:?}"),
        }
        // Still only one entry in the queue.
        let key = RefKey::new("test/db", "main");
        assert_eq!(state.queues.get(&key).unwrap().len(), 1);
    }

    #[test]
    fn enqueue_returns_queue_full_per_branch_when_cap_reached() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        state.queue_config = QueueConfig {
            per_branch_cap: 2,
            global_cap: 100,
        };
        apply(&mut state, enqueue("test/db", "main", 1, None), 1);
        apply(&mut state, enqueue("test/db", "main", 2, None), 2);
        let resp = apply(&mut state, enqueue("test/db", "main", 3, None), 3);
        match resp {
            Response::QueueFull {
                cap,
                scope: QueueFullScope::PerBranch,
                ..
            } => assert_eq!(cap, 2),
            other => panic!("expected per-branch QueueFull, got {other:?}"),
        }
    }

    #[test]
    fn enqueue_returns_queue_full_global_when_summed_cap_reached() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("a/db"), 0);
        apply(&mut state, create_ledger("b/db"), 0);
        apply(&mut state, create_ledger("c/db"), 0);
        state.queue_config = QueueConfig {
            per_branch_cap: 10,
            global_cap: 2,
        };
        apply(&mut state, enqueue("a/db", "main", 1, None), 1);
        apply(&mut state, enqueue("b/db", "main", 2, None), 2);
        let resp = apply(&mut state, enqueue("c/db", "main", 3, None), 3);
        match resp {
            Response::QueueFull {
                scope: QueueFullScope::Global,
                ..
            } => {}
            other => panic!("expected global QueueFull, got {other:?}"),
        }
    }

    // ====================================================================
    // ApplyHead
    // ====================================================================

    fn apply_head_cmd(
        ledger_id: &str,
        branch: &str,
        queue_id: u64,
        commit: ContentId,
        t: i64,
    ) -> Command {
        Command::ApplyHead(StagedHead {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            queue_id,
            commit_id: commit,
            commit_t: t,
            applied_at_millis: 2_000,
            tally: None,
            flake_count: 0,
        })
    }

    #[test]
    fn apply_head_advances_ref_and_caches_idempotency() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let key = body_kid("k1");
        let enq = apply(
            &mut state,
            enqueue("test/db", "main", 7, Some(key.clone())),
            2,
        );
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };

        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", queue_id, cid(42), 10),
            3,
        );
        match resp {
            Response::HeadApplied {
                ledger_id,
                commit_id,
                commit_t,
                released_envelope,
            } => {
                assert_eq!(ledger_id, "test/db:main");
                assert_eq!(commit_id, cid(42));
                assert_eq!(commit_t, 10);
                // Keyed entry: the envelope is retained by the
                // idempotency record, released at eviction — not now.
                assert_eq!(released_envelope, None);
            }
            other => panic!("expected HeadApplied, got {other:?}"),
        }

        // Queue front popped.
        let ref_key = RefKey::new("test/db", "main");
        assert!(state
            .queues
            .get(&ref_key)
            .map(VecDeque::is_empty)
            .unwrap_or(true));

        // RefEntry advanced.
        let entry = state.refs.get(&ref_key).expect("ref present");
        assert_eq!(entry.head, cid(42));
        assert_eq!(entry.t, 10);
        assert_eq!(entry.last_advanced_index, 3);

        // Self-healing branch registration.
        let ledger = state.ledgers.get("test/db").unwrap();
        assert!(ledger.branches.contains(&"main".to_string()));

        // Idempotency cached with request_cid set (the new queue path).
        let record = match state.idempotency.get(&key).expect("idempotency cached") {
            ApplyOutcome::Applied(r) => r,
            ApplyOutcome::Failed(_) => panic!("expected Applied outcome"),
        };
        assert_eq!(record.request_cid, cid(7));
        assert_eq!(record.head, cid(42));
    }

    /// A branch created before its source had a commit keeps its source and
    /// child count, held for it while it was unborn, across its first
    /// queued commit.
    #[test]
    fn apply_head_keeps_an_unborn_branchs_lineage() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let inserted = apply(
            &mut state,
            Command::InsertBranchRecord(FencedBranchRecord {
                key: RefKey::new("test/db", "dev"),
                fence: Some(7),
                frozen: false,
                retracted: false,
                head: None,
                index: None,
                source_branch: Some("main".into()),
                branches: 1,
                applied_at_millis: 0,
            }),
            2,
        );
        assert!(
            matches!(inserted, Response::BranchRecordInserted),
            "{inserted:?}"
        );
        let queue_id = match apply(&mut state, enqueue("test/db", "dev", 7, None), 3) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        let applied = apply(
            &mut state,
            apply_head_cmd("test/db", "dev", queue_id, cid(42), 1),
            4,
        );
        assert!(
            matches!(applied, Response::HeadApplied { .. }),
            "{applied:?}"
        );

        let entry = state
            .refs
            .get(&RefKey::new("test/db", "dev"))
            .expect("born");
        assert_eq!(entry.source_branch.as_deref(), Some("main"));
        assert_eq!(entry.branches, 1);
    }

    #[test]
    fn apply_head_drops_queue_when_drained_empty() {
        // Draining the last entry removes the queue from the map
        // (not just leaves an empty VecDeque), so `state.queues`
        // tracks live branches only.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let enq = apply(&mut state, enqueue("test/db", "main", 7, None), 2);
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        let ref_key = RefKey::new("test/db", "main");
        assert!(state.queues.contains_key(&ref_key));

        apply(
            &mut state,
            apply_head_cmd("test/db", "main", queue_id, cid(42), 10),
            3,
        );
        // Queue fully drained → entry gone from the map, not an
        // empty VecDeque left behind.
        assert!(
            !state.queues.contains_key(&ref_key),
            "drained queue should be removed from state.queues"
        );

        // A fresh submission re-creates it.
        apply(&mut state, enqueue("test/db", "main", 8, None), 4);
        assert!(state.queues.contains_key(&ref_key));
    }

    #[test]
    fn apply_head_carries_index_forward_across_queue_commits() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        // Establish an index head via the existing advance_index path.
        apply(&mut state, advance_index("test/db", "main", cid(42), 0), 2);

        // Enqueue + apply via the queue path. The index should
        // carry forward to the new RefEntry.
        let enq = apply(&mut state, enqueue("test/db", "main", 7, None), 3);
        let qid = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid, cid(99), 20),
            4,
        );

        let entry = ref_entry(&state, "test/db", "main");
        assert_eq!(entry.head, cid(99));
        assert_eq!(entry.t, 20);
        assert_eq!(
            entry.index,
            Some(IndexState {
                head: cid(42),
                t: 0,
            })
        );
    }

    #[test]
    fn apply_head_refuses_commit_t_not_strictly_greater_than_current_head() {
        // A worker whose local Fluree handle lags the replicated
        // `state.refs` stages on an older base and produces a
        // `commit_t` at or below the published head's `t`. Without
        // the monotonicity guard, the apply would overwrite the
        // head with a non-descendant commit and regress `t`. The
        // guard refuses with `HeadNotMonotonic`, leaves the head
        // intact, and pushes the popped queue entry back so the
        // worker can retry once its local view catches up.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let enq = apply(&mut state, enqueue("test/db", "main", 7, None), 2);
        let qid1 = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        // First apply succeeds and lifts the head to t=15.
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid1, cid(15), 15),
            3,
        );
        assert!(matches!(resp, Response::HeadApplied { commit_t: 15, .. }));

        // Enqueue a second entry, then attempt to apply it with a
        // stale-base commit_t (would-be commit_t = 11, below the
        // current head's t=15).
        let enq2 = apply(&mut state, enqueue("test/db", "main", 8, None), 4);
        let qid2 = match enq2 {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid2, cid(11), 11),
            5,
        );
        match resp {
            Response::QueueDesync {
                reason:
                    DesyncReason::HeadNotMonotonic {
                        current_t,
                        proposed_t,
                    },
                ..
            } => {
                assert_eq!(current_t, 15);
                assert_eq!(proposed_t, 11);
            }
            other => panic!("expected HeadNotMonotonic, got {other:?}"),
        }

        // Head unchanged.
        let ref_key = RefKey::new("test/db", "main");
        let entry = state.refs.get(&ref_key).expect("ref still present");
        assert_eq!(entry.head, cid(15));
        assert_eq!(entry.t, 15);
        // Queue entry pushed back so the worker can retry.
        let queue = state.queues.get(&ref_key).expect("queue present");
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.front().unwrap().queue_id, qid2);
    }

    #[test]
    fn apply_head_refuses_commit_t_equal_to_current_head() {
        // Strict monotonicity — equality is also a refusal,
        // matching the `RefKind::CommitHead` rule on the explicit
        // CAS path (state_machine.rs apply_cas_ref).
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let qid1 = match apply(&mut state, enqueue("test/db", "main", 7, None), 2) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid1, cid(20), 20),
            3,
        );

        let qid2 = match apply(&mut state, enqueue("test/db", "main", 8, None), 4) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid2, cid(21), 20),
            5,
        );
        assert!(matches!(
            resp,
            Response::QueueDesync {
                reason: DesyncReason::HeadNotMonotonic {
                    current_t: 20,
                    proposed_t: 20
                },
                ..
            }
        ));
    }

    #[test]
    fn apply_head_completes_a_no_op_republish_of_the_current_head() {
        // The commit worker's no-change arm completes a zero-change
        // transaction by republishing the branch's CURRENT head
        // unchanged. Equal `t` + equal commit id is that completion,
        // not a stale writer: the entry must be consumed and the ref
        // left untouched. Refusing it (as the monotonic guard once
        // did) pushed the entry back and stranded the submission in a
        // re-stage → reject loop — a no-op can only ever reproduce
        // the same unchanged head.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let qid1 = match apply(&mut state, enqueue("test/db", "main", 7, None), 2) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid1, cid(20), 20),
            3,
        );

        let key = body_kid("noop");
        let qid2 = match apply(
            &mut state,
            enqueue("test/db", "main", 8, Some(key.clone())),
            4,
        ) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        // Same commit id AND same t as the current head: the no-op
        // completion.
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", qid2, cid(20), 20),
            5,
        );
        match resp {
            Response::HeadApplied {
                commit_id,
                commit_t,
                ..
            } => {
                assert_eq!(commit_id, cid(20));
                assert_eq!(commit_t, 20);
            }
            other => panic!("expected HeadApplied, got {other:?}"),
        }

        // Entry consumed — the queue drained (and was dropped empty).
        let ref_key = RefKey::new("test/db", "main");
        assert!(state
            .queues
            .get(&ref_key)
            .map(VecDeque::is_empty)
            .unwrap_or(true));

        // Ref untouched: same head, same t, and the advance stamp
        // still points at the REAL advance (log index 3), not the
        // no-op's apply.
        let entry = state.refs.get(&ref_key).expect("ref present");
        assert_eq!(entry.head, cid(20));
        assert_eq!(entry.t, 20);
        assert_eq!(entry.last_advanced_index, 3);

        // The keyed no-op is idempotency-cached like any completion,
        // so a retry of the same submission dedups instead of
        // re-queueing.
        assert!(matches!(
            state.idempotency.get(&key),
            Some(ApplyOutcome::Applied(_))
        ));
    }

    fn complete_no_op_cmd(ledger_id: &str, branch: &str, queue_id: u64) -> Command {
        Command::CompleteNoOp(NoOpCompletion {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            queue_id,
            applied_at_millis: 1_000,
            tally: None,
        })
    }

    #[test]
    fn a_no_op_on_a_branch_with_no_head_completes_and_leaves_it_without_one() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let key = body_kid("noop");
        let qid = match apply(
            &mut state,
            enqueue("test/db", "main", 8, Some(key.clone())),
            2,
        ) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        let no_op_id = fluree_db_transact::CommitReceipt::no_op_commit_id();
        match apply(&mut state, complete_no_op_cmd("test/db", "main", qid), 3) {
            Response::HeadApplied {
                commit_id,
                commit_t,
                released_envelope,
                ..
            } => {
                assert_eq!(commit_id, no_op_id);
                assert_eq!(commit_t, 0);
                assert_eq!(released_envelope, None, "the record keeps the envelope");
            }
            other => panic!("expected HeadApplied, got {other:?}"),
        }

        let ref_key = RefKey::new("test/db", "main");
        assert!(state.queues.get(&ref_key).is_none_or(VecDeque::is_empty));
        assert!(!state.refs.contains_key(&ref_key), "still no head");
        match state.idempotency.get(&key) {
            Some(ApplyOutcome::Applied(record)) => {
                assert_eq!(record.head, no_op_id);
                assert_eq!(record.t, 0);
                assert_eq!(record.flake_count, 0);
            }
            other => panic!("expected a recorded no-op, got {other:?}"),
        }
        assert!(matches!(
            apply(&mut state, enqueue("test/db", "main", 8, Some(key)), 4),
            Response::IdempotencyHit { .. }
        ));

        // The branch's first commit still lands after it.
        let qid = match apply(&mut state, enqueue("test/db", "main", 9, None), 5) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        assert!(matches!(
            apply(
                &mut state,
                apply_head_cmd("test/db", "main", qid, cid(20), 1),
                6
            ),
            Response::HeadApplied { commit_t: 1, .. }
        ));
        assert_eq!(state.refs.get(&ref_key).map(|r| r.t), Some(1));
    }

    #[test]
    fn a_no_op_staged_without_a_head_goes_back_once_the_branch_has_one() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let first = match apply(&mut state, enqueue("test/db", "main", 7, None), 2) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        apply(
            &mut state,
            apply_head_cmd("test/db", "main", first, cid(20), 1),
            3,
        );
        let key = body_kid("noop");
        let qid = match apply(
            &mut state,
            enqueue("test/db", "main", 8, Some(key.clone())),
            4,
        ) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        match apply(&mut state, complete_no_op_cmd("test/db", "main", qid), 5) {
            Response::QueueDesync {
                reason:
                    DesyncReason::HeadNotMonotonic {
                        current_t: 1,
                        proposed_t: 0,
                    },
                ..
            } => {}
            other => panic!("expected HeadNotMonotonic, got {other:?}"),
        }
        let ref_key = RefKey::new("test/db", "main");
        let front = state.queues.get(&ref_key).and_then(|q| q.front());
        assert_eq!(front.map(|e| e.queue_id), Some(qid), "back at the front");
        assert!(!state.idempotency.contains_key(&key));
        assert_eq!(
            state.refs.get(&ref_key).map(|r| r.head.clone()),
            Some(cid(20))
        );
    }

    #[test]
    fn a_keyless_no_op_without_a_head_releases_its_envelope() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let qid = match apply(&mut state, enqueue("test/db", "main", 8, None), 2) {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        assert!(matches!(
            apply(&mut state, complete_no_op_cmd("test/db", "main", qid), 3),
            Response::HeadApplied { released_envelope: Some(released), .. } if released == cid(8)
        ));
    }

    /// Log entries and recorded outcomes are positional: these can only be
    /// appended.
    #[test]
    fn the_no_op_completion_and_the_novelty_reason_are_appended() {
        let complete = complete_no_op_cmd("test/db", "main", 1);
        assert_eq!(postcard::to_allocvec(&complete).unwrap()[0], 36);
        let reason = PoisonReason::NoveltyDeltaTooLarge {
            error: String::new(),
        };
        assert_eq!(postcard::to_allocvec(&reason).unwrap(), vec![6, 0]);
    }

    #[test]
    fn apply_head_wrong_front_when_queue_id_mismatches() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        // Worker proposes ApplyHead with the wrong queue_id (off by one).
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", 9_999, cid(42), 10),
            3,
        );
        match resp {
            Response::QueueDesync {
                reason: DesyncReason::WrongFront { actual_queue_id },
                ..
            } => assert_eq!(actual_queue_id, 0),
            other => panic!("expected WrongFront, got {other:?}"),
        }
        // Front still in place.
        let ref_key = RefKey::new("test/db", "main");
        assert_eq!(state.queues.get(&ref_key).unwrap().len(), 1);
        // No RefEntry advance.
        assert!(!state.refs.contains_key(&ref_key));
    }

    #[test]
    fn apply_head_queue_cleared_when_admin_preempted() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        // Simulate an admin command (e.g. DropBranch) clearing the
        // queue and recording a `recently_cleared` marker. This
        // mirrors what Task #74's admin-side change will do.
        let ref_key = RefKey::new("test/db", "main");
        state.queues.remove(&ref_key);
        state.recently_cleared.insert(
            ref_key.clone(),
            ClearMarker {
                reason: ClearReason::BranchDropped,
                applied_at_millis: 0,
            },
        );

        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", 0, cid(42), 10),
            3,
        );
        match resp {
            Response::QueueDesync {
                reason:
                    DesyncReason::QueueCleared {
                        reason: ClearReason::BranchDropped,
                    },
                ..
            } => {}
            other => panic!("expected QueueCleared(BranchDropped), got {other:?}"),
        }
        // Marker is one-shot.
        assert!(!state.recently_cleared.contains_key(&ref_key));
    }

    #[test]
    fn apply_head_invariant_violated_when_queue_empty_without_marker() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        // No EnqueueCommand, no recently_cleared marker — should
        // never happen in real flow.
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", 0, cid(42), 10),
            2,
        );
        assert!(matches!(
            resp,
            Response::QueueDesync {
                reason: DesyncReason::InvariantViolated { .. },
                ..
            }
        ));
    }

    // ====================================================================
    // PoisonQueueEntry
    // ====================================================================

    fn poison_cmd(ledger_id: &str, branch: &str, queue_id: u64, reason: PoisonReason) -> Command {
        Command::PoisonQueueEntry(EntryPoisoning {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            queue_id,
            reason,
            applied_at_millis: 2_000,
        })
    }

    fn body_malformed(msg: &str) -> PoisonReason {
        PoisonReason::BodyMalformed { error: msg.into() }
    }

    #[test]
    fn apply_poison_pops_front_and_caches_failure() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let key = body_kid("k1");
        let enq = apply(
            &mut state,
            enqueue("test/db", "main", 7, Some(key.clone())),
            2,
        );
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };

        let resp = apply(
            &mut state,
            poison_cmd("test/db", "main", queue_id, body_malformed("bad turtle")),
            3,
        );
        match resp {
            Response::Poisoned {
                ledger_id,
                queue_id: qid,
                reason: PoisonReason::BodyMalformed { error },
                ..
            } => {
                assert_eq!(ledger_id, "test/db:main");
                assert_eq!(qid, queue_id);
                assert_eq!(error, "bad turtle");
            }
            other => panic!("expected Poisoned, got {other:?}"),
        }

        let ref_key = RefKey::new("test/db", "main");
        assert!(state
            .queues
            .get(&ref_key)
            .map(VecDeque::is_empty)
            .unwrap_or(true));
        // Ref untouched — no head advance on poison.
        assert!(!state.refs.contains_key(&ref_key));

        let record = match state.idempotency.get(&key).expect("idempotency cached") {
            ApplyOutcome::Failed(r) => r,
            ApplyOutcome::Applied(_) => panic!("expected Failed outcome"),
        };
        assert_eq!(record.request_cid, cid(7));
        assert_eq!(record.recorded_index, 3);
        assert!(matches!(record.reason, PoisonReason::BodyMalformed { .. }));
    }

    #[test]
    fn apply_poison_without_idempotency_still_pops_front() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let enq = apply(&mut state, enqueue("test/db", "main", 7, None), 2);
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };

        let resp = apply(
            &mut state,
            poison_cmd("test/db", "main", queue_id, body_malformed("nope")),
            3,
        );

        // No idempotency record will ever hold this envelope, so the
        // poison releases it now — otherwise the blob leaks in CAS.
        match resp {
            Response::Poisoned {
                released_envelope, ..
            } => assert_eq!(released_envelope, Some(cid(7))),
            other => panic!("expected Poisoned, got {other:?}"),
        }

        let ref_key = RefKey::new("test/db", "main");
        assert!(state
            .queues
            .get(&ref_key)
            .map(VecDeque::is_empty)
            .unwrap_or(true));
        // No idempotency key means nothing recorded — the cache stays empty.
        assert!(state.idempotency.is_empty());
    }

    #[test]
    fn apply_head_without_idempotency_releases_envelope() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let enq = apply(&mut state, enqueue("test/db", "main", 7, None), 2);
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };

        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "main", queue_id, cid(42), 10),
            3,
        );

        // Keyless success path: the envelope has no idempotency
        // record to retire it, so it's released as the entry
        // applies. Its `request_cid` == the enqueue body seed.
        match resp {
            Response::HeadApplied {
                released_envelope, ..
            } => assert_eq!(released_envelope, Some(cid(7))),
            other => panic!("expected HeadApplied, got {other:?}"),
        }
        // And nothing was cached, so nothing else references it.
        assert!(state.idempotency.is_empty());
    }

    #[test]
    fn apply_poison_wrong_front_when_queue_id_mismatches() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        let resp = apply(
            &mut state,
            poison_cmd("test/db", "main", 9_999, body_malformed("x")),
            3,
        );
        match resp {
            Response::QueueDesync {
                reason: DesyncReason::WrongFront { actual_queue_id },
                ..
            } => assert_eq!(actual_queue_id, 0),
            other => panic!("expected WrongFront, got {other:?}"),
        }
        let ref_key = RefKey::new("test/db", "main");
        assert_eq!(state.queues.get(&ref_key).unwrap().len(), 1);
        assert!(state.idempotency.is_empty());
    }

    #[test]
    fn apply_poison_queue_cleared_when_admin_preempted() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        let ref_key = RefKey::new("test/db", "main");
        state.queues.remove(&ref_key);
        state.recently_cleared.insert(
            ref_key.clone(),
            ClearMarker {
                reason: ClearReason::BranchPurged,
                applied_at_millis: 0,
            },
        );

        let resp = apply(
            &mut state,
            poison_cmd("test/db", "main", 0, body_malformed("x")),
            3,
        );
        match resp {
            Response::QueueDesync {
                reason:
                    DesyncReason::QueueCleared {
                        reason: ClearReason::BranchPurged,
                    },
                ..
            } => {}
            other => panic!("expected QueueCleared(BranchPurged), got {other:?}"),
        }
        assert!(!state.recently_cleared.contains_key(&ref_key));
    }

    #[test]
    fn apply_poison_invariant_violated_when_queue_empty_without_marker() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        let resp = apply(
            &mut state,
            poison_cmd("test/db", "main", 0, body_malformed("x")),
            2,
        );
        assert!(matches!(
            resp,
            Response::QueueDesync {
                reason: DesyncReason::InvariantViolated { .. },
                ..
            }
        ));
    }

    // ====================================================================
    // EvictIdempotency
    // ====================================================================

    fn applied_outcome(
        request_cid: ContentId,
        recorded_at_millis: u64,
        recorded_index: u64,
    ) -> ApplyOutcome {
        ApplyOutcome::Applied(ApplyRecord {
            body_cid: request_cid.clone(),
            request_cid,
            body_kind: BodyKind::JsonLdInsert,
            recorded_at_millis,
            head: cid(99),
            t: 1,
            recorded_index,
            tally: None,
            flake_count: 0,
        })
    }

    fn failed_outcome(
        request_cid: ContentId,
        recorded_at_millis: u64,
        recorded_index: u64,
    ) -> ApplyOutcome {
        ApplyOutcome::Failed(PoisonRecord {
            body_cid: request_cid.clone(),
            request_cid,
            reason: PoisonReason::BodyMalformed {
                error: "test".into(),
            },
            recorded_index,
            recorded_at_millis,
        })
    }

    fn evict(cutoff_millis: u64) -> Command {
        Command::EvictIdempotency {
            cutoff_millis,
            marker_cutoff_millis: 0,
        }
    }

    fn install_outcome(state: &mut NameServiceState, key: &str, outcome: ApplyOutcome) {
        state.idempotency.insert(body_kid(key), outcome);
    }

    #[test]
    fn evict_removes_entries_below_cutoff_and_returns_released_cids() {
        let mut state = NameServiceState::new();
        install_outcome(&mut state, "old_applied", applied_outcome(cid(1), 100, 1));
        install_outcome(&mut state, "old_failed", failed_outcome(cid(2), 150, 2));
        install_outcome(&mut state, "fresh_applied", applied_outcome(cid(3), 500, 3));

        let resp = apply(&mut state, evict(200), 4);

        match resp {
            Response::EvictionApplied {
                removed,
                released_envelopes,
            } => {
                assert_eq!(removed, 2);
                let cids: HashSet<_> = released_envelopes.into_iter().map(|(_, cid)| cid).collect();
                assert_eq!(cids, HashSet::from([cid(1), cid(2)]));
            }
            other => panic!("expected EvictionApplied, got {other:?}"),
        }

        // Fresh entry survives.
        assert!(state.idempotency.contains_key(&body_kid("fresh_applied")));
        assert!(!state.idempotency.contains_key(&body_kid("old_applied")));
        assert!(!state.idempotency.contains_key(&body_kid("old_failed")));
        assert_eq!(state.evicted_idempotency_count, 2);
    }

    #[test]
    fn evict_excludes_entries_at_or_above_cutoff() {
        // The cutoff is strict: entries with `recorded_at_millis == cutoff`
        // are still considered fresh.
        let mut state = NameServiceState::new();
        install_outcome(&mut state, "boundary", applied_outcome(cid(1), 200, 1));

        let resp = apply(&mut state, evict(200), 2);
        match resp {
            Response::EvictionApplied { removed, .. } => assert_eq!(removed, 0),
            other => panic!("expected EvictionApplied, got {other:?}"),
        }
        assert!(state.idempotency.contains_key(&body_kid("boundary")));
    }

    #[test]
    fn evict_releases_request_cid_for_applied_entries() {
        // Queue-mediated applies always carry a request_cid.
        // Eviction surfaces it in the released list so the GC layer
        // can release the envelope from CAS.
        let mut state = NameServiceState::new();
        install_outcome(&mut state, "queued", applied_outcome(cid(11), 100, 1));

        let resp = apply(&mut state, evict(200), 2);
        match resp {
            Response::EvictionApplied {
                removed,
                released_envelopes,
            } => {
                assert_eq!(removed, 1);
                assert_eq!(released_envelopes.len(), 1);
                assert_eq!(released_envelopes[0].1, cid(11));
            }
            other => panic!("expected EvictionApplied, got {other:?}"),
        }
    }

    #[test]
    fn evict_caps_at_batch_size_and_takes_oldest_first() {
        let mut state = NameServiceState::new();
        // Insert EVICT_BATCH_SIZE + 50 expired entries. Use ascending
        // recorded_at_millis so we can verify the oldest 1024 leave
        // and the youngest 50 stay.
        let total = EVICT_BATCH_SIZE + 50;
        for i in 0..total {
            let key = format!("k_{i}");
            install_outcome(
                &mut state,
                &key,
                applied_outcome(cid(i as u8 % 200), i as u64, i as u64),
            );
        }

        let resp = apply(&mut state, evict(u64::MAX), (total + 1) as u64);
        match resp {
            Response::EvictionApplied { removed, .. } => {
                assert_eq!(removed, EVICT_BATCH_SIZE);
            }
            other => panic!("expected EvictionApplied, got {other:?}"),
        }
        assert_eq!(state.idempotency.len(), 50);
        assert_eq!(state.evicted_idempotency_count, EVICT_BATCH_SIZE as u64);

        // The 50 survivors should be the *youngest* (largest
        // recorded_at_millis) — oldest-first ordering.
        for i in EVICT_BATCH_SIZE..total {
            assert!(
                state.idempotency.contains_key(&body_kid(&format!("k_{i}"))),
                "expected k_{i} to survive"
            );
        }
    }

    #[test]
    fn evict_empty_cache_is_noop() {
        let mut state = NameServiceState::new();
        let resp = apply(&mut state, evict(1_000), 1);
        match resp {
            Response::EvictionApplied {
                removed,
                released_envelopes,
            } => {
                assert_eq!(removed, 0);
                assert!(released_envelopes.is_empty());
            }
            other => panic!("expected EvictionApplied, got {other:?}"),
        }
        assert_eq!(state.evicted_idempotency_count, 0);
    }

    // ====================================================================
    // CompareAndSetRef
    // ====================================================================

    fn cas_ref_cmd(
        ledger_id: &str,
        branch: &str,
        kind: RefKind,
        expected: Option<RefValue>,
        new: RefValue,
    ) -> Command {
        Command::CompareAndSetRef(RefCas {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            kind,
            expected,
            new,
            applied_at_millis: 0,
        })
    }

    #[test]
    fn cas_ref_commit_initial_creation_lands_on_unborn_branch() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        // Initial creation: `expected = None` against an unborn branch.
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::CommitHead,
                None,
                RefValue {
                    id: Some(cid(1)),
                    t: 1,
                },
            ),
            1,
        );
        assert_eq!(resp, Response::RefCasUpdated);
        let entry = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(entry.head, cid(1));
        assert_eq!(entry.t, 1);
    }

    #[test]
    fn cas_ref_commit_initial_creation_with_expected_unborn_ref_value() {
        // The shape `RefPublisher::fast_forward_commit` actually produces
        // for creation: `get_ref` reports a registered-but-unborn branch as
        // `Some(RefValue { id: None, t: 0 })` (never `None`), so the CAS
        // arrives with that as `expected` rather than `expected = None`.
        // This is the bulk importer's first publish under raft.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::CommitHead,
                Some(RefValue { id: None, t: 0 }),
                RefValue {
                    id: Some(cid(1)),
                    t: 1,
                },
            ),
            1,
        );
        assert_eq!(resp, Response::RefCasUpdated);
        let entry = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        assert_eq!(entry.head, cid(1));
        assert_eq!(entry.t, 1);
    }

    #[test]
    fn cas_ref_commit_conflict_when_expected_doesnt_match() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::CommitHead,
                Some(RefValue {
                    id: Some(cid(9)),
                    t: 99,
                }),
                RefValue {
                    id: Some(cid(1)),
                    t: 100,
                },
            ),
            2,
        );
        match resp {
            Response::RefCasConflict { actual } => {
                let actual = actual.expect("actual present");
                assert_eq!(actual.id, Some(cid(0)));
                assert_eq!(actual.t, 0);
            }
            other => panic!("expected RefCasConflict, got {other:?}"),
        }
    }

    #[test]
    fn cas_ref_commit_rejects_non_monotonic_t() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        // Genesis sits at (cid(0), t=0). A CAS expecting the same with
        // new.t = 0 (equal, not strictly greater) must conflict.
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::CommitHead,
                Some(RefValue {
                    id: Some(cid(0)),
                    t: 0,
                }),
                RefValue {
                    id: Some(cid(1)),
                    t: 0,
                },
            ),
            2,
        );
        assert!(matches!(resp, Response::RefCasConflict { .. }));
    }

    #[test]
    fn cas_ref_index_allows_equal_t_for_admin_reindex() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        // Seed an index at t = 0 against the genesis commit.
        apply(
            &mut state,
            Command::AdvanceIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(10),
                t: 0,
                applied_at_millis: 0,
            }),
            2,
        );
        // CAS overwriting the index at the same t with a new root.
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::IndexHead,
                Some(RefValue {
                    id: Some(cid(10)),
                    t: 0,
                }),
                RefValue {
                    id: Some(cid(11)),
                    t: 0,
                },
            ),
            3,
        );
        assert_eq!(resp, Response::RefCasUpdated);
        let entry = state.refs.get(&RefKey::new("test/db", "main")).unwrap();
        let idx = entry.index.as_ref().unwrap();
        assert_eq!(idx.head, cid(11));
        assert_eq!(idx.t, 0);
    }

    #[test]
    fn cas_ref_index_ahead_when_proposed_t_exceeds_commit_t() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "test/db",
                "main",
                RefKind::IndexHead,
                Some(RefValue { id: None, t: 0 }),
                RefValue {
                    id: Some(cid(10)),
                    t: 5,
                },
            ),
            2,
        );
        match resp {
            Response::IndexAhead {
                commit_t,
                proposed_t,
            } => {
                assert_eq!(commit_t, 0);
                assert_eq!(proposed_t, 5);
            }
            other => panic!("expected IndexAhead, got {other:?}"),
        }
    }

    #[test]
    fn cas_ref_rejects_when_ledger_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            cas_ref_cmd(
                "missing",
                "main",
                RefKind::CommitHead,
                None,
                RefValue {
                    id: Some(cid(1)),
                    t: 1,
                },
            ),
            1,
        );
        assert!(matches!(resp, Response::LedgerNotFound { .. }));
    }

    // ====================================================================
    // PushStatus
    // ====================================================================

    fn status(v: i64, state_str: &str) -> StoredStatus {
        StoredStatus::from(&StatusValue::new(
            v,
            fluree_db_nameservice::StatusPayload::new(state_str),
        ))
    }

    fn push_status_cmd(
        ledger_id: &str,
        expected: Option<StoredStatus>,
        new: StoredStatus,
    ) -> Command {
        Command::PushStatus {
            ledger_id: ledger_id.into(),
            expected,
            new,
        }
    }

    /// The CAS in `apply_versioned_push` is structural equality on
    /// `CanonicalValue` trees, and the replicated bytes are postcard
    /// over `BTreeMap`s — both must be independent of the insertion
    /// order of the HTTP-shaped `HashMap` the payload arrived in.
    #[test]
    fn stored_forms_are_insertion_order_independent() {
        use fluree_db_nameservice::StatusPayload;

        let mut ab = StatusPayload::new("ready");
        ab.extra
            .insert("alpha".into(), serde_json::json!({"y": 2, "x": 1}));
        ab.extra.insert("beta".into(), serde_json::json!(true));

        let mut ba = StatusPayload::new("ready");
        ba.extra.insert("beta".into(), serde_json::json!(true));
        ba.extra
            .insert("alpha".into(), serde_json::json!({"x": 1, "y": 2}));

        let stored_ab = StoredStatus::from(&StatusValue::new(1, ab));
        let stored_ba = StoredStatus::from(&StatusValue::new(1, ba));
        assert_eq!(
            stored_ab, stored_ba,
            "same logical payload must convert to structurally equal trees"
        );
        assert_eq!(
            postcard::to_allocvec(&stored_ab).unwrap(),
            postcard::to_allocvec(&stored_ba).unwrap(),
            "and to identical replicated bytes"
        );
    }

    /// Stored forms round-trip losslessly to the HTTP-shaped types —
    /// flattened extra metadata, nested structure, and the full JSON
    /// number range included — and survive the postcard encoding the
    /// raft log and snapshots apply (the original bug: the
    /// HTTP-shaped types could not be postcard-encoded at all, and
    /// the log-write failure surfaced as a raft fatal).
    #[test]
    fn stored_status_and_config_round_trip() {
        use fluree_db_nameservice::StatusPayload;

        let mut payload = StatusPayload::new("indexing");
        payload
            .extra
            .insert("progress".into(), serde_json::json!(0.5));
        payload
            .extra
            .insert("count".into(), serde_json::json!(-7_i64));
        payload
            .extra
            .insert("big".into(), serde_json::json!(u64::MAX));
        payload.extra.insert(
            "nested".into(),
            serde_json::json!({"errors": [null, "disk full"], "retries": 3}),
        );
        let value = StatusValue::new(3, payload);
        let stored = StoredStatus::from(&value);
        assert_eq!(StatusValue::from(&stored), value);
        let bytes = postcard::to_allocvec(&stored).expect("stored status postcard-encodes");
        let decoded: StoredStatus = postcard::from_bytes(&bytes).expect("decodes");
        assert_eq!(decoded, stored);
        assert_eq!(
            StatusValue::from(&StoredStatus::initial()),
            StatusValue::initial()
        );

        let config_value = ConfigValue::new(
            2,
            Some(fluree_db_nameservice::ConfigPayload {
                default_context: Some(cid(4)),
                config_id: None,
                extra: Default::default(),
            }),
        );
        let stored = StoredConfig::from(&config_value);
        assert_eq!(ConfigValue::from(&stored), config_value);
        let bytes = postcard::to_allocvec(&stored).expect("stored config postcard-encodes");
        let decoded: StoredConfig = postcard::from_bytes(&bytes).expect("decodes");
        assert_eq!(decoded, stored);
        assert_eq!(
            ConfigValue::from(&StoredConfig::unborn()),
            ConfigValue::unborn()
        );
        assert_eq!(
            StoredConfig::from(&ConfigValue::unborn()),
            StoredConfig::unborn(),
            "the apply fallback must equal a proposer-converted unborn"
        );
    }

    /// Populated status/config state must survive the postcard
    /// snapshot cycle — the second half of the original bug (the
    /// HTTP-shaped types inside `NameServiceState` broke every
    /// snapshot build once an entry existed).
    #[test]
    fn populated_status_config_state_snapshots_round_trip() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        let resp = apply(
            &mut state,
            push_status_cmd(
                "test/db:main",
                Some(StoredStatus::initial()),
                status(2, "indexing"),
            ),
            1,
        );
        assert_eq!(resp, Response::StatusUpdated);
        let resp = apply(
            &mut state,
            push_config_cmd(
                "test/db:main",
                Some(StoredConfig::unborn()),
                config(1, Some(cid(9))),
            ),
            2,
        );
        assert_eq!(resp, Response::ConfigUpdated);

        let bytes = state.to_snapshot().expect("populated state snapshots");
        let restored = NameServiceState::from_snapshot(&bytes).expect("snapshot restores");
        assert_eq!(restored, state);
    }

    #[test]
    fn push_status_initial_creation_against_unborn_record_lands() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);

        let resp = apply(
            &mut state,
            push_status_cmd(
                "test/db:main",
                Some(status(1, "ready")),
                status(2, "indexing"),
            ),
            1,
        );
        assert_eq!(resp, Response::StatusUpdated);
        assert_eq!(
            state.status.get("test/db:main").cloned(),
            Some(status(2, "indexing"))
        );
    }

    #[test]
    fn push_status_conflict_when_expected_doesnt_match() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        apply(
            &mut state,
            push_status_cmd(
                "test/db:main",
                Some(status(1, "ready")),
                status(2, "indexing"),
            ),
            1,
        );

        // Stale expected — caller hasn't observed the v=2 push.
        let resp = apply(
            &mut state,
            push_status_cmd("test/db:main", Some(status(1, "ready")), status(3, "ready")),
            2,
        );
        match resp {
            Response::StatusConflict { actual } => {
                assert_eq!(actual, Some(status(2, "indexing")));
            }
            other => panic!("expected StatusConflict, got {other:?}"),
        }
    }

    #[test]
    fn push_status_rejects_non_monotonic_v() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);

        // Initial fallback is v=1; v=1 is not strictly greater.
        let resp = apply(
            &mut state,
            push_status_cmd("test/db:main", Some(status(1, "ready")), status(1, "ready")),
            1,
        );
        assert!(matches!(resp, Response::StatusConflict { actual: Some(_) }));
    }

    #[test]
    fn push_status_rejects_when_branch_not_registered() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            push_status_cmd("missing:main", None, status(1, "ready")),
            1,
        );
        match resp {
            Response::StatusConflict { actual } => assert_eq!(actual, None),
            other => panic!("expected StatusConflict, got {other:?}"),
        }
    }

    // ====================================================================
    // PushConfig
    // ====================================================================

    fn config(v: i64, default_context: Option<ContentId>) -> StoredConfig {
        let payload = default_context.map(|cid| fluree_db_nameservice::ConfigPayload {
            default_context: Some(cid),
            config_id: None,
            extra: Default::default(),
        });
        StoredConfig::from(&ConfigValue::new(v, payload))
    }

    fn push_config_cmd(
        ledger_id: &str,
        expected: Option<StoredConfig>,
        new: StoredConfig,
    ) -> Command {
        Command::PushConfig(Box::new(ConfigUpdate {
            ledger_id: ledger_id.into(),
            expected,
            new,
        }))
    }

    #[test]
    fn push_config_initial_creation_from_unborn_lands() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);

        let resp = apply(
            &mut state,
            push_config_cmd(
                "test/db:main",
                Some(StoredConfig::unborn()),
                config(1, Some(cid(42))),
            ),
            1,
        );
        assert_eq!(resp, Response::ConfigUpdated);
        assert_eq!(
            state.config.get("test/db:main").cloned(),
            Some(config(1, Some(cid(42))))
        );
    }

    #[test]
    fn push_config_conflict_when_expected_doesnt_match() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);
        apply(
            &mut state,
            push_config_cmd(
                "test/db:main",
                Some(StoredConfig::unborn()),
                config(1, Some(cid(42))),
            ),
            1,
        );

        // Stale expected — caller hasn't observed the v=1 push.
        let resp = apply(
            &mut state,
            push_config_cmd(
                "test/db:main",
                Some(StoredConfig::unborn()),
                config(2, Some(cid(43))),
            ),
            2,
        );
        match resp {
            Response::ConfigConflict { actual } => {
                assert_eq!(actual, Some(config(1, Some(cid(42)))));
            }
            other => panic!("expected ConfigConflict, got {other:?}"),
        }
    }

    #[test]
    fn push_config_rejects_non_monotonic_v() {
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 0);

        // Unborn fallback is v=0; v=0 is not strictly greater.
        let resp = apply(
            &mut state,
            push_config_cmd(
                "test/db:main",
                Some(StoredConfig::unborn()),
                StoredConfig::unborn(),
            ),
            1,
        );
        assert!(matches!(resp, Response::ConfigConflict { actual: Some(_) }));
    }

    #[test]
    fn push_config_rejects_when_branch_not_registered() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            push_config_cmd("missing:main", None, config(1, None)),
            1,
        );
        match resp {
            Response::ConfigConflict { actual } => assert_eq!(actual, None),
            other => panic!("expected ConfigConflict, got {other:?}"),
        }
    }

    // ====================================================================
    // GraphSource publishers
    // ====================================================================

    fn publish_graph_source_cmd(
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: Vec<String>,
    ) -> Command {
        Command::PublishGraphSource {
            name: name.into(),
            branch: branch.into(),
            source_type,
            config: config.into(),
            dependencies,
        }
    }

    #[test]
    fn publish_graph_source_creates_new_record() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            publish_graph_source_cmd(
                "my-search",
                "main",
                GraphSourceType::Bm25,
                "{}",
                vec!["test/db:main".into()],
            ),
            1,
        );
        assert_eq!(resp, Response::GraphSourcePublished);
        let rec = state.graph_sources.get("my-search:main").unwrap();
        assert_eq!(rec.source_type, GraphSourceType::Bm25);
        assert_eq!(rec.config, "{}");
        assert_eq!(rec.dependencies, vec!["test/db:main".to_string()]);
        assert_eq!(rec.index_id, None);
        assert_eq!(rec.index_t, 0);
        assert!(!rec.retracted);
    }

    #[test]
    fn publish_graph_source_preserves_index_and_clears_retracted_on_update() {
        let mut state = NameServiceState::new();
        apply(
            &mut state,
            publish_graph_source_cmd("my-search", "main", GraphSourceType::Bm25, "{}", vec![]),
            1,
        );
        apply(
            &mut state,
            Command::PublishGraphSourceIndex {
                name: "my-search".into(),
                branch: "main".into(),
                index_id: cid(42),
                index_t: 5,
            },
            2,
        );
        apply(
            &mut state,
            Command::RetractGraphSource {
                name: "my-search".into(),
                branch: "main".into(),
            },
            3,
        );

        // Re-publish with new config — index pointer preserved, retraction
        // cleared: this is what a create after a drop does.
        let resp = apply(
            &mut state,
            publish_graph_source_cmd(
                "my-search",
                "main",
                GraphSourceType::Bm25,
                r#"{"updated":true}"#,
                vec!["new-dep:main".into()],
            ),
            4,
        );
        assert_eq!(resp, Response::GraphSourcePublished);
        let rec = state.graph_sources.get("my-search:main").unwrap();
        assert_eq!(rec.config, r#"{"updated":true}"#);
        assert_eq!(rec.dependencies, vec!["new-dep:main".to_string()]);
        assert_eq!(rec.index_id, Some(cid(42)));
        assert_eq!(rec.index_t, 5);
        assert!(
            !rec.retracted,
            "re-publishing config revives a retracted source"
        );
    }

    #[test]
    fn publish_graph_source_index_is_strictly_monotonic() {
        let mut state = NameServiceState::new();
        apply(
            &mut state,
            publish_graph_source_cmd("my-search", "main", GraphSourceType::Bm25, "{}", vec![]),
            1,
        );

        let resp = apply(
            &mut state,
            Command::PublishGraphSourceIndex {
                name: "my-search".into(),
                branch: "main".into(),
                index_id: cid(42),
                index_t: 5,
            },
            2,
        );
        assert_eq!(resp, Response::GraphSourceIndexAdvanced { index_t: 5 });

        // Equal t is stale.
        let resp = apply(
            &mut state,
            Command::PublishGraphSourceIndex {
                name: "my-search".into(),
                branch: "main".into(),
                index_id: cid(43),
                index_t: 5,
            },
            3,
        );
        assert_eq!(resp, Response::GraphSourceIndexStale { current_t: 5 });

        // Lower t is also stale.
        let resp = apply(
            &mut state,
            Command::PublishGraphSourceIndex {
                name: "my-search".into(),
                branch: "main".into(),
                index_id: cid(44),
                index_t: 2,
            },
            4,
        );
        assert_eq!(resp, Response::GraphSourceIndexStale { current_t: 5 });

        let rec = state.graph_sources.get("my-search:main").unwrap();
        assert_eq!(rec.index_id, Some(cid(42)));
        assert_eq!(rec.index_t, 5);
    }

    #[test]
    fn publish_graph_source_index_rejects_when_record_missing() {
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            Command::PublishGraphSourceIndex {
                name: "ghost".into(),
                branch: "main".into(),
                index_id: cid(99),
                index_t: 1,
            },
            1,
        );
        match resp {
            Response::GraphSourceNotFound { graph_source_id } => {
                assert_eq!(graph_source_id, "ghost:main");
            }
            other => panic!("expected GraphSourceNotFound, got {other:?}"),
        }
    }

    #[test]
    fn retract_graph_source_is_idempotent() {
        let mut state = NameServiceState::new();
        apply(
            &mut state,
            publish_graph_source_cmd("my-search", "main", GraphSourceType::Bm25, "{}", vec![]),
            1,
        );

        let resp = apply(
            &mut state,
            Command::RetractGraphSource {
                name: "my-search".into(),
                branch: "main".into(),
            },
            2,
        );
        assert!(matches!(resp, Response::GraphSourceRetracted { .. }));

        // Second retract — already retracted.
        let resp = apply(
            &mut state,
            Command::RetractGraphSource {
                name: "my-search".into(),
                branch: "main".into(),
            },
            3,
        );
        assert!(matches!(resp, Response::GraphSourceAlreadyRetracted { .. }));

        // Retract on missing record — also AlreadyRetracted.
        let resp = apply(
            &mut state,
            Command::RetractGraphSource {
                name: "ghost".into(),
                branch: "main".into(),
            },
            4,
        );
        assert!(matches!(resp, Response::GraphSourceAlreadyRetracted { .. }));
    }

    // ====================================================================
    // Admin commands: queue clearing + ClearReason marker
    // ====================================================================

    fn drop_branch_cmd(ledger_id: &str, branch: &str) -> Command {
        Command::DropBranch {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            applied_at_millis: 0,
        }
    }

    fn purge_branch_cmd(ledger_id: &str, branch: &str) -> Command {
        Command::PurgeBranch {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            applied_at_millis: 0,
        }
    }

    fn reset_head_to_unborn_cmd(ledger_id: &str, branch: &str) -> Command {
        Command::ResetHead {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            snapshot: ResetHeadSnapshot {
                commit_head_id: None,
                commit_t: 0,
                index_head_id: None,
                index_t: 0,
            },
            applied_at_millis: 0,
        }
    }

    #[test]
    fn drop_branch_clears_queue_and_stamps_marker() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        apply(&mut state, enqueue("test/db", "feature", 7, None), 3);

        apply(&mut state, drop_branch_cmd("test/db", "feature"), 4);

        let ref_key = RefKey::new("test/db", "feature");
        assert!(!state.queues.contains_key(&ref_key));
        assert_eq!(
            state.recently_cleared.get(&ref_key).map(|m| m.reason),
            Some(ClearReason::BranchDropped)
        );
    }

    /// After an admin clear stamps a one-shot marker, a fresh
    /// enqueue must clear it — otherwise `pop_validated_front`
    /// spuriously aborts the first apply of that legitimate entry
    /// with `QueueCleared`. (Regression: the marker used to survive
    /// the enqueue and poison the very entry that superseded it.)
    #[test]
    fn enqueue_after_clear_consumes_marker_and_applies_cleanly() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        // Enqueue then drop: the drop clears the queue and stamps
        // the marker.
        apply(&mut state, enqueue("test/db", "feature", 7, None), 3);
        apply(&mut state, drop_branch_cmd("test/db", "feature"), 4);
        let ref_key = RefKey::new("test/db", "feature");
        assert!(state.recently_cleared.contains_key(&ref_key));

        // Re-create the branch and enqueue a fresh entry. The
        // enqueue must consume the stale marker.
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            5,
        );
        let enq = apply(&mut state, enqueue("test/db", "feature", 8, None), 6);
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };
        assert!(
            !state.recently_cleared.contains_key(&ref_key),
            "fresh enqueue must consume the admin-clear marker"
        );

        // Applying the fresh entry succeeds — no spurious QueueCleared.
        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "feature", queue_id, cid(42), 1),
            7,
        );
        assert!(
            matches!(resp, Response::HeadApplied { .. }),
            "fresh entry must apply cleanly, got {resp:?}"
        );
    }

    #[test]
    fn drop_branch_does_not_stamp_marker_when_queue_was_empty() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );

        apply(&mut state, drop_branch_cmd("test/db", "feature"), 3);

        let ref_key = RefKey::new("test/db", "feature");
        assert!(!state.recently_cleared.contains_key(&ref_key));
    }

    #[test]
    fn drop_branch_leaves_other_branch_queues_untouched() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        apply(&mut state, enqueue("test/db", "main", 7, None), 3);
        apply(&mut state, enqueue("test/db", "feature", 8, None), 4);

        apply(&mut state, drop_branch_cmd("test/db", "feature"), 5);

        let main_key = RefKey::new("test/db", "main");
        let feature_key = RefKey::new("test/db", "feature");
        assert_eq!(state.queues.get(&main_key).unwrap().len(), 1);
        assert!(!state.queues.contains_key(&feature_key));
        assert!(!state.recently_cleared.contains_key(&main_key));
    }

    #[test]
    fn drop_branch_failure_does_not_clear_queue() {
        // BranchHasChildren returns early — no clearing.
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        apply(&mut state, enqueue("test/db", "main", 7, None), 3);

        apply(&mut state, drop_branch_cmd("test/db", "main"), 4);

        let main_key = RefKey::new("test/db", "main");
        assert_eq!(state.queues.get(&main_key).unwrap().len(), 1);
        assert!(!state.recently_cleared.contains_key(&main_key));
    }

    #[test]
    fn purge_branch_clears_queue_and_stamps_marker() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        apply(&mut state, purge_branch_cmd("test/db", "main"), 3);

        let ref_key = RefKey::new("test/db", "main");
        assert!(!state.queues.contains_key(&ref_key));
        assert_eq!(
            state.recently_cleared.get(&ref_key).map(|m| m.reason),
            Some(ClearReason::BranchPurged)
        );
    }

    #[test]
    fn purge_branch_clears_queue_for_unborn_branch() {
        // Branches with queue entries but no RefEntry can exist (enqueue
        // does not require the branch to be live). A purge of such a
        // branch is otherwise AlreadyPurged but still has to drain the
        // queue so pending workers see the clear.
        let mut state = NameServiceState::new();
        apply(&mut state, create_ledger("test/db"), 1);
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        let resp = apply(&mut state, purge_branch_cmd("test/db", "main"), 3);

        let ref_key = RefKey::new("test/db", "main");
        assert!(!state.queues.contains_key(&ref_key));
        assert_eq!(
            state.recently_cleared.get(&ref_key).map(|m| m.reason),
            Some(ClearReason::BranchPurged)
        );
        // The branch was registered via CreateLedger so the canonical
        // state genuinely had something to remove.
        assert_eq!(
            resp,
            Response::Purged {
                ledger_id: "test/db:main".into(),
                released_envelopes: vec![("test/db:main".into(), cid(7))],
            }
        );
    }

    #[test]
    fn purge_branch_refuses_when_branch_has_children() {
        // Same lineage guard `drop_branch` enforces: a direct,
        // out-of-order purge of a parent must refuse rather than
        // strand the child with a dangling `source_branch`.
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        let resp = apply(&mut state, purge_branch_cmd("test/db", "main"), 3);
        assert_eq!(
            resp,
            Response::BranchHasChildren {
                ledger_id: "test/db:main".into(),
                children: 1,
            }
        );
        // State untouched — the parent survives.
        assert!(state.refs.contains_key(&RefKey::new("test/db", "main")));
    }

    #[test]
    fn purge_branch_child_first_lets_parent_purge_succeed() {
        // The whole-ledger drop path: purging leaf-first decrements
        // the parent's child count to 0, so the parent purge then
        // passes the guard. Confirms the guard doesn't block the
        // supported composition.
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );

        // Purge the child first.
        let child = apply(&mut state, purge_branch_cmd("test/db", "feature"), 3);
        assert!(matches!(child, Response::Purged { .. }));
        // Parent's child count is now 0.
        assert_eq!(
            state
                .refs
                .get(&RefKey::new("test/db", "main"))
                .unwrap()
                .branches,
            0
        );

        // Parent purge now succeeds.
        let parent = apply(&mut state, purge_branch_cmd("test/db", "main"), 4);
        assert!(
            matches!(parent, Response::Purged { .. }),
            "parent purge should succeed once its child is gone, got {parent:?}"
        );
    }

    #[test]
    fn reset_head_clears_queue_and_stamps_marker() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        seed_head(&mut state, "test/db", "main", cid(5), 10);
        apply(&mut state, enqueue("test/db", "main", 7, None), 3);

        apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: Some(cid(0)),
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            4,
        );

        let ref_key = RefKey::new("test/db", "main");
        assert!(!state.queues.contains_key(&ref_key));
        assert_eq!(
            state.recently_cleared.get(&ref_key).map(|m| m.reason),
            Some(ClearReason::BranchHeadReset)
        );
    }

    #[test]
    fn reset_head_to_unborn_clears_queue() {
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(&mut state, enqueue("test/db", "main", 7, None), 2);

        apply(&mut state, reset_head_to_unborn_cmd("test/db", "main"), 3);

        let ref_key = RefKey::new("test/db", "main");
        assert!(!state.queues.contains_key(&ref_key));
        assert_eq!(
            state.recently_cleared.get(&ref_key).map(|m| m.reason),
            Some(ClearReason::BranchHeadReset)
        );
    }

    #[test]
    fn reset_head_failure_does_not_clear_queue() {
        // LedgerNotFound returns early — no clearing.
        let mut state = NameServiceState::new();
        let resp = apply(
            &mut state,
            Command::ResetHead {
                ledger_id: "missing".into(),
                branch: "main".into(),
                snapshot: ResetHeadSnapshot {
                    commit_head_id: Some(cid(0)),
                    commit_t: 0,
                    index_head_id: None,
                    index_t: 0,
                },
                applied_at_millis: 0,
            },
            1,
        );
        assert!(matches!(resp, Response::LedgerNotFound { .. }));
        assert!(state.recently_cleared.is_empty());
    }

    #[test]
    fn apply_head_after_admin_clear_observes_queue_cleared() {
        // End-to-end check: enqueue, drop the branch, then apply_head
        // with the original queue_id should surface QueueCleared with
        // the correct ClearReason and consume the marker.
        let mut state = NameServiceState::new();
        create_ledger_with_genesis(&mut state, "test/db");
        apply(
            &mut state,
            create_branch_cmd_helper("test/db", "feature", "main", None),
            2,
        );
        let enq = apply(&mut state, enqueue("test/db", "feature", 7, None), 3);
        let queue_id = match enq {
            Response::Enqueued { queue_id, .. } => queue_id,
            other => panic!("not Enqueued: {other:?}"),
        };

        apply(&mut state, drop_branch_cmd("test/db", "feature"), 4);

        let resp = apply(
            &mut state,
            apply_head_cmd("test/db", "feature", queue_id, cid(42), 10),
            5,
        );
        match resp {
            Response::QueueDesync {
                reason:
                    DesyncReason::QueueCleared {
                        reason: ClearReason::BranchDropped,
                    },
                ..
            } => {}
            other => panic!("expected QueueCleared(BranchDropped), got {other:?}"),
        }
        // Marker is one-shot.
        let ref_key = RefKey::new("test/db", "feature");
        assert!(!state.recently_cleared.contains_key(&ref_key));
    }

    // ----------------------------------------------------------------
    // Command::SetWorkerEligibility
    // ----------------------------------------------------------------

    fn set_eligibility(voter: NodeId, eligible: bool) -> Command {
        Command::SetWorkerEligibility(WorkerEligibility {
            voter,
            eligible,
            applied_at_millis: 1_000,
        })
    }

    /// Seed `configured_voters` with `voters` and start them all
    /// eligible — mirrors the state the adapter leaves behind after
    /// a membership-apply. Most eligibility tests start from this
    /// shape because demotion + validation depend on it.
    fn seed_voters<I>(state: &mut NameServiceState, voters: I)
    where
        I: IntoIterator<Item = NodeId>,
    {
        let set: BTreeSet<NodeId> = voters.into_iter().collect();
        state.worker_eligible_voters = set.clone();
        state.configured_voters = set;
    }

    #[test]
    fn set_eligibility_promotes_demoted_configured_voter() {
        // Voter is configured but currently ineligible — promotion
        // adds it back to the eligible set and returns
        // `changed: true`.
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3]);
        state.worker_eligible_voters.remove(&2);

        let resp = apply(&mut state, set_eligibility(2, true), 1);

        match resp {
            Response::WorkerEligibilitySet {
                voter,
                eligible,
                changed,
            } => {
                assert_eq!(voter, 2);
                assert!(eligible);
                assert!(changed);
            }
            other => panic!("expected WorkerEligibilitySet, got {other:?}"),
        }
        assert!(state.worker_eligible_voters.contains(&2));
    }

    #[test]
    fn set_eligibility_promoting_already_eligible_voter_is_unchanged_noop() {
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3]);

        let resp = apply(&mut state, set_eligibility(3, true), 1);

        match resp {
            Response::WorkerEligibilitySet { changed, .. } => assert!(!changed),
            other => panic!("expected WorkerEligibilitySet, got {other:?}"),
        }
        assert!(state.worker_eligible_voters.contains(&3));
    }

    #[test]
    fn set_eligibility_demote_removes_voter_from_eligible_set() {
        // Demotion of a configured voter always succeeds — the apply
        // imposes no eligible-count floor (worker eligibility and
        // raft voting quorum are independent).
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3, 4, 5]);

        let resp = apply(&mut state, set_eligibility(5, false), 1);

        match resp {
            Response::WorkerEligibilitySet {
                voter,
                eligible,
                changed,
            } => {
                assert_eq!(voter, 5);
                assert!(!eligible);
                assert!(changed);
            }
            other => panic!("expected WorkerEligibilitySet, got {other:?}"),
        }
        assert!(!state.worker_eligible_voters.contains(&5));
        assert_eq!(state.worker_eligible_voters.len(), 4);
    }

    #[test]
    fn set_eligibility_demoting_already_ineligible_voter_is_unchanged_noop() {
        // Demoting a voter that's already ineligible is a no-op
        // (`changed: false`) — no mutation occurs.
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3]);
        state.worker_eligible_voters.remove(&3);

        let resp = apply(&mut state, set_eligibility(3, false), 1);

        match resp {
            Response::WorkerEligibilitySet { changed, .. } => assert!(!changed),
            other => panic!("expected WorkerEligibilitySet, got {other:?}"),
        }
    }

    #[test]
    fn set_eligibility_refuses_voter_not_in_configured_set() {
        // Voter 99 isn't configured — apply must refuse without
        // mutating either set.
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3]);

        let resp = apply(&mut state, set_eligibility(99, true), 1);

        match resp {
            Response::WorkerEligibilityRefused {
                voter,
                eligible,
                reason: EligibilityRefusal::VoterNotConfigured,
            } => {
                assert_eq!(voter, 99);
                assert!(eligible);
            }
            other => panic!("expected VoterNotConfigured refusal, got {other:?}"),
        }
        assert!(!state.worker_eligible_voters.contains(&99));
        assert_eq!(state.worker_eligible_voters.len(), 3);
    }

    #[test]
    fn set_eligibility_allows_demoting_every_voter_in_sequence() {
        // Worker eligibility and raft voting quorum are independent
        // — the apply path imposes no minimum on
        // `worker_eligible_voters`. An operator (or the monitor
        // chasing a wave of unreachable peers) can drive eligibility
        // all the way to empty; routing degrades gracefully
        // (queues stall until eligibility is restored) rather than
        // refusing to record the operator's intent.
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [1, 2, 3]);

        for voter in [1, 2, 3] {
            let resp = apply(&mut state, set_eligibility(voter, false), voter);
            assert!(
                matches!(
                    resp,
                    Response::WorkerEligibilitySet {
                        changed: true,
                        eligible: false,
                        ..
                    }
                ),
                "demoting voter {voter} should succeed regardless of remaining count, got {resp:?}"
            );
        }
        assert!(
            state.worker_eligible_voters.is_empty(),
            "every demote lands; eligible set drains to empty"
        );
    }

    #[test]
    fn set_eligibility_apply_is_deterministic_for_back_to_back_flips() {
        // Same voter, opposite eligibility — exercises that each
        // apply observes the prior apply's mutation rather than the
        // pre-state.
        let mut state = NameServiceState::new();
        seed_voters(&mut state, [10, 11, 12, 13, 14]);

        let r1 = apply(&mut state, set_eligibility(11, false), 1);
        let r2 = apply(&mut state, set_eligibility(11, true), 2);
        let r3 = apply(&mut state, set_eligibility(11, false), 3);

        assert!(matches!(
            r1,
            Response::WorkerEligibilitySet {
                changed: true,
                eligible: false,
                ..
            }
        ));
        assert!(matches!(
            r2,
            Response::WorkerEligibilitySet {
                changed: true,
                eligible: true,
                ..
            }
        ));
        assert!(matches!(
            r3,
            Response::WorkerEligibilitySet {
                changed: true,
                eligible: false,
                ..
            }
        ));
        assert!(!state.worker_eligible_voters.contains(&11));
    }
}
