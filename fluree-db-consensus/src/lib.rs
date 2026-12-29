//! Transaction submission traits and consensus implementations for Fluree DB.
//!
//! This crate defines the abstraction by which transactions are submitted
//! and accepted into a ledger. Each implementation has its own trust model
//! and durability mechanism:
//!
//! - [`LocalCommitter`] — runs the parse → stage → policy → commit
//!   pipeline against a local [`Fluree`](fluree_db_api::Fluree) instance.
//!   The base over which other committers compose.
//! - [`CachingCommitter`] — wraps an inner committer with an
//!   in-memory idempotency cache (TTL-bounded retry collapse + status
//!   lookup via [`SubmissionLookup`]) and an admission-control
//!   semaphore that bounds in-flight submissions.
//!
//! Future implementations (Raft for crash-fault tolerance, BFT for
//! byzantine tolerance) will live alongside, behind the same
//! [`Committer`] trait, and compose the same way.
//!
//! Submission identity and status lookup are driven by optional
//! [`IdempotencyKey`]s. Callers who want idempotent retry or after-the-fact
//! status lookup generate a key (typically a ULID) and include it in their
//! [`TransactionRequest`]; submissions sharing a key collapse to a single
//! outcome. Callers who don't need those guarantees may omit the key.

pub mod caching;
// Moved to `fluree-raft-core`; re-exported so
// `fluree_db_consensus::http::is_hop_by_hop` keeps resolving for
// the server's peer-mode forwarder, which does not enable `raft`.
pub use fluree_raft_core::http;
pub mod local;
#[cfg(feature = "checkpoint")]
pub mod raft;
pub mod retention;

pub use caching::{CachingCommitter, DEFAULT_IDEMPOTENCY_TTL};
pub use local::LocalCommitter;

// Trait re-exports for embedders that hold a type-erased committer.
// `SubmittingCommitter` is the combined surface AppState typically
// holds; `Committer` and `SubmissionLookup` are the constituents.
#[cfg(feature = "raft")]
pub use raft::{ClusterNode, Command, NodeId, Response, TypeConfig};

/// Re-exports from openraft so embedders can construct a
/// [`Raft<TypeConfig>`] handle without taking a direct openraft
/// dependency.
#[cfg(feature = "raft")]
pub use openraft::error::Fatal as RaftFatal;
#[cfg(feature = "raft")]
pub use openraft::StorageError as RaftStorageError;
#[cfg(feature = "raft")]
pub use openraft::{
    Config as RaftConfig, ConfigError as RaftConfigError, Raft, ServerState as RaftServerState,
};

use async_trait::async_trait;
use fluree_db_api::{
    CommitId, ConflictStrategy, GovernanceOptions, IndexingStatus, RevertSelection,
    TrackingOptions, TrackingTally,
};
use fluree_db_transact::{CommitOpts, CommitOptsRequest, CommitReceipt, TxnOpts};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::fmt;
use thiserror::Error;

/// Maximum byte length of an [`IdempotencyKey`]. Anything longer is rejected
/// at construction time so it can't reach the cache.
///
/// Caps the per-entry footprint of the idempotency cache key. Without the
/// cap a misbehaving client could send a multi-MB `Idempotency-Key` header
/// and pin that much memory in moka for the TTL window. Enforced by
/// [`IdempotencyKey::new`] — the type's only constructor — so every code
/// path that produces an `IdempotencyKey` honors the limit, independent of
/// any per-layer header-size config the front-end might tighten or loosen.
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

/// Error returned by [`IdempotencyKey::new`] when the input violates one of
/// the key's invariants.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InvalidIdempotencyKey {
    #[error("idempotency key is empty")]
    Empty,
    #[error("idempotency key is {len} bytes; the cap is {MAX_IDEMPOTENCY_KEY_LEN}")]
    TooLong { len: usize },
}

/// Caller-provided identifier for a write submission.
///
/// Used for idempotent retry (retries with the same key collapse to one
/// outcome) and for after-the-fact status lookup. Callers typically
/// generate a ULID before submission so they can recover after a
/// disconnect.
///
/// `IdempotencyKey` has no public field and no infallible constructor: all
/// instances flow through [`IdempotencyKey::new`], which enforces a non-empty,
/// length-capped invariant ([`MAX_IDEMPOTENCY_KEY_LEN`]). `Deserialize` is
/// deliberately not derived — re-introducing it must come with a validating
/// impl, not the default `String`-newtype one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// Build an [`IdempotencyKey`], rejecting empty input and anything longer
    /// than [`MAX_IDEMPOTENCY_KEY_LEN`] bytes.
    pub fn new(key: impl Into<String>) -> Result<Self, InvalidIdempotencyKey> {
        let key = key.into();
        if key.is_empty() {
            return Err(InvalidIdempotencyKey::Empty);
        }
        if key.len() > MAX_IDEMPOTENCY_KEY_LEN {
            return Err(InvalidIdempotencyKey::TooLong { len: key.len() });
        }
        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for IdempotencyKey {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

/// Composite lookup key for idempotency caches: an [`IdempotencyKey`]
/// scoped to a particular ledger. Submissions on different ledgers
/// with the same key are independent.
///
/// Used by both the in-process [`CachingCommitter`] and the
/// replicated Raft state machine so the two layers agree on cache
/// identity without owning parallel definitions.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IdempotencyCacheKey {
    pub ledger_id: String,
    pub key: IdempotencyKey,
}

impl IdempotencyCacheKey {
    pub fn new(ledger_id: impl Into<String>, key: IdempotencyKey) -> Self {
        Self {
            ledger_id: ledger_id.into(),
            key,
        }
    }
}

/// The transaction payload in its submitted form.
///
/// Each variant fixes both the parser path *and* the insert/upsert/update
/// semantics, so invalid combinations (e.g. Turtle-Update, TriG-Insert)
/// are unrepresentable at the type level. SPARQL UPDATE encodes its own
/// semantics in the query and so has no per-op variants.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TransactionBody {
    /// JSON-LD document staged as pure insert (no retractions).
    JsonLdInsert(JsonValue),
    /// JSON-LD document staged with upsert semantics
    /// (existing-value retraction per `(subject, predicate)`).
    JsonLdUpsert(JsonValue),
    /// JSON-LD document staged as an update (general retract + assert).
    JsonLdUpdate(JsonValue),
    /// Plain Turtle text (`text/turtle`) staged as pure insert.
    TurtleInsert(String),
    /// Plain Turtle text (`text/turtle`) staged with upsert semantics.
    TurtleUpsert(String),
    /// TriG text (`application/trig`) staged with upsert semantics —
    /// `GRAPH` blocks require the upsert path so no insert variant exists.
    TrigUpsert(String),
    /// SPARQL UPDATE query text; the lowered `Txn` carries its own
    /// insert/update semantics.
    Sparql(String),
    /// openCypher write statement (`CREATE`/`MERGE`/`SET`/`REMOVE`/`DELETE`)
    /// with an optional bound-parameter object. Like `Sparql`, the text is
    /// lowered to a `Txn` inside the consensus layer under the ledger write
    /// lock — so a conditional `MERGE … ON MATCH/ON CREATE` chooses its branch
    /// against the same state the commit's head-check guards (no pre-lock
    /// TOCTOU), and a retried submission is deduplicated by `idempotency_key`.
    Cypher {
        query: String,
        /// Bound parameters (`{ "cypher": "...", "params": { … } }`). A JSON
        /// object map, matching `fluree_db_cypher::ParamMap`.
        params: Option<serde_json::Map<String, JsonValue>>,
    },
    /// JSON-LD document staged as a graph sync: the graph's contents
    /// become exactly the document, committing only the delta (whole-graph
    /// retraction wave + accumulator cancellation). `graph_iri: None` is the
    /// default graph; entries written before it could be `None` hold a
    /// plain string, which decodes as `Some`.
    ///
    /// Appended last: the queue envelope and its [`BodyKind`] discriminator
    /// are postcard-encoded in persisted Raft state, where variant ordinals
    /// are positional — never insert a variant mid-enum.
    JsonLdGraphSync {
        graph_iri: Option<String>,
        body: JsonValue,
    },
    /// Turtle, N-Triples or TriG text staged as a graph sync (see
    /// `fluree_db_api::GraphPayload::Rdf`). `allow_empty` travels with the
    /// text because an RDF body's emptiness is only known once staging
    /// parses it.
    ///
    /// Appended last, for the same postcard-ordinal reason as
    /// `JsonLdGraphSync`.
    RdfGraphSync {
        graph_iri: Option<String>,
        text: String,
        allow_empty: bool,
    },
    /// A graph insert: the payload's triples are added to the graph
    /// (`graph_iri: None` is the default graph). Appended last, as above.
    GraphInsert {
        graph_iri: Option<String>,
        payload: GraphBody,
    },
    /// A retention worker's expiration batch: exact retractions verified
    /// against one head (`fluree_db_api::retention::RetentionBatch`, encoded
    /// as hex), committed only while that head is current. Appended last, as
    /// above.
    Retention { batch: String },
    /// RDF text in a syntax other than the Turtle family (which keeps the
    /// variants above), written by any lane: insert, upsert, graph sync or
    /// graph insert. Appended last, as above.
    RdfDocument {
        syntax: RdfDocumentSyntax,
        write: RdfWrite,
        text: String,
    },
}

/// The syntax of a [`TransactionBody::RdfDocument`]. Postcard-encoded in
/// persisted Raft state: append variants only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RdfDocumentSyntax {
    /// RDF/XML (`application/rdf+xml`).
    RdfXml,
}

impl RdfDocumentSyntax {
    fn tag(self) -> &'static [u8] {
        match self {
            RdfDocumentSyntax::RdfXml => b"rdfxml",
        }
    }
}

/// What a [`TransactionBody::RdfDocument`] does with its statements.
/// Postcard-encoded in persisted Raft state: append variants only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RdfWrite {
    /// Add the statements (default graph).
    Insert,
    /// Upsert the statements (default graph).
    Upsert,
    /// Make the graph's contents exactly the statements (`None`: the
    /// default graph). `allow_empty` travels with the text, as in
    /// [`TransactionBody::RdfGraphSync`].
    GraphSync {
        graph_iri: Option<String>,
        allow_empty: bool,
    },
    /// Add the statements to the graph (`None`: the default graph).
    GraphInsert { graph_iri: Option<String> },
}

/// The triples of a [`TransactionBody::GraphInsert`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GraphBody {
    /// Insert-shaped JSON-LD.
    JsonLd(JsonValue),
    /// Turtle, N-Triples or TriG text.
    Rdf(String),
}

/// The target graph of a graph-scoped body: `None` is the default graph.
pub fn graph_sel(graph_iri: &Option<String>) -> fluree_db_api::GraphSel {
    match graph_iri {
        Some(iri) => fluree_db_api::GraphSel::Graph(iri.clone()),
        None => fluree_db_api::GraphSel::Default,
    }
}

/// A graph target's bytes for [`TransactionBody::body_hash`]. `@default`
/// cannot collide with a named graph, whose IRI is absolute.
fn graph_key(graph_iri: &Option<String>) -> &str {
    graph_iri.as_deref().unwrap_or("@default")
}

impl TransactionBody {
    /// Stable short name for this body's operation kind. Used in
    /// telemetry / correlation, so spelling matches across the variants
    /// that share semantics.
    pub fn operation_tag(&self) -> &'static str {
        match self {
            Self::JsonLdInsert(_) | Self::TurtleInsert(_) => "insert",
            Self::JsonLdUpsert(_) | Self::TurtleUpsert(_) | Self::TrigUpsert(_) => "upsert",
            Self::JsonLdUpdate(_) => "update",
            Self::JsonLdGraphSync { .. } | Self::RdfGraphSync { .. } => "graph-sync",
            Self::GraphInsert { .. } => "graph-insert",
            Self::Retention { .. } => "retention",
            Self::RdfDocument { write, .. } => match write {
                RdfWrite::Insert => "insert",
                RdfWrite::Upsert => "upsert",
                RdfWrite::GraphSync { .. } => "graph-sync",
                RdfWrite::GraphInsert { .. } => "graph-insert",
            },
            Self::Sparql(_) => "sparql-update",
            Self::Cypher { .. } => "cypher",
        }
    }

    /// SHA-256 of this body's canonical bytes.
    ///
    /// Each variant tag is mixed into the digest so the same JSON
    /// bytes under different semantics (insert vs upsert vs update)
    /// hash to different values — two retries that disagree on
    /// operation kind collide correctly.
    ///
    /// Used both by the in-process caching layer (to detect
    /// "same key, different body" misuse) and by consensus-coordinated
    /// nameservices (to populate the [`IdempotencyContext`]'s
    /// `body_hash` field).
    pub fn body_hash(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        match self {
            Self::JsonLdInsert(json) => {
                hasher.update(b"jsonld-insert");
                hasher.update(json.to_string().as_bytes());
            }
            Self::JsonLdUpsert(json) => {
                hasher.update(b"jsonld-upsert");
                hasher.update(json.to_string().as_bytes());
            }
            Self::JsonLdUpdate(json) => {
                hasher.update(b"jsonld-update");
                hasher.update(json.to_string().as_bytes());
            }
            Self::JsonLdGraphSync { graph_iri, body } => {
                hasher.update(b"jsonld-graph-sync");
                hasher.update(graph_key(graph_iri).as_bytes());
                hasher.update([0u8]);
                hasher.update(body.to_string().as_bytes());
            }
            Self::RdfGraphSync {
                graph_iri,
                text,
                allow_empty,
            } => {
                hasher.update(b"rdf-graph-sync");
                hasher.update(graph_key(graph_iri).as_bytes());
                hasher.update([0u8, u8::from(*allow_empty)]);
                hasher.update(text.as_bytes());
            }
            Self::GraphInsert { graph_iri, payload } => {
                hasher.update(b"graph-insert");
                hasher.update(graph_key(graph_iri).as_bytes());
                hasher.update([0u8]);
                match payload {
                    GraphBody::JsonLd(json) => {
                        hasher.update(b"jsonld");
                        hasher.update(json.to_string().as_bytes());
                    }
                    GraphBody::Rdf(text) => {
                        hasher.update(b"rdf");
                        hasher.update(text.as_bytes());
                    }
                }
            }
            Self::Retention { batch } => {
                hasher.update(b"retention");
                hasher.update(batch.as_bytes());
            }
            Self::RdfDocument {
                syntax,
                write,
                text,
            } => {
                hasher.update(b"rdf-document");
                hasher.update(syntax.tag());
                hasher.update([0u8]);
                match write {
                    RdfWrite::Insert => hasher.update(b"insert"),
                    RdfWrite::Upsert => hasher.update(b"upsert"),
                    RdfWrite::GraphSync {
                        graph_iri,
                        allow_empty,
                    } => {
                        hasher.update(b"graph-sync");
                        hasher.update(graph_key(graph_iri).as_bytes());
                        hasher.update([0u8, u8::from(*allow_empty)]);
                    }
                    RdfWrite::GraphInsert { graph_iri } => {
                        hasher.update(b"graph-insert");
                        hasher.update(graph_key(graph_iri).as_bytes());
                    }
                }
                hasher.update([0u8]);
                hasher.update(text.as_bytes());
            }
            Self::TurtleInsert(text) => {
                hasher.update(b"turtle-insert");
                hasher.update(text.as_bytes());
            }
            Self::TurtleUpsert(text) => {
                hasher.update(b"turtle-upsert");
                hasher.update(text.as_bytes());
            }
            Self::TrigUpsert(text) => {
                hasher.update(b"trig-upsert");
                hasher.update(text.as_bytes());
            }
            Self::Sparql(text) => {
                hasher.update(b"sparql");
                hasher.update(text.as_bytes());
            }
            Self::Cypher { query, params } => {
                hasher.update(b"cypher");
                hasher.update(query.as_bytes());
                if let Some(params) = params {
                    hasher.update(b"params");
                    serde_json::to_writer(&mut hasher, params)
                        .expect("Sha256 write is infallible; a parsed Value re-serializes");
                }
            }
        }
        hasher.finalize().into()
    }
}

/// Discriminator for [`Committer`] submission kinds. The Raft path
/// stores it alongside each `QueueSubmission` so the worker can
/// route without first parsing the body from CAS; status responses
/// surface it on [`SubmissionState::Committed`] so clients can tell
/// what kind of submission they're confirming.
///
/// The transact variants mirror [`TransactionBody`]'s
/// discriminators (and convert via [`From<&TransactionBody>`]).
/// The remaining four match the non-transact `Committer` methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BodyKind {
    JsonLdInsert,
    JsonLdUpsert,
    JsonLdUpdate,
    TurtleInsert,
    TurtleUpsert,
    TrigUpsert,
    Sparql,
    /// openCypher write statement; the lowered `Txn` carries its own
    /// insert/update semantics (resolved under the write lock).
    Cypher,
    /// Body decodes as `Vec<ContentId>` — a pushed commit chain
    /// already present in CAS. Worker verifies the chain rather
    /// than restaging.
    Pushed,
    /// Body decodes as a `QueuedRevert` carrying selection +
    /// conflict strategy. Worker re-runs `prepare_revert` and
    /// advances the head to the inverse commit.
    Revert,
    /// Body decodes as a `QueuedMerge` carrying source / target
    /// branches + conflict strategy. Worker re-runs `prepare_merge`
    /// and advances the target's head.
    Merge,
    /// Body decodes as a `QueuedRebase` carrying the branch +
    /// conflict strategy. Worker re-runs `prepare_rebase` and
    /// advances the branch's head.
    Rebase,
    /// Graph sync (delta-only whole-graph replacement). Appended last:
    /// `BodyKind` is postcard-encoded in persisted Raft state snapshots
    /// (`QueueEntry.body_kind`), where variant ordinals are positional —
    /// inserting mid-enum would make existing snapshots and mixed-version
    /// nodes decode every later variant as the wrong operation.
    JsonLdGraphSync,
    /// RDF-text graph sync. Appended last (see `JsonLdGraphSync`).
    RdfGraphSync,
    /// Graph insert. Appended last (see `JsonLdGraphSync`).
    GraphInsert,
    /// Retention expiration batch. Appended last (see `JsonLdGraphSync`).
    Retention,
    /// RDF text in a non-Turtle syntax, any write. Appended last (see
    /// `JsonLdGraphSync`).
    RdfDocument,
}

impl From<&TransactionBody> for BodyKind {
    fn from(body: &TransactionBody) -> Self {
        match body {
            TransactionBody::JsonLdInsert(_) => BodyKind::JsonLdInsert,
            TransactionBody::JsonLdUpsert(_) => BodyKind::JsonLdUpsert,
            TransactionBody::JsonLdUpdate(_) => BodyKind::JsonLdUpdate,
            TransactionBody::JsonLdGraphSync { .. } => BodyKind::JsonLdGraphSync,
            TransactionBody::RdfGraphSync { .. } => BodyKind::RdfGraphSync,
            TransactionBody::GraphInsert { .. } => BodyKind::GraphInsert,
            TransactionBody::Retention { .. } => BodyKind::Retention,
            TransactionBody::RdfDocument { .. } => BodyKind::RdfDocument,
            TransactionBody::TurtleInsert(_) => BodyKind::TurtleInsert,
            TransactionBody::TurtleUpsert(_) => BodyKind::TurtleUpsert,
            TransactionBody::TrigUpsert(_) => BodyKind::TrigUpsert,
            TransactionBody::Sparql(_) => BodyKind::Sparql,
            TransactionBody::Cypher { .. } => BodyKind::Cypher,
        }
    }
}

/// Serializable envelope a consensus-coordinated committer writes to
/// shared content-addressed storage before enqueueing work.
///
/// The CID of this blob is what travels through the Raft command queue
/// (as `QueueSubmission::request_cid`); the worker reads the blob
/// back to recover everything it needs to advance the head. Bundling
/// the per-request context here means the queue itself stays thin
/// (one CID + a body-kind discriminator) and we don't have to
/// replicate large opaque values through the Raft log.
///
/// One variant per `Committer` method.
///
/// The two heavy variants (`Transact`, `Push`) are boxed so the
/// enum's footprint isn't dominated by their inline payload. Every
/// queue entry carries one of these via the worker pipeline and we
/// pattern-match on the variant on every step — without the
/// indirection a `Revert`/`Merge`/`Rebase` entry would still pay
/// the size of a full transact body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QueuedRequest {
    /// `transact` — body, opts, tracking, governance to stage and
    /// commit through the worker.
    Transact(Box<QueuedTransact>),
    /// `push` — raw commit-chain bytes the client supplied. The
    /// worker decodes via `Fluree::prepare_push`, advances the head
    /// to the chain's final commit.
    Push(Box<QueuedPush>),
    /// `push` carrying the commits its merges brought in. Handled like
    /// [`Self::Push`], and separate so that a worker that cannot store
    /// those commits refuses the entry.
    PushWithMerges(Box<QueuedPushWithMerges>),
    /// `revert` — selection + conflict strategy. The worker
    /// re-runs `Fluree::prepare_revert` and advances the head to
    /// the resulting inverse commit (or NoOp short-circuits when
    /// the conflict strategy drops every reverted flake).
    Revert(QueuedRevert),
    /// `merge` — source / target branches + conflict strategy.
    /// The worker re-runs `Fluree::prepare_merge` and advances the
    /// target branch's head.
    Merge(QueuedMerge),
    /// `rebase` — branch + conflict strategy. The worker re-runs
    /// `Fluree::prepare_rebase` and advances the branch's head.
    Rebase(QueuedRebase),
}

impl QueuedRequest {
    /// The envelope for a push.
    ///
    /// A push that brought in no merged commits keeps [`Self::Push`]. A
    /// worker predating [`Self::PushWithMerges`] still applies that one.
    pub fn for_push(push: QueuedPush, merged_commit_cids: Vec<CommitId>) -> Self {
        if merged_commit_cids.is_empty() {
            Self::Push(Box::new(push))
        } else {
            Self::PushWithMerges(Box::new(QueuedPushWithMerges {
                push,
                merged_commit_cids,
            }))
        }
    }

    /// Encode the envelope for content-addressed storage. The leader
    /// writes these bytes to CAS; the resulting `ContentId` becomes
    /// the `request_cid` in `QueueSubmission`.
    ///
    /// JSON is used here (not postcard like state-machine snapshots)
    /// because the body and several option fields carry
    /// `serde_json::Value`, which postcard refuses to round-trip —
    /// its arbitrary-precision `Number` shape needs a self-describing
    /// format. The envelope is one-shot (one write, one read) so the
    /// size overhead is negligible compared to the body itself.
    pub fn to_bytes(&self) -> Result<Vec<u8>, QueuedRequestCodecError> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Decode the envelope retrieved from CAS by `request_cid`. Used
    /// worker-side to recover the request context.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, QueuedRequestCodecError> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Tie the envelope to one submission, so that its address is that
    /// submission's alone. See [`QueuedTransact::submission`].
    pub fn stamp_submission(&mut self, submission: String) {
        *self.submission_slot() = Some(submission);
    }

    /// Where each variant keeps its submission stamp. The one place that
    /// knows, so that stamping and [`Self::canonical_body_bytes`] cannot
    /// disagree about it: a new variant has to choose its slot here to
    /// compile.
    fn submission_slot(&mut self) -> &mut Option<String> {
        match self {
            Self::Transact(t) => &mut t.submission,
            Self::Push(p) => &mut p.submission,
            Self::PushWithMerges(p) => &mut p.push.submission,
            Self::Revert(r) => &mut r.submission,
            Self::Merge(m) => &mut m.submission,
            Self::Rebase(r) => &mut r.submission,
        }
    }

    /// Canonical bytes used to derive the idempotency body CID. Skips
    /// per-request transient context (commit-opts timestamp, tracking
    /// flags, governance metadata) and the submission stamp, so a retry
    /// of the same logical request produces the same body CID even when
    /// the client recomputes those fields between attempts. The full
    /// envelope still carries them — only the idempotency comparison is
    /// normalized.
    ///
    /// The bytes are order-canonical: the payload is projected through
    /// [`CanonicalValue`](crate::raft::state_machine::CanonicalValue),
    /// which sorts every object's keys. Plain `serde_json` would emit
    /// object keys in the payload's insertion order (the crate builds
    /// `serde_json` with `preserve_order`) and `HashMap` fields in a
    /// per-process-random order — either of which would give the same
    /// logical request different CIDs across retries or across nodes,
    /// silently defeating idempotency dedup.
    #[cfg(feature = "raft")]
    pub fn canonical_body_bytes(&self) -> Result<Vec<u8>, QueuedRequestCodecError> {
        // Transact: the transaction body is the only semantically
        // identifying field. txn_opts / commit_opts / tracking /
        // governance can drift between retries (timestamps, request
        // IDs, observability toggles) without changing what the
        // commit means. The body never holds the stamp, so the largest
        // payload is hashed without a copy.
        if let Self::Transact(t) = self {
            return canonical_json_bytes(&t.body);
        }
        // Push / Revert / Merge / Rebase envelopes carry only stable
        // fields (content-addressed commit ids, selection / strategy
        // descriptors, branch names) besides the stamp, so hashing the
        // envelope with its stamp cleared is equivalent to hashing the
        // canonical body. These envelopes are small, so the copy is
        // cheap.
        let mut unstamped = self.clone();
        *unstamped.submission_slot() = None;
        match &unstamped {
            Self::Transact(t) => canonical_json_bytes(&t.body),
            Self::Push(p) => canonical_json_bytes(p),
            Self::PushWithMerges(p) => canonical_json_bytes(p),
            Self::Revert(r) => canonical_json_bytes(r),
            Self::Merge(m) => canonical_json_bytes(m),
            Self::Rebase(r) => canonical_json_bytes(r),
        }
    }
}

/// Serialize `value` to order-canonical bytes: project it through a
/// [`CanonicalValue`](crate::raft::state_machine::CanonicalValue) tree
/// (which holds objects in a `BTreeMap`, so keys sort) and encode
/// that. The result depends only on the value's logical content, not
/// on map insertion or `HashMap` iteration order.
#[cfg(feature = "raft")]
fn canonical_json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, QueuedRequestCodecError> {
    let json = serde_json::to_value(value)?;
    let canonical = crate::raft::state_machine::CanonicalValue::from(&json);
    Ok(serde_json::to_vec(&canonical)?)
}

/// Transact-side envelope payload. Fields mirror the request-side
/// projection of [`TransactionRequest`]. Node-side concerns (signing
/// keys, in-flight upload handles) live on the runtime [`CommitOpts`]
/// and are rehydrated worker-side — they do not travel through CAS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedTransact {
    pub body: TransactionBody,
    pub txn_opts: TxnOpts,
    pub commit_opts: CommitOptsRequest,
    pub tracking: Option<TrackingOptions>,
    pub governance: GovernanceOptions,
    /// The submission this envelope belongs to. An envelope's address is
    /// the hash of its bytes, so without it two submissions of one request
    /// share a blob, and the first to release it deletes it from under the
    /// other. Not part of the request: [`QueuedRequest::canonical_body_bytes`]
    /// leaves it out. `None` in an envelope from a node that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<String>,
}

/// Push-side envelope payload.
///
/// Commits are content-addressed: the [`QueuedTransactor`] writes
/// each commit's bytes to the per-ledger content store before
/// enqueueing and records only the resulting [`ContentId`]s here.
/// That keeps the envelope small (no commit bytes inline) and lines
/// up with the design's "commits already in CAS when the worker
/// picks up the entry" assumption — the worker reads them back by
/// CID and reconstructs the [`fluree_db_api::PushCommitsRequest`]
/// the existing `prepare_push` pipeline expects.
///
/// Auxiliary `blobs` stay keyed by their client-supplied address
/// (which may be a CID or a legacy hex address) and travel as raw
/// bytes — the keys are reference targets the commits rely on, so
/// the server can't recompute them via `ContentId::new(...)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedPush {
    pub commit_cids: Vec<CommitId>,
    pub blobs: HashMap<String, Vec<u8>>,
    pub governance: GovernanceOptions,
    /// See [`QueuedTransact::submission`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<String>,
}

/// Push-side envelope payload for a push whose commits include a merge.
///
/// A separate variant rather than a field on [`QueuedPush`]. A worker
/// predating this release would ignore an unknown field and store the
/// merge commits' parents nowhere. It fails to decode an unknown variant
/// instead, which is what a rolling upgrade needs: the entry is refused
/// rather than half applied.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedPushWithMerges {
    pub push: QueuedPush,
    /// CIDs of the commits the push's merges brought in, parents before
    /// children.
    pub merged_commit_cids: Vec<CommitId>,
}

/// Revert-side envelope payload. Mirrors the fields of
/// [`RevertRequest`] the worker needs to re-run `prepare_revert`. The
/// branch + ledger come from the `QueueSubmission` shell so we
/// don't duplicate them in the envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedRevert {
    pub selection: RevertSelection,
    pub strategy: ConflictStrategy,
    /// See [`QueuedTransact::submission`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<String>,
}

/// Merge-side envelope payload. The queue entry rides on the target
/// branch (the one whose head the merge mutates); the source branch
/// is named here. When `target_branch` is `None`, the worker resolves
/// it the same way the legacy committer does — falling back to the
/// source's parent branch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedMerge {
    pub source_branch: String,
    pub target_branch: Option<String>,
    pub strategy: ConflictStrategy,
    /// See [`QueuedTransact::submission`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<String>,
}

/// Rebase-side envelope payload. The queue entry rides on the branch
/// being rebased (the one whose head shifts to the source's HEAD plus
/// replayed commits).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedRebase {
    pub strategy: ConflictStrategy,
    /// See [`QueuedTransact::submission`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<String>,
}

/// Error encoding or decoding a [`QueuedRequest`].
#[derive(Debug, Error)]
pub enum QueuedRequestCodecError {
    #[error("json codec: {0}")]
    Json(#[from] serde_json::Error),
}

/// Transaction submission payload.
///
/// Carries the transaction itself plus everything an implementation needs to
/// process it. Implementation-specific knobs (e.g., Raft propose timeout,
/// per-committer admission overrides) live on the implementation, not here.
///
/// `idempotency_key` is optional: callers who want idempotent retry or
/// after-the-fact status lookup provide one; callers who don't care can
/// omit it and forfeit those guarantees.
///
/// `tracking` enables fuel/time/policy accounting; when present, the
/// resulting [`TransactionReceipt`] carries a [`TrackingTally`].
///
/// `governance` carries the authentication / authorization / accounting
/// configuration for the transaction. The implementation builds the policy
/// context from it against the ledger state it executes against. Callers
/// assemble it from wherever the inputs live — a JSON-LD body's `opts`, or
/// request headers for SPARQL.
pub struct TransactionRequest {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger_id: String,
    pub body: TransactionBody,
    pub txn_opts: TxnOpts,
    pub commit_opts: CommitOpts,
    pub tracking: Option<TrackingOptions>,
    pub governance: GovernanceOptions,
}

/// Receipt returned once a submission is durably accepted.
///
/// `idempotency_key` echoes whatever the caller provided in the request, or
/// `None` if the submission was anonymous. `tally` carries the fuel/time/
/// policy accounting when the request enabled tracking, `None` otherwise.
#[derive(Debug, Clone)]
pub struct TransactionReceipt {
    pub idempotency_key: Option<IdempotencyKey>,
    pub commit: CommitReceipt,
    pub tally: Option<TrackingTally>,
    /// Answered trailing `RETURN` of a sequential (multi-clause) Cypher
    /// write (Cypher-JSON envelope). Populated by the local committer only;
    /// Raft submissions reject RETURN-carrying sequential statements
    /// pre-submission.
    pub cypher_return: Option<serde_json::Value>,
}

/// Revert submission payload.
///
/// Produces a single inverse commit on the given branch that retracts the
/// effects of the commits identified by `selection`. `strategy` controls
/// how conflicts between the reverted flakes and the branch head's current
/// facts are resolved.
pub struct RevertRequest {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger_name: String,
    pub branch: String,
    pub selection: RevertSelection,
    pub strategy: ConflictStrategy,
}

/// Receipt returned once a revert is durably accepted.
#[derive(Debug, Clone)]
pub struct RevertReceipt {
    pub idempotency_key: Option<IdempotencyKey>,
    pub branch: String,
    pub reverted_commits: Vec<CommitId>,
    pub conflict_count: usize,
    pub strategy: ConflictStrategy,
    pub new_head_t: i64,
    pub new_head_id: CommitId,
}

/// Merge submission payload.
///
/// Replays `source_branch` onto `target_branch` (or the source's parent
/// branch if `target_branch` is `None`), producing either a fast-forward
/// update of the target's HEAD or a general merge commit. `strategy`
/// controls how conflicts between source and target flakes are resolved.
pub struct MergeRequest {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger_name: String,
    pub source_branch: String,
    pub target_branch: Option<String>,
    pub strategy: ConflictStrategy,
}

/// Receipt returned once a merge is durably accepted.
#[derive(Debug, Clone)]
pub struct MergeReceipt {
    pub idempotency_key: Option<IdempotencyKey>,
    pub source: String,
    pub target: String,
    pub fast_forward: bool,
    pub new_head_t: i64,
    pub new_head_id: CommitId,
    pub commits_copied: usize,
    pub conflict_count: usize,
    pub strategy: ConflictStrategy,
}

/// Rebase submission payload.
///
/// Replays `branch`'s unique commits on top of its source branch's current
/// HEAD, resolving conflicts according to `strategy`.
pub struct RebaseRequest {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger_name: String,
    pub branch: String,
    pub strategy: ConflictStrategy,
}

/// Receipt returned once a rebase is durably accepted.
#[derive(Debug, Clone)]
pub struct RebaseReceipt {
    pub idempotency_key: Option<IdempotencyKey>,
    pub branch: String,
    pub fast_forward: bool,
    pub replayed: usize,
    pub skipped: usize,
    pub conflicts: usize,
    pub failures: usize,
    pub total_commits: usize,
    pub source_head_t: i64,
    pub source_head_id: CommitId,
    pub strategy: ConflictStrategy,
}

/// Push submission payload.
///
/// Carries precomputed commit v2 blobs (oldest-first) to be validated,
/// stored, and appended to the target ledger's commit head. `blobs` is an
/// auxiliary map of any non-commit objects (e.g., `commit.txn`) the
/// commits reference, keyed by content ID or legacy address.
pub struct PushRequest {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger_id: String,
    pub commits: Vec<Vec<u8>>,
    pub blobs: HashMap<String, Vec<u8>>,
    /// Commit blobs that merges in `commits` brought in, parents before
    /// children. See [`fluree_db_api::PushCommitsRequest::merged_commits`].
    pub merged_commits: Vec<Vec<u8>>,
    /// The CIDs of `commits` and `merged_commits`, when the sender named
    /// them (see [`fluree_db_api::PushCommitsRequest::commit_ids`]); empty
    /// means each is the SHA2-256 of its bytes.
    pub commit_ids: Vec<fluree_db_core::ContentId>,
    pub merged_commit_ids: Vec<fluree_db_core::ContentId>,
    pub governance: GovernanceOptions,
    /// Erased history and retention the push carries (see
    /// [`fluree_db_api::PushCommitsRequest::erasure_frames`]).
    pub erasure_frames: Vec<Vec<u8>>,
    pub base_erasures: Vec<fluree_db_api::BaseErasure>,
    pub retention: Option<serde_json::Value>,
    /// What the principal may do beyond pushing commits.
    pub authority: fluree_db_api::PushAuthority,
}

/// Receipt returned once a push is durably accepted.
#[derive(Debug, Clone)]
pub struct PushReceipt {
    pub idempotency_key: Option<IdempotencyKey>,
    pub ledger: String,
    pub accepted: usize,
    pub head_t: i64,
    pub head_id: CommitId,
    pub indexing: IndexingStatus,
}

/// Receipt for any operation submitted through consensus.
///
/// Variants correspond one-to-one with [`Committer`] trait methods.
/// The umbrella type lets [`SubmissionState::Committed`] and the
/// in-process idempotency cache carry the full typed receipt
/// uniformly across operation kinds.
///
/// Status lookups that can't recover the typed receipt (after a
/// leader transition or process restart cleared the cache) surface
/// [`SubmissionState::Committed`] with `receipt: None` and the
/// canonical kit (commit identity + body kind + tally) on the
/// struct variant — [`OperationReceipt`] itself stays aligned with
/// the [`Committer`] surface.
#[derive(Debug, Clone)]
pub enum OperationReceipt {
    /// Boxed: a transaction receipt carries a tracking tally, several times
    /// the size of the other receipts.
    Transaction(Box<TransactionReceipt>),
    Revert(RevertReceipt),
    Merge(MergeReceipt),
    Rebase(RebaseReceipt),
    Push(PushReceipt),
}

/// Payload of [`SubmissionState::Committed`]. Extracted into its
/// own struct so the enclosing enum's largest variant stays a
/// single pointer wide — `CommittedSubmission` itself collects six
/// fields and would otherwise inflate every `SubmissionState`
/// value (including the lightweight `Unknown` / `InFlight`
/// branches) to its footprint.
///
/// The canonical kit (`commit_id`, `t`, `kind`, `tally`,
/// `idempotency_key`) is always populated — it's what a client
/// asking "did my submission land?" actually needs, and it's
/// recoverable from either the in-process idempotency cache or
/// the Raft-replicated state.
///
/// `receipt` is `Some` when the originating node still has the
/// typed [`OperationReceipt`] cached (the moka entry hasn't been
/// evicted and the process hasn't restarted). It's `None` after
/// a leader transition / restart / cache eviction — clients that
/// want full per-op detail can chase it through the commit log
/// endpoint, but the commit identity above is already
/// authoritative.
///
/// The receipt is boxed because `OperationReceipt`'s heaviest
/// variants (full `MergeReceipt` / `RebaseReceipt`) dwarf the
/// rest of the canonical kit, and `SubmissionState` itself flows
/// through hot paths (idempotency lookup, retry-collapse, HTTP
/// response shaping).
#[derive(Debug, Clone)]
pub struct CommittedSubmission {
    pub idempotency_key: Option<IdempotencyKey>,
    pub kind: BodyKind,
    pub commit_id: CommitId,
    pub t: i64,
    pub tally: Option<TrackingTally>,
    pub receipt: Option<Box<OperationReceipt>>,
}

/// State of a previously-submitted operation, accessible by idempotency key.
#[derive(Debug, Clone)]
pub enum SubmissionState {
    /// No submission with this key is known.
    Unknown,
    /// Submission accepted, durability not yet acknowledged.
    InFlight,
    /// Submission durably accepted and committed. See
    /// [`CommittedSubmission`] for the payload shape.
    Committed(Box<CommittedSubmission>),
    /// Submission attempted but failed.
    Failed(SubmissionError),
}

/// Errors returned from a submission attempt.
#[derive(Debug, Clone, Error)]
pub enum SubmissionError {
    /// The idempotency key was previously used for a transaction with a
    /// different body. Callers should treat this as a programming error —
    /// keys identify a specific submission and must not be reused with
    /// different content.
    #[error("idempotency key collision: key already used for a different transaction")]
    KeyCollision,

    /// A submission with this key is already in progress. Callers waiting
    /// for an idempotent retry should poll [`SubmissionLookup::status`]
    /// rather than re-submitting.
    #[error("submission with this key is already in progress")]
    AlreadyInFlight,

    /// The submission was processed and failed.
    ///
    /// `status` is the HTTP status code categorising the failure — `4xx`
    /// for a bad request (malformed transaction, policy denial, missing
    /// ledger), `5xx` for an internal failure. Carrying the status lets
    /// callers render an accurate response without coupling to any one
    /// implementation's error taxonomy.
    #[error("{message}")]
    Execution { status: u16, message: String },

    /// The submission was refused by novelty backpressure: the ledger's
    /// in-memory novelty is at `reindex_max_bytes` (or this transaction
    /// would cross it, while still fitting once novelty drains) and the
    /// indexer must drain before new commits are accepted. Retryable.
    /// Distinct from [`Self::Execution`] so the HTTP layer can surface
    /// the dedicated `err:db/NoveltyAtMax` code and a `Retry-After`
    /// header instead of a generic failure — an `Execution` status alone
    /// cannot identify the condition because other retryable paths
    /// (leader transition, stranded waiter) share the 5xx range.
    #[error("{message}")]
    NoveltyBackpressure { message: String },

    /// The transaction's own delta meets or exceeds `reindex_max_bytes`,
    /// so no amount of indexer draining can ever admit it — a permanent
    /// refusal of this payload at this configuration (HTTP 413,
    /// `err:db/NoveltyDeltaTooLarge`, no `Retry-After`), unlike the
    /// retryable [`Self::NoveltyBackpressure`]. Typed for the same
    /// reason: an `Execution` status alone cannot carry the code (413
    /// is also produced by the HTTP body-size limit).
    #[error("{message}")]
    NoveltyDeltaTooLarge { message: String },

    /// The transaction would bring the ledger past the number of distinct
    /// datatypes its index can store (HTTP 422,
    /// `err:db/DatatypeLimitExceeded`). Permanent, because datatype IDs are
    /// never released. Typed so the HTTP layer can surface the dedicated
    /// code; an `Execution` status alone cannot carry it.
    #[error("{message}")]
    DatatypeLimitExceeded { message: String },

    /// A commit reference in the submission (a revert's commits) names no
    /// commit of the ledger (HTTP 404, `err:db/CommitNotFound`). Typed so the
    /// HTTP layer can tell it from a missing ledger; an `Execution` status
    /// alone cannot.
    #[error("{message}")]
    CommitNotFound { message: String },

    /// The ledger was dropped, restored or replaced since the writer loaded
    /// it (HTTP 409, `err:db/Fenced`). Typed because an `Execution` 409
    /// reads as a commit conflict, which is safe to retry; this is not until
    /// the writer reloads. `message` names the ledger.
    #[error("{message}")]
    Fenced { message: String },

    /// A create, drop, restore or purge of the ledger is under way (HTTP 409,
    /// `err:db/LifecycleConflict`). Typed for the same reason as
    /// [`Self::Fenced`].
    #[error("{message}")]
    LifecycleConflict { message: String },

    /// The ledger config could not be read while executing the submission
    /// (HTTP 500, `err:storage/ReadFailure`): a storage failure, not
    /// anything in the request, and not capacity pressure. Typed so the HTTP
    /// layer can surface the storage code; an `Execution` status alone
    /// cannot carry it.
    #[error("{message}")]
    ConfigUnavailable { message: String },

    /// Every commit attempt lost its race with other writers to the ledger
    /// (HTTP 503, `err:db/CommitContention`, `Retry-After`). Retryable, and
    /// typed because a 503 `Execution` status reads as unsettled.
    #[error("{message}")]
    CommitContention { message: String },

    /// This node has not loaded the ledger's index, so the submission was
    /// refused before it read or committed anything (HTTP 503,
    /// `err:db/IndexNotLoaded`, `Retry-After`). Retryable once the index
    /// loads. Typed because a 503 `Execution` status reads as unsettled.
    #[error("{message}")]
    IndexNotLoaded { message: String },

    /// The cluster's leadership changed while the submission was in
    /// flight: the node it reached was no longer the leader, or a new
    /// leader's snapshot replaced the state its waiter was parked on
    /// (HTTP 503, `err:db/LeaderChanged`, `Retry-After`). Unsettled: the
    /// submission may still commit, so a retry carries the same key.
    #[error("{message}")]
    LeaderChanged { message: String },

    /// The consensus implementation has reached its in-flight operation
    /// cap and refused the submission without executing it. Callers
    /// should retry with backoff.
    #[error("committer overloaded; in-flight operation cap reached")]
    Overloaded,
}

impl SubmissionError {
    /// Whether this error is a settled outcome of the submission —
    /// one that can never change — as opposed to an attempt that
    /// ended without determining one.
    ///
    /// Unsettled errors mean the submission may still commit through
    /// the replicated log: gateway-class `Execution` statuses
    /// (not-leader, raft fatal, stranded waiter — all phrased
    /// "retry"), and the refusal/racing signals that never executed
    /// the submission at all. Recording an unsettled error as a
    /// terminal idempotency-cache state would misreport a later
    /// commit as `Failed` for the cache TTL, inviting the client to
    /// resubmit under a fresh key — a double-apply. The cache releases
    /// the claim instead, so a keyed retry runs again.
    pub fn is_settled(&self) -> bool {
        match self {
            // Admission refusals and racing-submission signals —
            // this submission was never executed.
            Self::KeyCollision | Self::AlreadyInFlight | Self::Overloaded => false,
            // SETTLED, even though the client is told to retry. The
            // unsettled rule exists for maybe-still-commits outcomes
            // (leader transitions); a novelty refusal is decided before
            // commit construction on the local path (and Raft never
            // produces these variants), so recording `Failed` is
            // truthful, and `try_claim_slot` replaces a `Failed` entry
            // with a matching body hash, so a keyed retry after the
            // drain re-executes.
            Self::NoveltyBackpressure { .. } | Self::NoveltyDeltaTooLarge { .. } => true,
            // Decided before commit construction, like the novelty refusals.
            Self::DatatypeLimitExceeded { .. } | Self::CommitNotFound { .. } => true,
            // Refused at publication: the commit never landed.
            Self::Fenced { .. } | Self::LifecycleConflict { .. } => true,
            // Read before commit construction: the submission did not commit,
            // and a keyed retry re-executes it.
            Self::ConfigUnavailable { .. } => true,
            // Every attempt's commit failed its head check, so nothing
            // committed; settled, like the novelty refusals, so a keyed retry
            // re-executes.
            Self::CommitContention { .. } => true,
            // Refused before staging read anything, like the novelty refusals.
            Self::IndexNotLoaded { .. } => true,
            Self::LeaderChanged { .. } => false,
            Self::Execution { status, .. } => !(502..=504).contains(status),
        }
    }
}

/// Submit operations for processing.
///
/// Each method represents an operation kind — transactions, reverts,
/// merges, rebases, pushes — that requires durable acceptance.
/// Implementations choose how acceptance is achieved (direct local
/// execution, leader replication for Raft, quorum voting for BFT) but
/// the caller's contract is identical per method: pass a request, await
/// the future, get the per-op receipt when durably accepted.
///
/// "Durably accepted" means the operation is persisted and visible to
/// subsequent reads on this same consensus instance. Cross-instance read
/// consistency (e.g., querying a follower right after writing on a leader)
/// is handled at the read path, not here.
///
/// Dropping the returned future does **not** cancel the underlying
/// submission. Once accepted internally, the work proceeds to completion
/// regardless. To learn the outcome after dropping, look up by idempotency
/// key via [`SubmissionLookup`].
#[async_trait]
pub trait Committer: Send + Sync {
    /// Stage and commit a transaction.
    /// The ledger's current instance, as the bits of its ULID
    /// ([`LedgerState::instance_bits`](fluree_db_api::LedgerState::instance_bits)),
    /// when this committer can tell cheaply; `None` when it cannot. An
    /// idempotency cache uses it to tell a ledger from one dropped before it
    /// under the same name, whose answers it must not give.
    async fn ledger_instance(&self, _ledger_id: &str) -> Option<u128> {
        None
    }

    async fn transact(
        &self,
        request: TransactionRequest,
    ) -> Result<TransactionReceipt, SubmissionError>;

    /// Revert the effects of one or more commits on a branch as a single
    /// inverse commit.
    async fn revert(&self, request: RevertRequest) -> Result<RevertReceipt, SubmissionError>;

    /// Replay a source branch onto a target branch — fast-forward when the
    /// target hasn't diverged, otherwise a merge commit under the supplied
    /// conflict strategy.
    async fn merge(&self, request: MergeRequest) -> Result<MergeReceipt, SubmissionError>;

    /// Replay a branch's unique commits on top of its source branch's
    /// current HEAD.
    async fn rebase(&self, request: RebaseRequest) -> Result<RebaseReceipt, SubmissionError>;

    /// Ingest precomputed commit v2 blobs onto a ledger, advancing its
    /// commit head.
    async fn push(&self, request: PushRequest) -> Result<PushReceipt, SubmissionError>;
}

/// Look up the state of a previously-submitted transaction by its
/// idempotency key.
///
/// Pairs with [`Committer`] for callers that need to discover the outcome
/// of a submission whose returned future was lost (timeout, disconnect,
/// process restart). Most implementations of [`Committer`] also implement
/// this trait, but they are intentionally separable — a thin submission
/// proxy might implement only [`Committer`] and delegate status lookup
/// elsewhere.
#[async_trait]
pub trait SubmissionLookup: Send + Sync {
    async fn status(&self, ledger_id: &str, key: &IdempotencyKey) -> SubmissionState;
}

/// Combined committer + lookup trait. Lets callers (notably
/// `fluree-db-server::AppState`) hold a single
/// `Arc<dyn SubmittingCommitter>` whose concrete type can swap
/// between [`LocalCommitter`] and the Raft-side
/// [`QueuedTransactor`](crate::raft::queued_transactor::QueuedTransactor)
/// at server-construction time.
///
/// Blanket-implemented for every type that already implements both
/// parent traits, so no manual impl is needed on
/// [`CachingCommitter`] / [`LocalCommitter`] / `QueuedTransactor`.
pub trait SubmittingCommitter: Committer + SubmissionLookup {}
impl<T> SubmittingCommitter for T where T: Committer + SubmissionLookup + ?Sized {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two submissions of one request write different envelopes, so that
    /// neither shares the other's address, and one idempotency body, so
    /// that a retry is still the same request. An unstamped envelope encodes
    /// as it did before the stamp, and a node predating the stamp still
    /// reads a stamped one.
    #[cfg(feature = "raft")]
    #[test]
    fn a_submission_stamp_separates_envelopes_but_not_requests() {
        use fluree_db_api::CommitRef;
        use fluree_db_core::{ContentId, ContentKind};

        #[derive(Deserialize)]
        enum PriorRequest {
            Merge(PriorMerge),
        }
        #[derive(Deserialize)]
        #[expect(dead_code, reason = "the shape a prior node decodes")]
        struct PriorMerge {
            source_branch: String,
            target_branch: Option<String>,
            strategy: ConflictStrategy,
        }

        let commit = ContentId::new(ContentKind::Commit, b"c");
        let push = QueuedPush {
            commit_cids: vec![commit.clone()],
            blobs: HashMap::new(),
            governance: GovernanceOptions::default(),
            submission: None,
        };
        let merge = QueuedRequest::Merge(QueuedMerge {
            source_branch: "dev".into(),
            target_branch: Some("main".into()),
            strategy: ConflictStrategy::default(),
            submission: None,
        });
        let requests = [
            QueuedRequest::Transact(Box::new(QueuedTransact {
                body: TransactionBody::JsonLdInsert(serde_json::json!({"@id": "ex:s"})),
                txn_opts: TxnOpts::default(),
                commit_opts: CommitOptsRequest::default(),
                tracking: None,
                governance: GovernanceOptions::default(),
                submission: None,
            })),
            QueuedRequest::for_push(push.clone(), Vec::new()),
            QueuedRequest::for_push(push, vec![commit.clone()]),
            QueuedRequest::Revert(QueuedRevert {
                selection: RevertSelection::single(CommitRef::Exact(commit)),
                strategy: ConflictStrategy::default(),
                submission: None,
            }),
            merge.clone(),
            QueuedRequest::Rebase(QueuedRebase {
                strategy: ConflictStrategy::default(),
                submission: None,
            }),
        ];
        for request in requests {
            let unstamped = request.to_bytes().unwrap();
            let body = request.canonical_body_bytes().unwrap();
            let stamped = |submission: &str| {
                let mut request = request.clone();
                request.stamp_submission(submission.into());
                request
            };
            let (a, b) = (stamped("a"), stamped("b"));
            assert!(!String::from_utf8_lossy(&unstamped).contains("submission"));
            assert_ne!(a.to_bytes().unwrap(), b.to_bytes().unwrap(), "{request:?}");
            assert_eq!(a.canonical_body_bytes().unwrap(), body, "{request:?}");
            assert_eq!(b.canonical_body_bytes().unwrap(), body, "{request:?}");
            let decoded = QueuedRequest::from_bytes(&a.to_bytes().unwrap()).unwrap();
            assert_eq!(decoded.to_bytes().unwrap(), a.to_bytes().unwrap());
        }

        let mut merge = merge;
        merge.stamp_submission("a".into());
        let PriorRequest::Merge(prior) =
            serde_json::from_slice(&merge.to_bytes().unwrap()).expect("decodes without the stamp");
        assert_eq!(prior.source_branch, "dev");
    }

    /// The idempotency body CID must be identical for two logically
    /// equal payloads regardless of object-key order — otherwise a
    /// retry that rebuilds the body with different key ordering (or a
    /// `HashMap` field iterated in a different per-process order) gets
    /// a different CID and silently misses idempotency dedup.
    #[cfg(feature = "raft")]
    #[test]
    fn canonical_json_bytes_is_key_order_independent() {
        use serde_json::json;
        // Same logical content, keys inserted in different order at
        // every level (top object, nested object, object inside array).
        let a = json!({ "b": 1, "a": { "y": 2, "x": 3 }, "arr": [{ "n": 1, "m": 2 }] });
        let b = json!({ "arr": [{ "m": 2, "n": 1 }], "a": { "x": 3, "y": 2 }, "b": 1 });

        // Sanity: the crate builds serde_json with `preserve_order`, so
        // the naive encoding really does differ — without this the test
        // would pass vacuously.
        assert_ne!(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&b).unwrap(),
            "preserve_order must be active for this test to be meaningful"
        );

        // Canonicalization sorts keys at every level → identical bytes.
        assert_eq!(
            canonical_json_bytes(&a).unwrap(),
            canonical_json_bytes(&b).unwrap(),
        );
    }

    /// A push carrying merged-in commits must not decode as a plain
    /// push on a worker that predates the variant. That worker would
    /// store the merge commits without their parents.
    #[test]
    fn a_push_with_merges_does_not_decode_as_a_plain_push() {
        // The variants of `QueuedRequest` as that release knew them.
        // Payloads are ignored: the variant name is what decides.
        #[derive(serde::Deserialize)]
        enum PriorRelease {
            Transact(serde::de::IgnoredAny),
            Push(serde::de::IgnoredAny),
            Revert(serde::de::IgnoredAny),
            Merge(serde::de::IgnoredAny),
            Rebase(serde::de::IgnoredAny),
        }

        use fluree_db_core::{ContentId, ContentKind};
        let commit_cid = ContentId::new(ContentKind::Commit, b"line");
        let merged_cid = ContentId::new(ContentKind::Commit, b"merged");
        let push = QueuedPush {
            commit_cids: vec![commit_cid.clone()],
            blobs: HashMap::new(),
            governance: GovernanceOptions::default(),
            submission: None,
        };
        let bytes = QueuedRequest::for_push(push.clone(), vec![merged_cid.clone()])
            .to_bytes()
            .expect("encode");

        assert!(serde_json::from_slice::<PriorRelease>(&bytes).is_err());

        match QueuedRequest::from_bytes(&bytes).expect("decode") {
            QueuedRequest::PushWithMerges(decoded) => {
                assert_eq!(decoded.push.commit_cids, vec![commit_cid]);
                assert_eq!(decoded.merged_commit_cids, vec![merged_cid]);
            }
            other => panic!("expected PushWithMerges, got {other:?}"),
        }

        // A push without merges keeps the original variant, which that
        // worker still accepts.
        let bytes = QueuedRequest::for_push(push, Vec::new())
            .to_bytes()
            .expect("encode");
        assert!(serde_json::from_slice::<PriorRelease>(&bytes).is_ok());
    }

    #[test]
    fn rdf_graph_sync_round_trips_and_hashes_every_field() {
        let body = |graph: &str, allow_empty: bool| TransactionBody::RdfGraphSync {
            graph_iri: Some(graph.to_string()),
            text: "<urn:s> <urn:p> <urn:o> .".to_string(),
            allow_empty,
        };
        let queued = QueuedRequest::Transact(Box::new(QueuedTransact {
            body: body("urn:g", true),
            txn_opts: fluree_db_transact::TxnOpts::default(),
            commit_opts: CommitOptsRequest::default(),
            tracking: None,
            governance: GovernanceOptions::default(),
            submission: None,
        }));
        let decoded = QueuedRequest::from_bytes(&queued.to_bytes().expect("encode"));
        match decoded.expect("decode") {
            QueuedRequest::Transact(t) => {
                assert!(matches!(
                    &t.body,
                    TransactionBody::RdfGraphSync { graph_iri: Some(g), allow_empty: true, .. }
                        if g == "urn:g"
                ));
                assert_eq!(BodyKind::from(&t.body), BodyKind::RdfGraphSync);
            }
            other => panic!("expected Transact, got {other:?}"),
        }

        // A retry that changes the target graph or the empty opt-in is a
        // different request, not a replay.
        let hash = body("urn:g", true).body_hash();
        assert_ne!(hash, body("urn:g", false).body_hash());
        assert_ne!(hash, body("urn:h", true).body_hash());
    }

    /// A graph-sync body written before the default graph could be a target
    /// carries a plain string; it must still decode, as that named graph.
    #[test]
    fn graph_sync_bodies_from_before_default_graph_targets_still_decode() {
        let old: TransactionBody =
            serde_json::from_str(r#"{"JsonLdGraphSync":{"graph_iri":"urn:g","body":{}}}"#)
                .expect("decode a string graph_iri");
        assert!(matches!(
            old,
            TransactionBody::JsonLdGraphSync { graph_iri: Some(ref g), .. } if g == "urn:g"
        ));

        let default = TransactionBody::JsonLdGraphSync {
            graph_iri: None,
            body: serde_json::json!({}),
        };
        let bytes = serde_json::to_vec(&default).expect("encode");
        let decoded: TransactionBody = serde_json::from_slice(&bytes).expect("decode");
        assert!(matches!(
            decoded,
            TransactionBody::JsonLdGraphSync {
                graph_iri: None,
                ..
            }
        ));
    }

    #[test]
    fn graph_insert_round_trips_and_hashes_apart_from_sync() {
        let insert = TransactionBody::GraphInsert {
            graph_iri: None,
            payload: GraphBody::Rdf("<urn:s> <urn:p> <urn:o> .".to_string()),
        };
        let bytes = serde_json::to_vec(&insert).expect("encode");
        let decoded: TransactionBody = serde_json::from_slice(&bytes).expect("decode");
        assert_eq!(BodyKind::from(&decoded), BodyKind::GraphInsert);

        let sync = TransactionBody::RdfGraphSync {
            graph_iri: None,
            text: "<urn:s> <urn:p> <urn:o> .".to_string(),
            allow_empty: false,
        };
        assert_ne!(insert.body_hash(), sync.body_hash());
        let named = TransactionBody::GraphInsert {
            graph_iri: Some("urn:g".to_string()),
            payload: GraphBody::Rdf("<urn:s> <urn:p> <urn:o> .".to_string()),
        };
        assert_ne!(insert.body_hash(), named.body_hash());
    }

    #[test]
    fn new_accepts_typical_lengths() {
        IdempotencyKey::new("01J5ULIDLOOKINGKEY").expect("ULID-shaped key fits cap");
        let max = "x".repeat(MAX_IDEMPOTENCY_KEY_LEN);
        IdempotencyKey::new(max).expect("input exactly at cap is allowed");
    }

    #[test]
    fn new_rejects_empty() {
        assert_eq!(IdempotencyKey::new(""), Err(InvalidIdempotencyKey::Empty));
    }

    #[test]
    fn new_rejects_over_cap() {
        let len = MAX_IDEMPOTENCY_KEY_LEN + 1;
        let over = "x".repeat(len);
        assert_eq!(
            IdempotencyKey::new(over),
            Err(InvalidIdempotencyKey::TooLong { len })
        );
    }
}

#[cfg(all(test, feature = "raft"))]
mod body_kind_wire_tests {
    use super::BodyKind;

    /// `BodyKind` is postcard-encoded in persisted Raft state snapshots
    /// (`QueueEntry.body_kind`), where variant ordinals are positional.
    /// This pins every ordinal so a new variant can only ever be appended.
    #[test]
    fn body_kind_ordinals_are_append_only() {
        let expected = [
            (BodyKind::JsonLdInsert, 0u8),
            (BodyKind::JsonLdUpsert, 1),
            (BodyKind::JsonLdUpdate, 2),
            (BodyKind::TurtleInsert, 3),
            (BodyKind::TurtleUpsert, 4),
            (BodyKind::TrigUpsert, 5),
            (BodyKind::Sparql, 6),
            (BodyKind::Cypher, 7),
            (BodyKind::Pushed, 8),
            (BodyKind::Revert, 9),
            (BodyKind::Merge, 10),
            (BodyKind::Rebase, 11),
            (BodyKind::JsonLdGraphSync, 12),
            (BodyKind::RdfGraphSync, 13),
            (BodyKind::GraphInsert, 14),
            (BodyKind::Retention, 15),
            (BodyKind::RdfDocument, 16),
        ];
        for (kind, ordinal) in expected {
            let bytes = postcard::to_allocvec(&kind).expect("encode");
            assert_eq!(bytes, vec![ordinal], "{kind:?} ordinal moved");
        }
    }

    /// `TransactionBody` and the enums inside `RdfDocument` are encoded the
    /// same way in the queue envelope: each variant's tag is its position.
    #[test]
    fn transaction_body_ordinals_are_append_only() {
        use super::{RdfDocumentSyntax, RdfWrite, TransactionBody};
        let text = String::new;
        let expected = [
            (TransactionBody::JsonLdInsert(serde_json::Value::Null), 0u8),
            (TransactionBody::JsonLdUpsert(serde_json::Value::Null), 1),
            (TransactionBody::JsonLdUpdate(serde_json::Value::Null), 2),
            (TransactionBody::TurtleInsert(text()), 3),
            (TransactionBody::TurtleUpsert(text()), 4),
            (TransactionBody::TrigUpsert(text()), 5),
            (TransactionBody::Sparql(text()), 6),
            (
                TransactionBody::Cypher {
                    query: text(),
                    params: None,
                },
                7,
            ),
            (
                TransactionBody::JsonLdGraphSync {
                    graph_iri: None,
                    body: serde_json::Value::Null,
                },
                8,
            ),
            (
                TransactionBody::RdfGraphSync {
                    graph_iri: None,
                    text: text(),
                    allow_empty: false,
                },
                9,
            ),
            (
                TransactionBody::GraphInsert {
                    graph_iri: None,
                    payload: super::GraphBody::Rdf(text()),
                },
                10,
            ),
            (TransactionBody::Retention { batch: text() }, 11),
            (
                TransactionBody::RdfDocument {
                    syntax: RdfDocumentSyntax::RdfXml,
                    write: RdfWrite::Insert,
                    text: text(),
                },
                12,
            ),
        ];
        for (body, ordinal) in expected {
            let tag = serde_json::to_value(&body).expect("encode");
            let bytes = postcard::to_allocvec(&body).expect("encode");
            assert_eq!(bytes[0], ordinal, "{tag} ordinal moved");
        }
        let writes = [
            (RdfWrite::Insert, 0u8),
            (RdfWrite::Upsert, 1),
            (
                RdfWrite::GraphSync {
                    graph_iri: None,
                    allow_empty: false,
                },
                2,
            ),
            (RdfWrite::GraphInsert { graph_iri: None }, 3),
        ];
        for (write, ordinal) in writes {
            assert_eq!(postcard::to_allocvec(&write).expect("encode")[0], ordinal);
        }
        assert_eq!(
            postcard::to_allocvec(&RdfDocumentSyntax::RdfXml).expect("encode"),
            [0]
        );
    }
}
