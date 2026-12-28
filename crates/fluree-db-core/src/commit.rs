//! Commit type and DAG-aware commit traversal.
//!
//! This module provides the [`Commit`] type representing a single transaction,
//! [`CommitEnvelope`] for lightweight metadata-only access, and streaming
//! utilities for walking commit history backwards from a HEAD.
//!
//! Commits form a directed acyclic graph (DAG): normal commits have one
//! parent, merge commits have two or more. The traversal functions use
//! BFS with a visited set to handle the DAG correctly, yielding each
//! commit exactly once in reverse-topological order (highest `t` first).
//!
//! The `stop_at_t` parameter stops traversal when all remaining commits
//! have `t <= stop_at_t`, which is typically the index `t` — commits at
//! or below that point are already captured in the index.

pub mod codec;

use crate::error::{Error, Result};
use crate::{CommitId, ContentId, ContentStore, Flake, GraphId};
use codec::format::CommitSignature;
use futures::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Transaction signature — audit record of who submitted a transaction.
///
/// The raw signed transaction (JWS/VC) is stored separately via content-addressed
/// storage. The `txn_id` provides a content-addressed reference to retrieve and
/// re-verify the original signed transaction.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TxnSignature {
    /// Verified signer identity (did:key:z6Mk...)
    pub signer: String,
    /// Content-addressed transaction ID.
    /// References the original signed transaction stored in CAS.
    pub txn_id: Option<String>,
}

// =============================================================================
// Transaction Metadata Types
// =============================================================================

/// Maximum number of txn-meta entries per transaction.
pub const MAX_TXN_META_ENTRIES: usize = 256;

/// Maximum encoded size of txn-meta in bytes (64KB).
pub const MAX_TXN_META_BYTES: usize = 65536;

/// A predicate/object pair for user-provided transaction metadata.
///
/// Uses ns_code + name (like Sid) for compact encoding and resolver compatibility.
/// The subject is implicit — always the commit itself.
///
/// Stored in the commit envelope for replay-safe persistence, then emitted to
/// the txn-meta graph (`g_id=1`) during indexing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TxnMetaEntry {
    /// Predicate namespace code
    pub predicate_ns: u16,
    /// Predicate local name
    pub predicate_name: String,
    /// Object value
    pub value: TxnMetaValue,
}

impl TxnMetaEntry {
    /// Create a new txn-meta entry
    pub fn new(predicate_ns: u16, predicate_name: impl Into<String>, value: TxnMetaValue) -> Self {
        Self {
            predicate_ns,
            predicate_name: predicate_name.into(),
            value,
        }
    }
}

/// Object value for a transaction metadata entry.
///
/// Supports the same value types as normal RDF literals and references,
/// using ns_code + name for compact encoding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TxnMetaValue {
    /// Plain string literal (xsd:string)
    String(String),

    /// Typed literal with explicit datatype (ns_code + name)
    TypedLiteral {
        value: String,
        dt_ns: u16,
        dt_name: String,
    },

    /// Language-tagged string (rdf:langString)
    LangString { value: String, lang: String },

    /// IRI reference (ns_code + name)
    Ref { ns: u16, name: String },

    /// Integer value (xsd:long)
    Long(i64),

    /// Double value (xsd:double)
    ///
    /// Must be finite — NaN, +Inf, -Inf are rejected at parse time.
    Double(f64),

    /// Boolean value (xsd:boolean)
    Boolean(bool),
}

impl TxnMetaValue {
    /// Create a string value
    pub fn string(s: impl Into<String>) -> Self {
        Self::String(s.into())
    }

    /// Create an integer value
    pub fn long(n: i64) -> Self {
        Self::Long(n)
    }

    /// Create a boolean value
    pub fn boolean(b: bool) -> Self {
        Self::Boolean(b)
    }

    /// Create an IRI reference value
    pub fn reference(ns: u16, name: impl Into<String>) -> Self {
        Self::Ref {
            ns,
            name: name.into(),
        }
    }

    /// Create a language-tagged string
    pub fn lang_string(value: impl Into<String>, lang: impl Into<String>) -> Self {
        Self::LangString {
            value: value.into(),
            lang: lang.into(),
        }
    }

    /// Create a typed literal
    pub fn typed_literal(value: impl Into<String>, dt_ns: u16, dt_name: impl Into<String>) -> Self {
        Self::TypedLiteral {
            value: value.into(),
            dt_ns,
            dt_name: dt_name.into(),
        }
    }

    /// Create a double value, returning None if not finite
    pub fn double(n: f64) -> Option<Self> {
        if n.is_finite() {
            Some(Self::Double(n))
        } else {
            None
        }
    }
}

/// A commit represents a single transaction in the ledger
#[derive(Clone, Debug)]
pub struct Commit {
    /// Content identifier (CIDv1). `None` before the commit is serialized
    /// and hashed; `Some(cid)` after hashing or when loaded from storage.
    pub id: Option<ContentId>,

    /// Transaction time (monotonically increasing)
    pub t: i64,

    /// ISO 8601 timestamp of when the commit was created
    pub time: Option<String>,

    /// Flakes in this commit (assertions and retractions)
    pub flakes: Vec<Flake>,

    /// Parent commit references (CID-based).
    /// Empty for genesis, one element for normal commits, two+ for merge commits.
    pub parents: Vec<CommitId>,

    /// Transaction blob CID (content-addressed reference to original txn JSON).
    /// When present, the raw transaction JSON can be loaded from this CID.
    pub txn: Option<ContentId>,

    /// New namespace codes introduced by this commit (code → prefix)
    ///
    /// When transactions introduce new IRIs with prefixes not yet in the
    /// database's namespace table, new codes are allocated and recorded here.
    /// This allows ledger loading to apply namespace updates from commit history.
    pub namespace_delta: HashMap<u16, String>,

    /// Transaction signature (audit metadata: who submitted the transaction)
    pub txn_signature: Option<TxnSignature>,

    /// Commit signatures (cryptographic proof of which node(s) wrote this commit)
    pub commit_signatures: Vec<CommitSignature>,

    /// User-provided transaction metadata (replay-safe).
    ///
    /// Stored in the commit envelope and emitted to the txn-meta graph (`g_id=1`)
    /// during indexing. Each entry becomes a triple with the commit subject.
    pub txn_meta: Vec<TxnMetaEntry>,

    /// Named graph IRI to g_id mappings introduced by this commit.
    ///
    /// When a transaction references named graphs (via TriG GRAPH blocks or
    /// JSON-LD with graph IRIs), this map stores the g_id assignment for each
    /// graph IRI introduced in this commit. This is necessary for:
    ///
    /// 1. **Replay safety**: Commits must be self-contained so that replaying
    ///    the commit chain produces the same g_id assignments.
    /// 2. **Index independence**: g_id assignments in the commit do not depend
    ///    on the current index state, so re-indexing is deterministic.
    ///
    /// Reserved g_ids:
    /// - `0`: default graph
    /// - `1`: txn-meta graph (`#txn-meta`)
    /// - `2+`: user-defined named graphs
    pub graph_delta: HashMap<GraphId, String>,

    /// Graphs this commit drops, by IRI, ascending; the default graph is
    /// [`crate::DEFAULT_GRAPH_IRI`], which no named graph may take.
    ///
    /// A dropped graph's facts before this commit's `t` are no longer
    /// queryable, at the head or as of any earlier `t`; the commits that wrote
    /// them keep them. The drops apply before the commit's `graph_delta` and
    /// flakes, so a commit can drop a graph and write it afresh: writing into a
    /// dropped graph registers it again, under the same g_id. The default
    /// graph can be dropped this way and stays the default graph.
    ///
    /// By IRI, as replay reads `graph_delta`: a reader numbers graphs its own
    /// way (a rebuilt index assigns them in the order it meets them).
    pub graph_drops: Vec<String>,

    /// Ledger-fixed split mode for canonical IRI encoding.
    /// Set in the genesis commit; absent in subsequent commits.
    pub ns_split_mode: Option<crate::ns_encoding::NsSplitMode>,

    /// Set when the commit was read from a redacted replacement: `flakes`
    /// are then only its surviving operations.
    pub redaction: Option<Redaction>,

    /// How the index the commit was staged against typed integers too large
    /// for 64 bits ([`crate::NumBigTyping`]), and so what its retractions of
    /// them name.
    ///
    /// [`Declared`](crate::NumBigTyping::Declared): each retraction names one
    /// term, its declared subtype included. [`ByValue`](crate::NumBigTyping::ByValue):
    /// the commit was written by an earlier release, or against such a
    /// release's index, where every subtype of one big integer was one fact
    /// read back as `xsd:integer`. Its retraction of a big integer retracts
    /// the value under every subtype stored at its slot just before the
    /// commit, whatever subtype it names. The rest of its ops name one term,
    /// as a declared commit's do.
    ///
    /// Carried in the header's [`FLAG_NUM_BIG_DECLARED`](codec::format::FLAG_NUM_BIG_DECLARED),
    /// so a commit keeps it through every copy.
    pub num_big_typing: crate::NumBigTyping,
}

/// What a commit read from a redacted replacement no longer holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Redaction {
    /// The original slot of each flake in [`Commit::flakes`], ascending.
    pub slots: Vec<u32>,
    /// Operations in the original commit.
    pub op_count: u32,
    /// Signers of the original commit, as the redaction proof verified them.
    pub signers: Vec<String>,
}

impl Commit {
    /// Each flake with its operation slot in the original commit. Use this,
    /// not the flake's position, wherever a slot names an occurrence: the
    /// two differ once a commit has been redacted.
    pub fn occurrences(&self) -> impl Iterator<Item = (u32, &Flake)> {
        self.flakes.iter().enumerate().map(|(i, flake)| {
            let slot = match &self.redaction {
                Some(r) => r.slots[i],
                None => i as u32,
            };
            (slot, flake)
        })
    }

    /// The flake at original slot `slot`, if the commit still holds it.
    pub fn at_slot(&self, slot: u32) -> Option<&Flake> {
        match &self.redaction {
            Some(r) => r.slots.binary_search(&slot).ok().map(|i| &self.flakes[i]),
            None => self.flakes.get(slot as usize),
        }
    }

    /// Create a new commit (id is set to `None` until serialized and hashed)
    pub fn new(t: i64, flakes: Vec<Flake>) -> Self {
        Self {
            id: None,
            t,
            time: None,
            flakes,
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::new(),
            txn_signature: None,
            commit_signatures: Vec::new(),
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            graph_drops: Vec::new(),
            ns_split_mode: None,
            redaction: None,
            num_big_typing: crate::NumBigTyping::Declared,
        }
    }

    /// Set the content identifier
    pub fn with_id(mut self, id: ContentId) -> Self {
        self.id = Some(id);
        self
    }

    /// Set the commit timestamp (ISO 8601)
    pub fn with_time(mut self, time: impl Into<String>) -> Self {
        self.time = Some(time.into());
        self
    }

    /// Add a parent commit reference.
    ///
    /// For normal commits, call once. For merge commits, call multiple times
    /// or use [`with_merge_parents`](Self::with_merge_parents).
    pub fn with_parent(mut self, parent: CommitId) -> Self {
        self.parents.push(parent);
        self
    }

    /// Set all parent commit references at once (for merge commits).
    pub fn with_merge_parents(mut self, refs: Vec<CommitId>) -> Self {
        self.parents = refs;
        self
    }

    /// Whether the commit retracts an integer too large for 64 bits by value
    /// ([`Self::num_big_typing`]), so that what it retracts depends on what
    /// was stored before it.
    pub fn retracts_big_integers_by_value(&self) -> bool {
        self.num_big_typing == crate::NumBigTyping::ByValue
            && self.flakes.iter().any(|f| !f.op && f.o.is_big_integer())
    }

    /// Set the transaction CID
    pub fn with_txn(mut self, txn_id: ContentId) -> Self {
        self.txn = Some(txn_id);
        self
    }

    /// Set the namespace delta (new namespace codes introduced by this commit)
    pub fn with_namespace_delta(mut self, delta: HashMap<u16, String>) -> Self {
        self.namespace_delta = delta;
        self
    }

    /// Set the transaction signature (audit metadata)
    pub fn with_txn_signature(mut self, sig: TxnSignature) -> Self {
        self.txn_signature = Some(sig);
        self
    }

    /// Set the user-provided transaction metadata
    pub fn with_txn_meta(mut self, txn_meta: Vec<TxnMetaEntry>) -> Self {
        self.txn_meta = txn_meta;
        self
    }

    /// Iterate over all parent commit CIDs.
    pub fn parent_ids(&self) -> impl Iterator<Item = &ContentId> {
        self.parents.iter()
    }
}

// =============================================================================
// Loading
// =============================================================================

/// Load a single commit from a content store by CID.
pub async fn load_commit_by_id<C: ContentStore + ?Sized>(
    store: &C,
    id: &ContentId,
) -> Result<Commit> {
    let data = store
        .get(id)
        .await
        .map_err(|e| Error::storage(format!("Failed to read commit {id}: {e}")))?;

    let _span = tracing::debug_span!("load_commit", blob_bytes = data.len()).entered();
    let mut commit = codec::read_commit(&data).map_err(|e| Error::invalid_commit(e.to_string()))?;

    // Set the commit's id from the CID we used to load it
    commit.id = Some(id.clone());

    Ok(commit)
}

// =============================================================================
// CommitEnvelope - Lightweight commit metadata without flakes
// =============================================================================

/// Lightweight commit metadata without flakes
///
/// Used for scanning commit history without loading all flake data into memory.
/// This enables memory-bounded batched reindex by allowing a metadata-only
/// backwards scan before forward flake processing.
///
/// Decoded from the binary envelope section of a commit blob (v2 or v3).
#[derive(Clone, Debug)]
pub struct CommitEnvelope {
    /// Transaction time (monotonically increasing)
    pub t: i64,

    /// Parent commit references (CID-based).
    /// Empty for genesis, one element for normal commits, two+ for merge commits.
    pub parents: Vec<CommitId>,

    /// Transaction blob CID (content-addressed reference to original txn JSON)
    pub txn: Option<ContentId>,

    /// New namespace codes introduced by this commit (code → prefix)
    pub namespace_delta: HashMap<u16, String>,

    /// User-provided transaction metadata (replay-safe)
    pub txn_meta: Vec<TxnMetaEntry>,

    /// Named-graph IRI registrations introduced by this commit.
    ///
    /// Same shape as [`Commit::graph_delta`] — `g_id → IRI`. Carried on the
    /// envelope so envelope-only walkers (`walk_dag`, callers of
    /// [`load_commit_envelope_by_id`]) can detect that a particular named
    /// graph has ever been registered without paying for a full ops fetch.
    /// Used by `ApiLedgerConfigProvider` to short-circuit when the config
    /// graph was never registered anywhere in the chain.
    pub graph_delta: HashMap<GraphId, String>,

    /// Graphs this commit drops. Same shape as [`Commit::graph_drops`].
    pub graph_drops: Vec<String>,

    /// Ledger-fixed split mode for canonical IRI encoding.
    /// Set once in the genesis commit; absent in subsequent commits.
    pub ns_split_mode: Option<crate::ns_encoding::NsSplitMode>,

    /// How the commit names big integers it retracts; see
    /// [`Commit::num_big_typing`]. Read from the header.
    pub num_big_typing: crate::NumBigTyping,
}

impl CommitEnvelope {
    /// Iterate over all parent commit CIDs.
    pub fn parent_ids(&self) -> impl Iterator<Item = &ContentId> {
        self.parents.iter()
    }
}

/// Range-fetch probe size for [`load_commit_envelope_by_id`].
///
/// Sized to comfortably hold a commit envelope including the maximum
/// [`MAX_TXN_META_BYTES`] (64 KiB) plus framing, so envelope decode almost
/// always completes in a single byte-range request. On backends without a
/// native `get_range` implementation, the probe fetches the full blob via the
/// trait-default fallback — still a single round trip.
const ENVELOPE_PROBE_LEN: u64 = 128 * 1024;

/// Load a commit envelope (metadata only, no flakes) from a content store by CID.
///
/// Uses [`ContentStore::get_range`] to fetch an envelope-sized window instead
/// of the full commit blob. On remote storage (S3) this drops per-envelope
/// bytes from multi-MB (whole blob: header + envelope + ops + dicts + footer)
/// to ~128 KiB, which is typically one TCP RTT on range-capable backends.
///
/// On backends without native range support, the trait-default falls back to
/// `get` + slice — correct but no bandwidth win.
///
/// Falls back to a full `get` in the rare case that the envelope length
/// declared in the header exceeds [`ENVELOPE_PROBE_LEN`].
///
/// More memory-efficient than [`load_commit_by_id`] when you only need
/// metadata for scanning.
pub async fn load_commit_envelope_by_id<C: ContentStore + ?Sized>(
    store: &C,
    id: &ContentId,
) -> Result<CommitEnvelope> {
    let (envelope, _version) = load_commit_envelope_with_version(store, id).await?;
    Ok(envelope)
}

/// A failed read of commit `id`'s envelope. A missing commit stays
/// [`Error::NotFound`], which callers take as nothing stored.
fn envelope_read_error(id: &ContentId, e: Error) -> Error {
    match e {
        Error::NotFound(what) => Error::NotFound(format!("commit envelope {id}: {what}")),
        other => Error::storage(format!("Failed to read commit envelope {id}: {other}")),
    }
}

/// Internal sibling of [`load_commit_envelope_by_id`] that also reports the
/// commit-blob version byte read from the header.
///
/// Lets envelope-only walkers (notably [`first_t_where_graph_registered`])
/// distinguish v4 envelopes (which carry `graph_delta`) from v3 envelopes
/// (which never encoded it) so they can avoid silently mis-reporting graph
/// registration on legacy chains.
async fn load_commit_envelope_with_version<C: ContentStore + ?Sized>(
    store: &C,
    id: &ContentId,
) -> Result<(CommitEnvelope, u8)> {
    use codec::format::{CommitHeader, HEADER_LEN};

    let probe = store
        .get_range(id, 0..ENVELOPE_PROBE_LEN)
        .await
        .map_err(|e| envelope_read_error(id, e))?;

    if probe.len() < HEADER_LEN {
        return Err(Error::invalid_commit(format!(
            "commit envelope {}: truncated header ({} bytes)",
            id,
            probe.len()
        )));
    }

    // An erased commit reads as its replacement, whose envelope sits after
    // the original's CID and header: decode it whole.
    if codec::replacement::is_replacement(&probe) {
        let data = store
            .get(id)
            .await
            .map_err(|e| envelope_read_error(id, e))?;
        let envelope =
            codec::read_commit_envelope(&data).map_err(|e| Error::invalid_commit(e.to_string()))?;
        return Ok((envelope, codec::format::VERSION));
    }

    // Header byte 4 is the codec version; capture it before the envelope
    // decode dispatches on it. Re-validated against `CommitHeader::read_from`
    // (which rejects unknown versions) below.
    let version_byte = probe[4];

    let header =
        CommitHeader::read_from(&probe).map_err(|e| Error::invalid_commit(e.to_string()))?;
    let needed = HEADER_LEN + header.envelope_len as usize;

    let data = if needed <= probe.len() {
        probe
    } else {
        // Oversized envelope — rare path. Fetch the full blob.
        store
            .get(id)
            .await
            .map_err(|e| envelope_read_error(id, e))?
            .into_vec()
    };

    // Sync decode — span guard lives only for the non-await block so callers
    // remain Send-clean (EnteredSpan is !Send).
    let envelope = {
        let _span =
            tracing::debug_span!("load_commit_envelope_by_id", blob_bytes = data.len()).entered();
        codec::read_commit_envelope(&data).map_err(|e| Error::invalid_commit(e.to_string()))?
    };
    Ok((envelope, version_byte))
}

/// Walk a commit DAG from a head CID, collecting `(t, ContentId)` pairs for
/// all commits with `t > stop_at_t`, sorted by `t` descending.
///
/// Each commit is visited exactly once, across **all** parent edges. This is
/// the building block for [`trace_commit_envelopes_by_id`] and
/// [`trace_commits_by_id`], and the right walk for reachability questions.
/// It is the wrong walk for materializing state: `t` values from different
/// branches share a numeric range but not a clock. Use
/// [`collect_first_parent_cids`] for that.
pub async fn collect_dag_cids<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    stop_at_t: i64,
) -> Result<Vec<(i64, ContentId)>> {
    walk_dag(store, head_id, stop_at_t).await
}

/// Outcome of an envelope-only probe for a named graph's registration.
///
/// Returned by [`first_t_where_graph_registered`]. Callers that gate
/// expensive work on the absence of a registration must distinguish
/// `NotFound` (definitively absent — safe to skip) from `Inconclusive`
/// (probe couldn't determine — must fall through to a full-chain check).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphRegistrationProbe {
    /// Graph IRI was registered at this `t`. Smallest `t` observed across
    /// the walk; later parent paths could not yield a smaller value because
    /// we visit every ancestor before returning.
    Found(i64),
    /// Probe completed and the IRI was not present in any commit's
    /// `graph_delta`. Safe to short-circuit: no flake belonging to the
    /// graph can exist in this chain.
    NotFound,
    /// Probe could not determine registration status — typically because
    /// at least one envelope in the chain was a v3 commit, which never
    /// encoded `graph_delta`. Callers must fall through to a full chain
    /// load if correctness depends on knowing.
    Inconclusive,
}

/// Probe the commit DAG envelope-only to discover whether a named graph
/// IRI `names_graph` accepts was ever registered, and at what `t` it first
/// appeared.
///
/// Walks the chain via byte-range envelope reads (~128 KiB per envelope on
/// range-capable backends), inspects each envelope's `graph_delta` for
/// such an IRI, and returns:
///
/// - [`Found(t)`](GraphRegistrationProbe::Found) — the smallest `t`
///   where one appears in any commit's `graph_delta`.
/// - [`NotFound`](GraphRegistrationProbe::NotFound) — every commit was a
///   v4 envelope and none registered one.
/// - [`Inconclusive`](GraphRegistrationProbe::Inconclusive) — at least one
///   envelope was v3 (or an unknown future version) and could not be
///   inspected for `graph_delta`. Walk short-circuits and returns
///   immediately on first such envelope; callers must fall through to a
///   full-chain load if correctness depends on the answer.
///
/// Used by [`ApiLedgerConfigProvider`][^1] to short-circuit fulltext
/// config resolution on first-ever reindex when the config graph was
/// never written to. For a chain with no config graph at all, this
/// avoids the per-commit full-blob read + zstd decompress + flake
/// construction that `LedgerState::load` would otherwise perform.
///
/// # Cost contract
///
/// Walks the **full DAG** even after a hit because earlier commits on
/// alternate parent branches may carry an earlier registration; on a
/// linear chain this is unavoidable. Per-commit cost is one byte-range
/// envelope read on range-capable backends. The walk is sequential
/// because each envelope reveals its parents; pipeline support is a
/// future optimization (see follow-up notes in the PR description that
/// added this helper).
///
/// [^1]: `crates/fluree-db-api/src/indexer_config_provider.rs`
pub async fn first_t_where_graph_registered<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    names_graph: impl Fn(&str) -> bool,
) -> Result<GraphRegistrationProbe> {
    first_t_where_graph_registered_after(store, head_id, names_graph, 0).await
}

/// [`first_t_where_graph_registered`] over only the commits with
/// `t > after_t`: a commit at or below `after_t` is neither inspected nor
/// walked past. An index at `after_t` already records the graphs its
/// commits registered (`IndexRoot::graph_iris`), so a caller holding one
/// probes just the commits since — one envelope read per new commit,
/// not one per commit since genesis.
pub async fn first_t_where_graph_registered_after<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    names_graph: impl Fn(&str) -> bool,
    after_t: i64,
) -> Result<GraphRegistrationProbe> {
    let mut earliest: Option<i64> = None;
    let mut frontier = vec![head_id.clone()];
    let mut visited = std::collections::HashSet::new();

    while let Some(cid) = frontier.pop() {
        if !visited.insert(cid.clone()) {
            continue;
        }
        let (envelope, version) = load_commit_envelope_with_version(store, &cid).await?;
        if envelope.t <= after_t {
            continue;
        }
        // V3 envelopes (and any pre-v4 format that did not encode
        // `graph_delta`) leave `envelope.graph_delta` empty regardless of
        // what the underlying commit actually registered, so we cannot
        // distinguish "no registration" from "field absent on the wire."
        // Bail to `Inconclusive` so the caller falls through to a
        // correctness-preserving full-chain scan. `CommitBlobVersion::V4`
        // is the only version known to encode `graph_delta`; any other
        // is treated conservatively.
        if version != codec::VERSION {
            return Ok(GraphRegistrationProbe::Inconclusive);
        }
        if envelope.graph_delta.values().any(|iri| names_graph(iri)) {
            earliest = Some(match earliest {
                Some(e) => e.min(envelope.t),
                None => envelope.t,
            });
        }
        for parent_id in envelope.parent_ids() {
            frontier.push(parent_id.clone());
        }
    }

    Ok(match earliest {
        Some(t) => GraphRegistrationProbe::Found(t),
        None => GraphRegistrationProbe::NotFound,
    })
}

/// DAG walk backing [`collect_dag_cids`]. Envelope fetches use
/// [`load_commit_envelope_by_id`] which issues byte-range requests.
async fn walk_dag<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    stop_at_t: i64,
) -> Result<Vec<(i64, ContentId)>> {
    let mut result = Vec::new();
    let mut frontier = vec![head_id.clone()];
    let mut visited = std::collections::HashSet::new();

    while let Some(cid) = frontier.pop() {
        if !visited.insert(cid.clone()) {
            continue;
        }
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if envelope.t <= stop_at_t {
            continue;
        }
        for parent_id in envelope.parent_ids() {
            frontier.push(parent_id.clone());
        }
        result.push((envelope.t, cid));
    }

    // Sort by t descending (highest first = reverse-topological order).
    result.sort_by_key(|b| std::cmp::Reverse(b.0));
    Ok(result)
}

/// First-parent walk backing [`collect_first_parent_cids`] and
/// [`collect_first_parent_cids_with_split_mode`].
///
/// Follows `parents[0]` only. On this lineage `t` is contiguous and strictly
/// decreasing, so the result is already in reverse-topological order without
/// a sort. A merge commit is visited (it carries the folded delta of the
/// branch it merged); the merged branch's own commits are not.
///
/// `NsSplitMode` is encoded only on the genesis commit; the returned value
/// is the genesis-most one seen, captured in the same pass so the rebuild
/// pipeline needs no second fetch per commit.
async fn walk_first_parent<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    stop_at_t: i64,
) -> Result<FirstParentWalk> {
    let mut result = Vec::new();
    let mut split_mode = crate::ns_encoding::NsSplitMode::default();
    let mut lifecycles = Vec::new();
    let mut last_by_value_t = None;
    let mut namespace_codes = HashMap::new();
    let mut next = Some(head_id.clone());

    while let Some(cid) = next {
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if envelope.t <= stop_at_t {
            break;
        }
        // The DAG walk is bounded by its visited set; this walk is bounded by
        // `t` strictly decreasing toward genesis. A parent that does not
        // decrease it is a corrupted chain, not history to replay.
        if let Some(&(child_t, _)) = result.last() {
            if envelope.t >= child_t {
                return Err(Error::invalid_commit(format!(
                    "first-parent chain is not t-decreasing: commit {cid} has t={} \
                     under a child with t={child_t}",
                    envelope.t
                )));
            }
        }
        if let Some(mode) = envelope.ns_split_mode {
            split_mode = mode;
        }
        if envelope.num_big_typing == crate::NumBigTyping::ByValue {
            last_by_value_t.get_or_insert(envelope.t);
        }
        // Newest first, so an older commit's definition of a code replaces a
        // newer one's: the oldest wins, as when the deltas apply in order.
        namespace_codes.extend(
            envelope
                .namespace_delta
                .iter()
                .map(|(c, p)| (*c, p.clone())),
        );
        if !envelope.graph_drops.is_empty() || !envelope.graph_delta.is_empty() {
            lifecycles.push(CommitGraphLifecycle {
                t: envelope.t,
                drops: envelope.graph_drops.clone(),
                written: envelope.graph_delta.values().cloned().collect(),
            });
        }
        // Given that invariant the parent's `t` is at most this one's minus
        // one, so once that is at or below the stop point the parent is out
        // of range and is never fetched.
        next = if envelope.t - 1 > stop_at_t {
            envelope.parent_ids().next().cloned()
        } else {
            None
        };
        result.push((envelope.t, cid));
    }

    Ok(FirstParentWalk {
        commits: result,
        split_mode,
        lifecycles,
        last_by_value_t,
        namespace_codes,
    })
}

/// What [`collect_first_parent_cids_with_split_mode`] reads from a
/// first-parent lineage's envelopes.
#[derive(Debug, Clone)]
pub struct FirstParentWalk {
    /// `(t, ContentId)` of each commit, newest first.
    pub commits: Vec<(i64, ContentId)>,
    /// The lineage's `NsSplitMode`, from its genesis commit.
    pub split_mode: crate::ns_encoding::NsSplitMode,
    /// Newest first, the graph lifecycle of every commit that drops or
    /// registers a graph.
    pub lifecycles: Vec<CommitGraphLifecycle>,
    /// The `t` of the newest commit staged by value
    /// ([`Commit::num_big_typing`]), if any.
    pub last_by_value_t: Option<i64>,
    /// Every namespace code the walked commits' `namespace_delta`s define,
    /// with the prefix its oldest definition gives it. A commit can use a
    /// code that only a later commit publishes (a parallel bulk import
    /// publishes in commit order whichever chunk allocated it), so a build
    /// that resolves commits in order needs these before the first.
    pub namespace_codes: HashMap<u16, String>,
}

/// One commit's graph lifecycle, as the first-parent walk reads it from the
/// envelope: the graphs it drops (`Commit::graph_drops`) and the graphs its
/// `graph_delta` writes.
#[derive(Debug, Clone)]
pub struct CommitGraphLifecycle {
    /// The commit's `t`.
    pub t: i64,
    /// The graphs it drops, by IRI.
    pub drops: Vec<String>,
    /// The graphs its `graph_delta` writes, by IRI.
    pub written: Vec<String>,
}

/// Walk a branch's first-parent lineage from a head CID, collecting
/// `(t, ContentId)` pairs for all commits with `t > stop_at_t`, newest first.
///
/// This is the walk for **materializing a branch's state**: loading novelty,
/// building an index, replaying commits, or computing what a branch changed
/// since a point on its own timeline. A merge commit already carries the
/// folded flakes of the branch it merged, so its first-parent lineage is
/// self-contained; descending into merge parents would replay the source
/// branch's commits a second time, stamped with `t` values from *that*
/// branch's clock. Use [`collect_dag_cids`] only for reachability questions
/// (common ancestors, blob copying, packing, verification).
///
/// Returns an error when the chain's `t` fails to strictly decrease toward
/// genesis, rather than replaying a corrupted lineage into novelty or an
/// index build.
pub async fn collect_first_parent_cids<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    stop_at_t: i64,
) -> Result<Vec<(i64, ContentId)>> {
    Ok(walk_first_parent(store, head_id, stop_at_t).await?.commits)
}

/// Like [`collect_first_parent_cids`], and also return the authoritative
/// `NsSplitMode` for the lineage, newest first the graph lifecycle of every
/// commit that drops or registers a graph (what a rebuild needs to leave out
/// what the drops took), the newest commit staged by value, and every
/// namespace code the lineage's commits publish.
pub async fn collect_first_parent_cids_with_split_mode<C: ContentStore + ?Sized>(
    store: &C,
    head_id: &ContentId,
    stop_at_t: i64,
) -> Result<FirstParentWalk> {
    walk_first_parent(store, head_id, stop_at_t).await
}

/// Stream commit envelopes from head backwards in reverse-topological order.
///
/// Walks the commit DAG, yielding `(ContentId, CommitEnvelope)` pairs ordered
/// by descending `t`. Each commit is yielded exactly once. Handles merge
/// commits with multiple parents.
///
/// Note: each envelope is loaded twice — once during `collect_dag_cids` to
/// discover parents and `t` for ordering, and once when yielded. Both loads
/// go through [`load_commit_envelope_by_id`] which issues byte-range requests
/// (typically ~128 KiB per envelope on range-capable backends), so the
/// bandwidth cost is small relative to a full-blob fetch, but two round trips
/// per commit remain. Acceptable for trace/debug callers; hot paths should
/// prefer a single-pass design.
pub fn trace_commit_envelopes_by_id<C: ContentStore + Clone + 'static>(
    store: C,
    head_id: ContentId,
    stop_at_t: i64,
) -> impl Stream<Item = Result<(ContentId, CommitEnvelope)>> {
    // Collect all CIDs first, then stream them.
    stream::unfold(
        None::<std::result::Result<std::vec::IntoIter<(i64, ContentId)>, ()>>,
        move |state| {
            let store = store.clone();
            let head_id = head_id.clone();
            async move {
                let mut iter = match state {
                    Some(Ok(iter)) => iter,
                    Some(Err(())) => return None,
                    None => {
                        // First call: walk the DAG and collect all CIDs.
                        match collect_dag_cids(&store, &head_id, stop_at_t).await {
                            Ok(cids) => cids.into_iter(),
                            Err(e) => return Some((Err(e), Some(Err(())))),
                        }
                    }
                };

                // Yield next envelope.
                let (_t, cid) = iter.next()?;
                match load_commit_envelope_by_id(&store, &cid).await {
                    Ok(env) => Some((Ok((cid, env)), Some(Ok(iter)))),
                    Err(e) => Some((Err(e), Some(Err(())))),
                }
            }
        },
    )
}

/// Stream commits from head backwards in reverse-topological order.
///
/// Walks the commit DAG, yielding full [`Commit`] values ordered by
/// descending `t`. Each commit is yielded exactly once, across all parent
/// edges. For state materialization use [`trace_first_parent_commits_by_id`].
pub fn trace_commits_by_id<C: ContentStore + Clone + 'static>(
    store: C,
    head_id: ContentId,
    stop_at_t: i64,
) -> impl Stream<Item = Result<Commit>> {
    stream::unfold(
        None::<std::result::Result<std::vec::IntoIter<(i64, ContentId)>, ()>>,
        move |state| {
            let store = store.clone();
            let head_id = head_id.clone();
            async move {
                let mut iter = match state {
                    Some(Ok(iter)) => iter,
                    Some(Err(())) => return None,
                    None => match collect_dag_cids(&store, &head_id, stop_at_t).await {
                        Ok(cids) => cids.into_iter(),
                        Err(e) => return Some((Err(e), Some(Err(())))),
                    },
                };

                let (_t, cid) = iter.next()?;
                match load_commit_by_id(&store, &cid).await {
                    Ok(commit) => Some((Ok(commit), Some(Ok(iter)))),
                    Err(e) => Some((Err(e), Some(Err(())))),
                }
            }
        },
    )
}

/// Stream commits along a branch's first-parent lineage, newest first.
///
/// The streaming counterpart of [`collect_first_parent_cids`]: yields full
/// [`Commit`] values for every commit with `t > stop_at_t` on the lineage,
/// never descending into merge parents.
///
/// Single pass: each commit blob is read once and its first parent followed
/// from it, so a lineage costs one round trip per commit rather than the
/// envelope-then-blob pair the DAG stream needs to order its result. The
/// `t`-decreasing guard of [`collect_first_parent_cids`] applies here too,
/// and bounds the walk the same way.
pub fn trace_first_parent_commits_by_id<C: ContentStore + Clone + 'static>(
    store: C,
    head_id: ContentId,
    stop_at_t: i64,
) -> impl Stream<Item = Result<Commit>> {
    // State: the next commit to load, plus the `t` of the one just yielded.
    // `None` ends the stream: the lineage is exhausted, the stop point is
    // reached, or an error has already surfaced.
    stream::unfold(Some((head_id, None::<i64>)), move |state| {
        let store = store.clone();
        async move {
            let (cid, child_t) = state?;
            let commit = match load_commit_by_id(&store, &cid).await {
                Ok(commit) => commit,
                Err(e) => return Some((Err(e), None)),
            };
            if commit.t <= stop_at_t {
                return None;
            }
            if let Some(child_t) = child_t {
                if commit.t >= child_t {
                    return Some((
                        Err(Error::invalid_commit(format!(
                            "first-parent chain is not t-decreasing: commit {cid} has \
                             t={} under a child with t={child_t}",
                            commit.t
                        ))),
                        None,
                    ));
                }
            }
            // As in the collector: the parent cannot reach above `t - 1`, so
            // there is nothing to fetch once that is at or below the stop.
            let next = if commit.t - 1 > stop_at_t {
                commit
                    .parents
                    .first()
                    .cloned()
                    .map(|parent| (parent, Some(commit.t)))
            } else {
                None
            };
            Some((Ok(commit), next))
        }
    })
}

// =============================================================================
// Common Ancestor
// =============================================================================

/// The most recent common ancestor between two commit chains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommonAncestor {
    /// CID of the common commit.
    pub commit_id: ContentId,
    /// Transaction time of the common commit.
    pub t: i64,
}

/// Find the most recent common ancestor of two commit DAGs.
///
/// Uses dual-frontier BFS: expands both frontiers by following all parents,
/// and stops when a CID visited from one side appears in the other's visited
/// set. Handles merge commits with multiple parents correctly.
///
/// Returns an error if the DAGs share no common ancestor (should not happen
/// for branches within the same ledger, since they share a genesis commit).
pub async fn find_common_ancestor<C: ContentStore>(
    store: &C,
    head_a: &ContentId,
    head_b: &ContentId,
) -> Result<CommonAncestor> {
    if head_a == head_b {
        let envelope = load_commit_envelope_by_id(store, head_a).await?;
        return Ok(CommonAncestor {
            commit_id: head_a.clone(),
            t: envelope.t,
        });
    }

    let mut visited_a = std::collections::HashSet::new();
    let mut visited_b = std::collections::HashSet::new();
    // Frontier entries: (t, cid). We advance whichever frontier has the higher max-t.
    let mut frontier_a = Vec::new();
    let mut frontier_b = Vec::new();

    // Seed both frontiers.
    let env_a = load_commit_envelope_by_id(store, head_a).await?;
    visited_a.insert(head_a.clone());
    frontier_a.push((env_a.t, head_a.clone()));

    let env_b = load_commit_envelope_by_id(store, head_b).await?;
    visited_b.insert(head_b.clone());
    frontier_b.push((env_b.t, head_b.clone()));

    // Check initial overlap.
    if visited_a.contains(head_b) {
        return Ok(CommonAncestor {
            commit_id: head_b.clone(),
            t: env_b.t,
        });
    }
    if visited_b.contains(head_a) {
        return Ok(CommonAncestor {
            commit_id: head_a.clone(),
            t: env_a.t,
        });
    }

    loop {
        let max_a = frontier_a.iter().map(|(t, _)| *t).max();
        let max_b = frontier_b.iter().map(|(t, _)| *t).max();

        match (max_a, max_b) {
            (None, None) => {
                return Err(Error::invalid_commit(
                    "commit chains have no common ancestor".to_string(),
                ));
            }
            (Some(ta), Some(tb)) if ta >= tb => {
                // Advance frontier A: pop highest-t entry, expand its parents.
                if let Some(ancestor) =
                    advance_frontier(store, &mut frontier_a, &mut visited_a, &visited_b).await?
                {
                    return Ok(ancestor);
                }
            }
            _ => {
                // Advance frontier B.
                if let Some(ancestor) =
                    advance_frontier(store, &mut frontier_b, &mut visited_b, &visited_a).await?
                {
                    return Ok(ancestor);
                }
            }
        }
    }
}

/// Pop the highest-t entry from a frontier, load its parents, and check if
/// any newly-visited CID appears in the other side's visited set.
async fn advance_frontier<C: ContentStore>(
    store: &C,
    frontier: &mut Vec<(i64, ContentId)>,
    visited: &mut std::collections::HashSet<ContentId>,
    other_visited: &std::collections::HashSet<ContentId>,
) -> Result<Option<CommonAncestor>> {
    if frontier.is_empty() {
        return Ok(None);
    }
    // Find and remove the highest-t entry.
    let max_idx = frontier
        .iter()
        .enumerate()
        .max_by_key(|(_, (t, _))| *t)
        .map(|(i, _)| i)
        .unwrap();
    let (_t, cid) = frontier.swap_remove(max_idx);

    let envelope = load_commit_envelope_by_id(store, &cid).await?;
    for parent_id in envelope.parent_ids() {
        if visited.insert(parent_id.clone()) {
            let parent_env = load_commit_envelope_by_id(store, parent_id).await?;
            if other_visited.contains(parent_id) {
                return Ok(Some(CommonAncestor {
                    commit_id: parent_id.clone(),
                    t: parent_env.t,
                }));
            }
            frontier.push((parent_env.t, parent_id.clone()));
        }
    }
    Ok(None)
}

// =============================================================================
// Branch comparison
// =============================================================================

/// One branch's side of a divergence. Built by [`diff_branches`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BranchSide {
    /// Every commit on the branch's line above the point where the other
    /// side's history takes over, oldest first. Folding these gives the
    /// branch's state, so this is what a merge applies and what a rebase
    /// replays.
    pub commits: Vec<ContentId>,
    /// The commits among them that carry the branch's own changes. A merge
    /// whose merged-in history the other side already holds is left out,
    /// because its changes came from that side. This is what conflict
    /// detection compares.
    ///
    /// Such a merge stays in `commits`, because part of what it carries is
    /// its own: its flakes on keys the branch changed earlier are how it
    /// resolved that overlap, and dropping them would undo the resolution.
    /// Its remaining flakes copy the other side's changes, so a caller that
    /// folds or replays `commits` must leave those out.
    pub own: Vec<ContentId>,
    /// Whether one of `commits` drops a graph (`Commit::graph_drops`). A drop
    /// is no set of flakes to fold or replay onto other history, so an
    /// operation that would do either refuses.
    pub drops_graphs: bool,
}

/// What two branches changed since they last shared a commit. Built by
/// [`diff_branches`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchDiff {
    /// The most recent commit both branches hold. It is taken from the
    /// source's line when that line has one above the fork, and from the
    /// target's line otherwise. When each branch has merged the other,
    /// their two cut points differ and this reports the source's.
    pub base: ContentId,
    /// The source's side of the divergence.
    pub source: BranchSide,
    /// The target's side of the divergence.
    pub target: BranchSide,
    /// Every commit reachable from the source's head that the target does
    /// not hold, parents before children. These are the commits the target
    /// needs copied into its own storage.
    pub source_only: Vec<ContentId>,
    /// Whether the target's head is on the source's first-parent line. Only
    /// then can the target adopt the source's head and keep its own `t`
    /// rising.
    pub fast_forward: bool,
}

/// Compare two branches by commit identity.
///
/// Each branch numbers its commits from its own fork point, so a `t` from one
/// branch means nothing on the other. This walk never compares them. It
/// follows first-parent lines, and it follows merge parents into the branches
/// they brought in.
///
/// Returns an error when the two branches share no commit.
pub async fn diff_branches<C: ContentStore + ?Sized>(
    store: &C,
    source_head: &ContentId,
    target_head: &ContentId,
) -> Result<BranchDiff> {
    // Walk the source's line until it meets the target's line. That meeting
    // point is the fork, and it bounds every other walk here.
    let mut target_line = FirstParentLine::new(target_head.clone());
    let mut source_line = Vec::new();
    let mut next = Some(source_head.clone());
    let mut child_t = None;
    let mut fork = None;
    while let Some(cid) = next.take() {
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if let Some(child_t) = child_t {
            if envelope.t >= child_t {
                return Err(Error::invalid_commit(format!(
                    "first-parent chain is not t-decreasing: commit {cid} has t={} \
                     under a child with t={child_t}",
                    envelope.t
                )));
            }
        }
        child_t = Some(envelope.t);
        if target_line.contains(store, &cid, envelope.t).await? {
            fork = Some(cid.clone());
            source_line.push((cid, envelope));
            break;
        }
        next = envelope.parents.first().cloned();
        source_line.push((cid, envelope));
    }
    let Some(fork) = fork else {
        return Err(Error::invalid_commit(format!(
            "commits {source_head} and {target_head} share no history"
        )));
    };

    // The target's line down to the same fork.
    let mut target_line_commits = Vec::new();
    let mut next = Some(target_head.clone());
    let mut child_t = None;
    while let Some(cid) = next.take() {
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if let Some(child_t) = child_t {
            if envelope.t >= child_t {
                return Err(Error::invalid_commit(format!(
                    "first-parent chain is not t-decreasing: commit {cid} has t={} \
                     under a child with t={child_t}",
                    envelope.t
                )));
            }
        }
        child_t = Some(envelope.t);
        if cid == fork {
            target_line_commits.push((cid, envelope));
            break;
        }
        next = envelope.parents.first().cloned();
        target_line_commits.push((cid, envelope));
    }

    // Each side's history above the fork. A merge parent leads into the
    // branch it brought in, which is walked until it rejoins shared history.
    let shared = FirstParentLine::new(fork.clone());
    let mut source_ancestry = Ancestry::above(shared.clone(), &source_line);
    let mut target_ancestry = Ancestry::above(shared, &target_line_commits);
    source_ancestry.expand(store).await?;
    target_ancestry.expand(store).await?;

    let source = line_above(&source_line, &target_ancestry);
    let target = line_above(&target_line_commits, &source_ancestry);
    // The most recent commit both sides hold. It sits on one branch's line
    // and arrived on the other through a merge. Without such a merge it is
    // the fork.
    let base = most_recent_shared(&source_line, &target_ancestry)
        .or_else(|| most_recent_shared(&target_line_commits, &source_ancestry))
        .unwrap_or(fork.clone());

    let source_only = missing_from(store, source_head, &mut target_ancestry).await?;

    Ok(BranchDiff {
        base,
        source,
        target,
        source_only,
        fast_forward: fork == *target_head,
    })
}

/// The commits reachable from `head` that `other` does not hold, parents
/// before children.
async fn missing_from<C: ContentStore + ?Sized>(
    store: &C,
    head: &ContentId,
    other: &mut Ancestry,
) -> Result<Vec<ContentId>> {
    let mut missing = Vec::new();
    let mut seen = std::collections::HashSet::new();
    // Each commit is emitted after the parents pushed above it. The history
    // is acyclic. A parent already seen has already been emitted.
    let mut stack = vec![(head.clone(), false)];
    while let Some((cid, expanded)) = stack.pop() {
        if expanded {
            missing.push(cid);
            continue;
        }
        if !seen.insert(cid.clone()) {
            continue;
        }
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if other.holds(store, &cid, envelope.t).await? {
            continue;
        }
        stack.push((cid, true));
        stack.extend(envelope.parents.into_iter().map(|parent| (parent, false)));
    }
    Ok(missing)
}

/// The line's most recent commit that the other side's history holds, if it
/// is above the fork. The fork itself is the last commit on the line.
fn most_recent_shared(line: &[(ContentId, CommitEnvelope)], other: &Ancestry) -> Option<ContentId> {
    line.iter()
        .take(line.len().saturating_sub(1))
        .map(|(cid, _)| cid)
        .find(|cid| other.contains(cid))
        .cloned()
}

/// The line's commits above the first one the other side's history holds,
/// oldest first, and which of them carry the branch's own changes.
fn line_above(line: &[(ContentId, CommitEnvelope)], other: &Ancestry) -> BranchSide {
    let above = line.iter().take_while(|(cid, _)| !other.contains(cid));
    let mut commits = Vec::new();
    let mut own = Vec::new();
    let mut drops_graphs = false;
    for (cid, envelope) in above {
        let merged_in = &envelope.parents[1.min(envelope.parents.len())..];
        if merged_in.is_empty() || !merged_in.iter().all(|p| other.contains(p)) {
            own.push(cid.clone());
        }
        drops_graphs |= !envelope.graph_drops.is_empty();
        commits.push(cid.clone());
    }
    commits.reverse();
    own.reverse();
    BranchSide {
        commits,
        own,
        drops_graphs,
    }
}

// =============================================================================
// Transfer planning
// =============================================================================

/// The commits a receiver needs to advance a branch. Built by
/// [`plan_commit_transfer`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitTransferPlan {
    /// The first-parent line above the base. The receiver replays these
    /// commits. The last one becomes its head.
    pub lineage: Vec<ContentId>,
    /// The commits that merges on the line brought in. The receiver stores
    /// these commits without replaying them. Each merge commit already
    /// carries their combined changes.
    pub merged: Vec<ContentId>,
}

/// One page of a transfer plan. Built by [`plan_commit_transfer_page`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitTransferPage {
    /// This page's share of the plan.
    pub plan: CommitTransferPlan,
    /// The commit the next page starts from. It is `None` on the last page.
    pub next: Option<ContentId>,
}

/// Plan the transfer of a branch from `base` to `head`.
///
/// `base` is the receiver's head. It is `None` when the receiver has no
/// commits.
///
/// `lineage` comes back oldest first. `merged` comes back parents before
/// children.
///
/// Returns `None` when `base` is not on the first-parent line of `head`. The
/// receiver cannot fast-forward to `head` in that case.
///
/// `merged` holds only commits the receiver lacks. The walk stops at every
/// commit reachable from the base, so a branch merged twice sends only what
/// it gained between the two merges.
pub async fn plan_commit_transfer<C: ContentStore + ?Sized>(
    store: &C,
    head: &ContentId,
    base: Option<&ContentId>,
) -> Result<Option<CommitTransferPlan>> {
    Ok(plan_commit_transfer_page(store, head, base, usize::MAX)
        .await?
        .map(|page| page.plan))
}

/// Plan one page of the transfer of a branch from `base` to `from`.
///
/// The page holds at most `limit` commits, counting its line and the
/// commits its merges brought in, walking down from `from`. A page always
/// holds at least one line commit, so paging always advances, and one merge
/// can therefore carry the page past `limit`. The next page starts at
/// `next` with the same `base`.
///
/// Returns `None` under the same condition as [`plan_commit_transfer`]. A
/// page that ends above the base cannot detect it. The page that reaches the
/// base does.
///
/// A commit that merges on two pages both brought in appears on both pages.
pub async fn plan_commit_transfer_page<C: ContentStore + ?Sized>(
    store: &C,
    from: &ContentId,
    base: Option<&ContentId>,
    limit: usize,
) -> Result<Option<CommitTransferPage>> {
    let base = match base {
        Some(base) if base == from => return Ok(Some(CommitTransferPage::default())),
        Some(base) if !store.has(base).await? => return Ok(None),
        Some(base) => Some((base, load_commit_envelope_by_id(store, base).await?.t)),
        None => None,
    };

    // Walk the line down to the base, or until the page is full, taking
    // what each merge brought in as it goes.
    let mut lineage = Vec::new();
    let mut merged = Vec::new();
    let mut seen = std::collections::HashSet::new();
    // The line as walked so far, and where it continues. The merged-in walk
    // stops at it. A commit above `from` cannot be an ancestor of a merge at
    // or below it.
    let mut line = FirstParentLine::new(from.clone());
    // What the receiver already holds. The merged-in walk stops at it, so a
    // branch merged twice sends only the commits it gained since.
    let mut held = Ancestry::reaching(base.map(|(base_id, _)| base_id.clone()));
    let mut next = Some(from.clone());
    let mut child_t = None;
    // The line commit under this page, and whether the page filled first.
    let mut below = None;
    let mut full = false;
    while let Some(cid) = next.take() {
        // Both lists count toward the page. One merge can bring in a whole
        // branch, so counting the line alone would not bound the page. A
        // page always takes one line commit, so paging always advances.
        if !lineage.is_empty() && lineage.len() + merged.len() >= limit {
            below = Some(cid);
            full = true;
            break;
        }
        let envelope = load_commit_envelope_by_id(store, &cid).await?;
        if let Some((base_id, base_t)) = base {
            if envelope.t <= base_t {
                if cid == *base_id {
                    below = Some(cid);
                    break;
                }
                return Ok(None);
            }
        }
        if let Some(child_t) = child_t {
            if envelope.t >= child_t {
                return Err(Error::invalid_commit(format!(
                    "first-parent chain is not t-decreasing: commit {cid} has t={} \
                     under a child with t={child_t}",
                    envelope.t
                )));
            }
        }
        child_t = Some(envelope.t);
        let mut parents = envelope.parents.into_iter();
        let first_parent = parents.next();
        line.walked(cid.clone(), envelope.t, &first_parent);
        lineage.push(cid);

        // What this commit's merges brought in. Each commit is emitted after
        // the parents pushed above it. The history is acyclic, so a parent
        // already seen has already been emitted, on this page or an earlier
        // one in this walk.
        let mut stack: Vec<(ContentId, bool)> =
            parents.rev().map(|parent| (parent, false)).collect();
        while let Some((cid, expanded)) = stack.pop() {
            if expanded {
                merged.push(cid);
                continue;
            }
            if !seen.insert(cid.clone()) {
                continue;
            }
            // The receiver has it, or this transfer's line carries it. The
            // receiver is asked first, since that walk never loads the line
            // of a commit whose `t` comes from another branch.
            if held.reaches(store, &cid).await? {
                continue;
            }
            let envelope = load_commit_envelope_by_id(store, &cid).await?;
            if line.contains(store, &cid, envelope.t).await? {
                continue;
            }
            stack.push((cid, true));
            stack.extend(envelope.parents.into_iter().map(|parent| (parent, false)));
        }

        next = first_parent;
        if next.is_none() && base.is_some() {
            // The line reached genesis without meeting the base.
            return Ok(None);
        }
    }
    lineage.reverse();
    let next_page = below.filter(|cid| full && base.is_none_or(|(base_id, _)| cid != base_id));

    Ok(Some(CommitTransferPage {
        plan: CommitTransferPlan { lineage, merged },
        next: next_page,
    }))
}

/// A set of commits closed under parents: every commit a walk from its roots
/// reaches, through every parent.
///
/// The walk runs on demand. [`Ancestry::expand`] runs it to the end, and
/// [`Ancestry::reaches`] runs it only as far as one answer needs. A commit
/// the roots reach is usually found early, because a merge's commits sit
/// near the branch's head. A commit they do not reach exhausts the walk,
/// which then answers from memory.
struct Ancestry {
    members: std::collections::HashSet<ContentId>,
    /// Parents still to walk.
    frontier: Vec<ContentId>,
    /// A line the walk stops at, and whose commits the ancestry holds. A
    /// commit on it carries everything behind it. It is empty when nothing
    /// bounds the walk.
    stop: FirstParentLine,
}

impl Ancestry {
    /// What a branch's line adds above `stop`: the line itself, plus every
    /// commit its merges brought in.
    fn above(stop: FirstParentLine, line: &[(ContentId, CommitEnvelope)]) -> Self {
        Self {
            members: line.iter().map(|(cid, _)| cid.clone()).collect(),
            frontier: line
                .iter()
                .flat_map(|(_, envelope)| envelope.parents.iter().skip(1))
                .cloned()
                .collect(),
            stop,
        }
    }

    /// Every commit `roots` reach. Nothing bounds this walk but genesis.
    fn reaching(roots: impl IntoIterator<Item = ContentId>) -> Self {
        Self {
            members: std::collections::HashSet::new(),
            frontier: roots.into_iter().collect(),
            stop: FirstParentLine::empty(),
        }
    }

    /// Run the walk to the end.
    async fn expand<C: ContentStore + ?Sized>(&mut self, store: &C) -> Result<()> {
        while self.step(store).await?.is_some() {}
        Ok(())
    }

    /// Whether the walk reaches `cid`, running it only that far.
    async fn reaches<C: ContentStore + ?Sized>(
        &mut self,
        store: &C,
        cid: &ContentId,
    ) -> Result<bool> {
        if self.members.contains(cid) {
            return Ok(true);
        }
        while let Some(reached) = self.step(store).await? {
            if reached == *cid {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// [`Self::reaches`], answered from the walk already run.
    fn contains(&self, cid: &ContentId) -> bool {
        self.members.contains(cid) || self.stop.members.contains(cid)
    }

    /// Whether the ancestry holds `cid`: the walk reaches it, or it is on
    /// the line the walk stops at. `t` is `cid`'s own `t`.
    async fn holds<C: ContentStore + ?Sized>(
        &mut self,
        store: &C,
        cid: &ContentId,
        t: i64,
    ) -> Result<bool> {
        Ok(self.reaches(store, cid).await? || self.stop.contains(store, cid, t).await?)
    }

    /// Walk one commit of the frontier. Returns the commit it reached, or
    /// `None` once the frontier is spent.
    async fn step<C: ContentStore + ?Sized>(&mut self, store: &C) -> Result<Option<ContentId>> {
        while let Some(cid) = self.frontier.pop() {
            if self.members.contains(&cid) {
                continue;
            }
            let envelope = load_commit_envelope_by_id(store, &cid).await?;
            if self.stop.contains(store, &cid, envelope.t).await? {
                continue;
            }
            self.frontier.extend(envelope.parents);
            self.members.insert(cid.clone());
            return Ok(Some(cid));
        }
        Ok(None)
    }
}

/// A first-parent line. Its members are loaded only as deep as a query needs.
#[derive(Clone)]
struct FirstParentLine {
    members: std::collections::HashSet<ContentId>,
    next: Option<ContentId>,
    lowest_t: i64,
}

impl FirstParentLine {
    fn new(head: ContentId) -> Self {
        Self {
            members: std::collections::HashSet::new(),
            next: Some(head),
            lowest_t: i64::MAX,
        }
    }

    /// A line with no commits. It holds nothing and loads nothing.
    fn empty() -> Self {
        Self {
            members: std::collections::HashSet::new(),
            next: None,
            lowest_t: i64::MAX,
        }
    }

    /// Record a commit the caller walked, and where the line continues
    /// below it. The lazy cursor only moves down, because a query may have
    /// loaded deeper already.
    fn walked(&mut self, cid: ContentId, t: i64, next: &Option<ContentId>) {
        if t < self.lowest_t {
            self.lowest_t = t;
            self.next.clone_from(next);
        }
        self.members.insert(cid);
    }

    /// Whether commit `cid` is on the line. `t` is that commit's `t`.
    async fn contains<C: ContentStore + ?Sized>(
        &mut self,
        store: &C,
        cid: &ContentId,
        t: i64,
    ) -> Result<bool> {
        if self.members.contains(cid) {
            return Ok(true);
        }
        // The line's `t` decreases toward genesis. Loading can therefore stop
        // at `t`. A commit from another branch carries another clock, so `t`
        // can send this walk to genesis.
        while self.lowest_t > t {
            let Some(next) = self.next.take() else {
                break;
            };
            let envelope = load_commit_envelope_by_id(store, &next).await?;
            // A line's `t` decreases toward genesis. Taking the minimum
            // keeps the loop finite on a chain that does not.
            self.lowest_t = self.lowest_t.min(envelope.t);
            self.next = envelope.parents.into_iter().next();
            self.members.insert(next);
        }
        Ok(self.members.contains(cid))
    }
}

// =============================================================================
// CommitSummary - lightweight per-commit info for diff/log views
// =============================================================================

/// Per-commit summary suitable for diff/log views.
///
/// Built by counting [`Flake`] ops on a loaded [`Commit`]. The optional
/// `message` is extracted from `txn_meta` when an entry with predicate
/// `f:message` (namespace `FLUREE_DB`, local name `"message"`) is present
/// and its value is a plain string. Other conventions are not recognized
/// today.
#[derive(Clone, Debug, Serialize)]
pub struct CommitSummary {
    pub t: i64,
    pub commit_id: ContentId,
    /// ISO 8601 from [`Commit::time`]. `None` for legacy commits without a timestamp.
    pub time: Option<String>,
    pub asserts: usize,
    pub retracts: usize,
    pub flake_count: usize,
    /// Extracted from [`Commit::txn_meta`] when an `f:message` entry with a
    /// string value is present. Often `None`.
    pub message: Option<String>,
}

/// Build a [`CommitSummary`] from a fully-loaded [`Commit`].
///
/// Pure function — no I/O. The `commit.id` must be `Some` (it always is for
/// commits loaded via [`load_commit_by_id`]).
pub fn commit_to_summary(commit: &Commit) -> CommitSummary {
    let commit_id = commit
        .id
        .clone()
        .expect("commit_to_summary requires a Commit with id set (loaded via load_commit_by_id)");

    let mut asserts = 0usize;
    let mut retracts = 0usize;
    for f in &commit.flakes {
        if f.op {
            asserts += 1;
        } else {
            retracts += 1;
        }
    }

    let message = commit.txn_meta.iter().find_map(|entry| {
        if entry.predicate_ns == fluree_vocab::namespaces::FLUREE_DB
            && entry.predicate_name == "message"
        {
            if let TxnMetaValue::String(s) = &entry.value {
                return Some(s.clone());
            }
        }
        None
    });

    CommitSummary {
        t: commit.t,
        commit_id,
        time: commit.time.clone(),
        asserts,
        retracts,
        flake_count: commit.flakes.len(),
        message,
    }
}

/// Walk commits from `head` back to `stop_at_t` (exclusive), summarising each.
///
/// Returns `(summaries, total_count)`. `summaries` is newest-first (descending
/// `t`) and capped by `max`. `total_count` always reflects the full divergence
/// regardless of cap; truncation is implied by `summaries.len() < total_count`.
///
/// Reuses [`collect_dag_cids`] (one byte-range envelope read per commit in
/// the divergence) plus one full [`load_commit_by_id`] per summary returned.
pub async fn walk_commit_summaries<C: ContentStore>(
    store: &C,
    head: &ContentId,
    stop_at_t: i64,
    max: Option<usize>,
) -> Result<(Vec<CommitSummary>, usize)> {
    let dag = collect_dag_cids(store, head, stop_at_t).await?;
    let total = dag.len();
    let take_n = max.map_or(total, |cap| cap.min(total));
    let mut summaries = Vec::with_capacity(take_n);
    for (_t, cid) in dag.iter().take(take_n) {
        let commit = load_commit_by_id(store, cid).await?;
        summaries.push(commit_to_summary(&commit));
    }
    Ok((summaries, total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContentKind, Flake, FlakeValue, MemoryContentStore, Sid};

    fn make_test_content_id(kind: ContentKind, label: &str) -> ContentId {
        ContentId::new(kind, label.as_bytes())
    }

    fn make_test_flake(s: i64, p: i64, o: i64, t: i64) -> Flake {
        Flake::new(
            Sid::new(s as u16, format!("s{s}")),
            Sid::new(p as u16, format!("p{p}")),
            FlakeValue::Long(o),
            Sid::new(2, "long"),
            t,
            true,
            None,
        )
    }

    #[tokio::test]
    async fn test_commit_creation() {
        let flakes = vec![make_test_flake(1, 2, 42, 1)];
        let commit = Commit::new(1, flakes);

        assert_eq!(commit.t, 1);
        assert_eq!(commit.flakes.len(), 1);
        assert!(commit.parents.is_empty());
        assert!(commit.id.is_none());
    }

    #[tokio::test]
    async fn test_commit_chain() {
        let id1 = make_test_content_id(ContentKind::Commit, "commit-1");
        let id2 = make_test_content_id(ContentKind::Commit, "commit-2");

        let commit1 = Commit::new(1, vec![]);
        let commit2 = Commit::new(2, vec![]).with_parent(id1.clone());
        let commit3 = Commit::new(3, vec![]).with_parent(id2.clone());

        assert_eq!(commit1.parent_ids().next(), None);
        assert_eq!(commit2.parent_ids().next(), Some(&id1));
        assert_eq!(commit3.parent_ids().next(), Some(&id2));
    }

    // =========================================================================
    // CommitEnvelope tests
    // =========================================================================

    #[test]
    fn test_commit_envelope_fields() {
        let prev_id = make_test_content_id(ContentKind::Commit, "commit-0");
        let envelope = CommitEnvelope {
            t: 5,
            parents: vec![prev_id.clone()],
            txn: None,
            namespace_delta: HashMap::from([(100, "ex:".to_string())]),
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            graph_drops: Vec::new(),
            ns_split_mode: None,
            num_big_typing: crate::NumBigTyping::Declared,
        };

        assert_eq!(envelope.t, 5);
        assert_eq!(envelope.parent_ids().next(), Some(&prev_id));
        assert_eq!(envelope.namespace_delta.get(&100), Some(&"ex:".to_string()));
    }

    // =========================================================================
    // TxnMetaEntry / TxnMetaValue tests
    // =========================================================================

    #[test]
    fn test_txn_meta_entry_creation() {
        let entry = TxnMetaEntry::new(100, "machine", TxnMetaValue::string("10.2.3.4"));
        assert_eq!(entry.predicate_ns, 100);
        assert_eq!(entry.predicate_name, "machine");
        assert_eq!(entry.value, TxnMetaValue::String("10.2.3.4".to_string()));
    }

    #[test]
    fn test_txn_meta_value_constructors() {
        assert_eq!(
            TxnMetaValue::string("hello"),
            TxnMetaValue::String("hello".to_string())
        );
        assert_eq!(TxnMetaValue::long(42), TxnMetaValue::Long(42));
        assert_eq!(TxnMetaValue::boolean(true), TxnMetaValue::Boolean(true));
        assert_eq!(
            TxnMetaValue::reference(50, "Alice"),
            TxnMetaValue::Ref {
                ns: 50,
                name: "Alice".to_string()
            }
        );
        assert_eq!(
            TxnMetaValue::lang_string("hello", "en"),
            TxnMetaValue::LangString {
                value: "hello".to_string(),
                lang: "en".to_string()
            }
        );
        assert_eq!(
            TxnMetaValue::typed_literal("2025-01-01", 2, "date"),
            TxnMetaValue::TypedLiteral {
                value: "2025-01-01".to_string(),
                dt_ns: 2,
                dt_name: "date".to_string()
            }
        );
    }

    #[test]
    fn test_txn_meta_value_double_finite() {
        assert_eq!(TxnMetaValue::double(2.72), Some(TxnMetaValue::Double(2.72)));
        assert_eq!(TxnMetaValue::double(-0.5), Some(TxnMetaValue::Double(-0.5)));
    }

    #[test]
    fn test_txn_meta_value_double_non_finite() {
        assert_eq!(TxnMetaValue::double(f64::NAN), None);
        assert_eq!(TxnMetaValue::double(f64::INFINITY), None);
        assert_eq!(TxnMetaValue::double(f64::NEG_INFINITY), None);
    }

    // =========================================================================
    // trace_commits_by_id tests
    // =========================================================================

    /// Helper: serialize a commit to binary, store in a MemoryContentStore,
    /// and return the CID.
    #[cfg(feature = "credential")]
    async fn store_commit(store: &MemoryContentStore, commit: &Commit) -> ContentId {
        let result = codec::write_commit(commit, false, None).unwrap();
        store.put(ContentKind::Commit, &result.bytes).await.unwrap()
    }

    /// A commit that is not stored reads as not found, so a caller can tell
    /// it from a failed read.
    #[tokio::test]
    async fn a_missing_commits_envelope_is_not_found() {
        let store = MemoryContentStore::new();
        let missing = ContentId::new(ContentKind::Commit, b"never stored");
        let read = load_commit_envelope_by_id(&store, &missing).await;
        assert!(matches!(read, Err(Error::NotFound(_))), "{read:?}");
    }

    /// A commit deleted between the header read and the full fetch of its
    /// oversized envelope is not found either.
    #[tokio::test]
    async fn a_commit_gone_before_its_oversized_envelope_is_read_is_not_found() {
        #[derive(Debug)]
        struct Deleted;
        #[async_trait::async_trait]
        impl ContentStore for Deleted {
            async fn has(&self, _id: &ContentId) -> Result<bool> {
                Ok(false)
            }
            async fn get(&self, id: &ContentId) -> Result<crate::ContentBytes> {
                Err(Error::not_found(id.to_string()))
            }
            async fn get_range(
                &self,
                _id: &ContentId,
                _range: std::ops::Range<u64>,
            ) -> Result<Vec<u8>> {
                let mut header = vec![0; codec::format::HEADER_LEN];
                codec::format::CommitHeader {
                    version: codec::format::VERSION,
                    flags: 0,
                    t: 1,
                    op_count: 0,
                    envelope_len: ENVELOPE_PROBE_LEN as u32,
                    sig_block_len: 0,
                }
                .write_to(&mut header);
                Ok(header)
            }
            async fn put(&self, _kind: ContentKind, _bytes: &[u8]) -> Result<ContentId> {
                unimplemented!()
            }
            async fn put_with_id(&self, _id: &ContentId, _bytes: &[u8]) -> Result<()> {
                unimplemented!()
            }
            async fn release(&self, _id: &ContentId) -> Result<()> {
                unimplemented!()
            }
        }
        let id = ContentId::new(ContentKind::Commit, b"deleted");
        let read = load_commit_envelope_by_id(&Deleted, &id).await;
        assert!(matches!(read, Err(Error::NotFound(_))), "{read:?}");
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_trace_commits_by_id_single_commit() {
        use futures::StreamExt;

        let store = MemoryContentStore::new();
        let commit = Commit::new(1, vec![make_test_flake(1, 2, 42, 1)]);
        let cid = store_commit(&store, &commit).await;

        let commits: Vec<_> = trace_commits_by_id(store, cid, 0)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].t, 1);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_trace_commits_by_id_chain() {
        use futures::StreamExt;

        let store = MemoryContentStore::new();

        // Build a 3-commit chain: c1 <- c2 <- c3
        let c1 = Commit::new(1, vec![make_test_flake(1, 2, 10, 1)]);
        let c1_id = store_commit(&store, &c1).await;

        let c2 = Commit::new(2, vec![make_test_flake(2, 3, 20, 2)]).with_parent(c1_id.clone());
        let c2_id = store_commit(&store, &c2).await;

        let c3 = Commit::new(3, vec![make_test_flake(3, 4, 30, 3)]).with_parent(c2_id.clone());
        let c3_id = store_commit(&store, &c3).await;

        // Trace from head (c3), stop_at_t=0 → all 3 commits
        let commits: Vec<_> = trace_commits_by_id(store.clone(), c3_id.clone(), 0)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(commits.len(), 3);
        assert_eq!(commits[0].t, 3);
        assert_eq!(commits[1].t, 2);
        assert_eq!(commits[2].t, 1);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_trace_commits_by_id_stop_at_t() {
        use futures::StreamExt;

        let store = MemoryContentStore::new();

        let c1 = Commit::new(1, vec![]);
        let c1_id = store_commit(&store, &c1).await;

        let c2 = Commit::new(2, vec![]).with_parent(c1_id.clone());
        let c2_id = store_commit(&store, &c2).await;

        let c3 = Commit::new(3, vec![]).with_parent(c2_id.clone());
        let c3_id = store_commit(&store, &c3).await;

        // stop_at_t=1 → only c3 and c2 (c1 has t=1, excluded by t <= stop_at_t)
        let commits: Vec<_> = trace_commits_by_id(store, c3_id, 1)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(commits.len(), 2);
        assert_eq!(commits[0].t, 3);
        assert_eq!(commits[1].t, 2);
    }

    // =========================================================================
    // find_common_ancestor tests
    // =========================================================================

    /// Helper: build a linear commit chain of length `n`.
    ///
    /// Each commit gets a unique flake derived from `branch_tag` so that
    /// independent chains produce distinct CIDs even at the same `t`.
    /// Returns the CIDs in order [t=start_t, t=start_t+1, ...].
    #[cfg(feature = "credential")]
    async fn store_chain(
        store: &MemoryContentStore,
        start_t: i64,
        count: usize,
        parent: Option<ContentId>,
        branch_tag: i64,
    ) -> Vec<ContentId> {
        let mut ids = Vec::with_capacity(count);
        let mut prev = parent;
        for i in 0..count {
            let t = start_t + i as i64;
            let flake = make_test_flake(branch_tag, 1, t, t);
            let mut commit = Commit::new(t, vec![flake]);
            if let Some(ref p) = prev {
                commit = commit.with_parent(p.clone());
            }
            let cid = store_commit(store, &commit).await;
            prev = Some(cid.clone());
            ids.push(cid);
        }
        ids
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_identical_heads() {
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 3, None, 1).await;
        let head = chain.last().unwrap();

        let ancestor = find_common_ancestor(&store, head, head).await.unwrap();

        assert_eq!(ancestor.commit_id, *head);
        assert_eq!(ancestor.t, 3);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_one_ahead() {
        // chain: c1 <- c2 <- c3
        // head_a = c3, head_b = c2 → ancestor = c2
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 3, None, 1).await;

        let ancestor = find_common_ancestor(&store, &chain[2], &chain[1])
            .await
            .unwrap();

        assert_eq!(ancestor.commit_id, chain[1]);
        assert_eq!(ancestor.t, 2);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_symmetric() {
        // Result should be the same regardless of argument order.
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 3, None, 1).await;

        let ab = find_common_ancestor(&store, &chain[2], &chain[0])
            .await
            .unwrap();
        let ba = find_common_ancestor(&store, &chain[0], &chain[2])
            .await
            .unwrap();

        assert_eq!(ab.commit_id, ba.commit_id);
        assert_eq!(ab.t, ba.t);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_diverged_branches() {
        // shared: c1 <- c2 <- c3
        // branch_a:            c3 <- a4 <- a5
        // branch_b:            c3 <- b4
        let store = MemoryContentStore::new();
        let shared = store_chain(&store, 1, 3, None, 1).await;
        let branch_a = store_chain(&store, 4, 2, Some(shared[2].clone()), 100).await;
        let branch_b = store_chain(&store, 4, 1, Some(shared[2].clone()), 200).await;

        let ancestor =
            find_common_ancestor(&store, branch_a.last().unwrap(), branch_b.last().unwrap())
                .await
                .unwrap();

        assert_eq!(ancestor.commit_id, shared[2]);
        assert_eq!(ancestor.t, 3);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_deep_divergence() {
        // shared: c1
        // branch_a: c1 <- a2 <- a3 <- a4 <- a5
        // branch_b: c1 <- b2 <- b3
        let store = MemoryContentStore::new();
        let shared = store_chain(&store, 1, 1, None, 1).await;
        let branch_a = store_chain(&store, 2, 4, Some(shared[0].clone()), 100).await;
        let branch_b = store_chain(&store, 2, 2, Some(shared[0].clone()), 200).await;

        let ancestor =
            find_common_ancestor(&store, branch_a.last().unwrap(), branch_b.last().unwrap())
                .await
                .unwrap();

        assert_eq!(ancestor.commit_id, shared[0]);
        assert_eq!(ancestor.t, 1);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_same_t_different_cids() {
        // Both branches diverge at c1 and advance to the same t.
        // shared: c1
        // branch_a: c1 <- a2
        // branch_b: c1 <- b2
        // Both heads are at t=2 but different CIDs.
        let store = MemoryContentStore::new();
        let shared = store_chain(&store, 1, 1, None, 1).await;
        let branch_a = store_chain(&store, 2, 1, Some(shared[0].clone()), 100).await;
        let branch_b = store_chain(&store, 2, 1, Some(shared[0].clone()), 200).await;

        assert_ne!(branch_a[0], branch_b[0], "CIDs should differ");

        let ancestor = find_common_ancestor(&store, &branch_a[0], &branch_b[0])
            .await
            .unwrap();

        assert_eq!(ancestor.commit_id, shared[0]);
        assert_eq!(ancestor.t, 1);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_genesis_is_ancestor() {
        // shared: c1 (genesis)
        // branch_a: c1 <- a2 <- a3
        // branch_b: c1 <- b2 <- b3 <- b4
        let store = MemoryContentStore::new();
        let genesis = store_chain(&store, 1, 1, None, 1).await;
        let branch_a = store_chain(&store, 2, 2, Some(genesis[0].clone()), 100).await;
        let branch_b = store_chain(&store, 2, 3, Some(genesis[0].clone()), 200).await;

        let ancestor =
            find_common_ancestor(&store, branch_a.last().unwrap(), branch_b.last().unwrap())
                .await
                .unwrap();

        assert_eq!(ancestor.commit_id, genesis[0]);
        assert_eq!(ancestor.t, 1);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_no_common_ancestor_errors() {
        // Two independent chains with no shared genesis.
        let store = MemoryContentStore::new();
        let chain_a = store_chain(&store, 1, 2, None, 100).await;
        let chain_b = store_chain(&store, 1, 2, None, 200).await;

        let result =
            find_common_ancestor(&store, chain_a.last().unwrap(), chain_b.last().unwrap()).await;

        assert!(result.is_err());
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_common_ancestor_one_is_ancestor_of_other() {
        // chain: c1 <- c2 <- c3 <- c4
        // head_a = c4, head_b = c1 → ancestor = c1
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 4, None, 1).await;

        let ancestor = find_common_ancestor(&store, &chain[3], &chain[0])
            .await
            .unwrap();

        assert_eq!(ancestor.commit_id, chain[0]);
        assert_eq!(ancestor.t, 1);
    }

    // =========================================================================
    // diff_branches tests
    // =========================================================================

    /// main: m1 <- m2 <- m3
    /// dev:   \- d2 <- d3 <- d4
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_separates_both_sides() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 3, None, 1).await;
        let dev = store_chain(&store, 2, 3, Some(main[0].clone()), 2).await;

        let diff = diff_branches(&store, dev.last().unwrap(), main.last().unwrap())
            .await
            .unwrap();
        assert_eq!(diff.base, main[0]);
        assert_eq!(diff.source.commits, dev);
        assert_eq!(diff.target.commits, main[1..]);
        assert!(!diff.fast_forward);
    }

    /// The target's head is on the source's line, so the target can adopt it.
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_reports_a_fast_forward() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 2, None, 1).await;
        let dev = store_chain(&store, 3, 2, Some(main[1].clone()), 2).await;

        let diff = diff_branches(&store, dev.last().unwrap(), main.last().unwrap())
            .await
            .unwrap();
        assert!(diff.fast_forward);
        assert_eq!(diff.base, main[1]);
        assert_eq!(diff.source.commits, dev);
        assert!(diff.target.commits.is_empty());
    }

    /// The commits the target must copy: the source's own, plus what its
    /// merges brought in, and nothing the target already holds.
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_lists_the_commits_the_target_lacks() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 2, None, 1).await;
        let dev = store_chain(&store, 2, 1, Some(main[0].clone()), 2).await;
        let x = store_chain(&store, 2, 2, Some(main[0].clone()), 3).await;
        let merge = store_merge(&store, 3, vec![dev[0].clone(), x[1].clone()], 2).await;

        let diff = diff_branches(&store, &merge, main.last().unwrap())
            .await
            .unwrap();
        let missing: std::collections::HashSet<&ContentId> = diff.source_only.iter().collect();
        assert_eq!(
            missing,
            [&dev[0], &x[0], &x[1], &merge].into_iter().collect(),
            "dev's commit, x's commits, and the merge"
        );
        let position = |cid: &ContentId| diff.source_only.iter().position(|c| c == cid).unwrap();
        assert!(position(&x[0]) < position(&x[1]));
        assert!(position(&x[1]) < position(&merge));
        assert!(position(&dev[0]) < position(&merge));
    }

    /// x is merged into dev, then both branches commit again. The base is the
    /// x commit that was merged, and dev's own commits are its side of the
    /// diff. x's `t` values run above dev's, which is what the old `t` cutoff
    /// got wrong.
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_after_an_earlier_merge() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 1, None, 1).await;
        let x = store_chain(&store, 2, 5, Some(main[0].clone()), 2).await;
        let dev = store_chain(&store, 2, 1, Some(main[0].clone()), 3).await;
        let merge = store_merge(&store, 3, vec![dev[0].clone(), x[4].clone()], 3).await;
        let dev_after = store_chain(&store, 4, 1, Some(merge.clone()), 3).await[0].clone();
        let x_after = store_chain(&store, 7, 1, Some(x[4].clone()), 2).await[0].clone();

        let diff = diff_branches(&store, &x_after, &dev_after).await.unwrap();
        assert_eq!(diff.base, x[4], "the x commit dev already merged");
        assert_eq!(diff.source.commits, [x_after]);
        assert_eq!(
            diff.target.commits,
            [dev[0].clone(), merge.clone(), dev_after.clone()],
            "dev's line, the merge of x included"
        );
        assert_eq!(
            diff.target.own,
            [dev[0].clone(), dev_after],
            "dev's own changes, without the merge of x"
        );
        assert!(!diff.fast_forward);
    }

    /// The round trip: dev merges main in, commits, and is merged back. The
    /// merge of main is left out of dev's side, and main's head is not on
    /// dev's line, so this is not a fast-forward.
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_after_a_sync_from_the_target() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 5, None, 1).await;
        let dev = store_chain(&store, 2, 1, Some(main[0].clone()), 2).await;
        let sync = store_merge(&store, 3, vec![dev[0].clone(), main[4].clone()], 2).await;
        let dev_after = store_chain(&store, 4, 1, Some(sync.clone()), 2).await[0].clone();

        let diff = diff_branches(&store, &dev_after, main.last().unwrap())
            .await
            .unwrap();
        assert_eq!(diff.base, main[4], "main's head, which dev merged");
        assert_eq!(
            diff.source.commits,
            [dev[0].clone(), sync.clone(), dev_after.clone()],
            "dev's line, the sync merge included: it carries the resolution"
        );
        assert_eq!(
            diff.source.own,
            [dev[0].clone(), dev_after],
            "dev's own changes, without the sync of main"
        );
        assert!(diff.target.commits.is_empty());
        assert!(!diff.fast_forward, "main's head is behind a merge edge");
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn diff_branches_rejects_unrelated_histories() {
        let store = MemoryContentStore::new();
        let a = store_chain(&store, 1, 2, None, 100).await;
        let b = store_chain(&store, 1, 2, None, 200).await;

        let error = diff_branches(&store, a.last().unwrap(), b.last().unwrap())
            .await
            .expect_err("no shared commit");
        assert!(error.to_string().contains("share no history"), "{error}");
    }

    // =========================================================================
    // plan_commit_transfer tests
    // =========================================================================

    /// Helper: store a merge commit at `t`. The first of `parents` is the
    /// first parent.
    #[cfg(feature = "credential")]
    async fn store_merge(
        store: &MemoryContentStore,
        t: i64,
        parents: Vec<ContentId>,
        branch_tag: i64,
    ) -> ContentId {
        let commit =
            Commit::new(t, vec![make_test_flake(branch_tag, 1, t, t)]).with_merge_parents(parents);
        store_commit(store, &commit).await
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_linear() {
        let store = MemoryContentStore::new();
        let c = store_chain(&store, 1, 4, None, 1).await;

        let plan = plan_commit_transfer(&store, &c[3], Some(&c[1]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, vec![c[2].clone(), c[3].clone()]);
        assert!(plan.merged.is_empty());

        let plan = plan_commit_transfer(&store, &c[3], None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, c);

        let plan = plan_commit_transfer(&store, &c[3], Some(&c[3]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan, CommitTransferPlan::default());
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_splits_a_merge() {
        // main:    m1 <- m2 <- m3 <- m4
        // feature:  \- f2 <- f3 ----/
        // The receiver has m2. The feature commits reuse main's `t` values.
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 3, None, 1).await;
        let feature = store_chain(&store, 2, 2, Some(main[0].clone()), 2).await;
        let m4 = store_merge(&store, 4, vec![main[2].clone(), feature[1].clone()], 1).await;

        let plan = plan_commit_transfer(&store, &m4, Some(&main[1]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, vec![main[2].clone(), m4]);
        assert_eq!(plan.merged, feature);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_orders_nested_merges_parents_first() {
        // main:  m1 <- m2 <------------ m3
        // f:      \- f2 <- f3 ---------/
        // g:      \- g2 --/
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 2, None, 1).await;
        let f2 = store_chain(&store, 2, 1, Some(main[0].clone()), 2).await[0].clone();
        let g2 = store_chain(&store, 2, 1, Some(main[0].clone()), 3).await[0].clone();
        let f3 = store_merge(&store, 3, vec![f2.clone(), g2.clone()], 2).await;
        let m3 = store_merge(&store, 3, vec![main[1].clone(), f3.clone()], 1).await;

        let plan = plan_commit_transfer(&store, &m3, Some(&main[1]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, vec![m3]);
        assert_eq!(plan.merged.len(), 3);
        let position = |cid: &ContentId| plan.merged.iter().position(|c| c == cid).unwrap();
        assert!(position(&f2) < position(&f3));
        assert!(position(&g2) < position(&f3));
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_pages_cover_the_whole_plan() {
        // main:    m1 <- m2 <- m3 <- m4 <- m5
        // feature:  \- f2 <- f3 ----/
        // The receiver has m2. Pages hold one line commit each.
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 3, None, 1).await;
        let feature = store_chain(&store, 2, 2, Some(main[0].clone()), 2).await;
        let m4 = store_merge(&store, 4, vec![main[2].clone(), feature[1].clone()], 1).await;
        let m5 = store_chain(&store, 5, 1, Some(m4.clone()), 1).await[0].clone();

        let mut pages = Vec::new();
        let mut from = Some(m5.clone());
        while let Some(cid) = from {
            let page = plan_commit_transfer_page(&store, &cid, Some(&main[1]), 1)
                .await
                .unwrap()
                .unwrap();
            from = page.next.clone();
            pages.push(page.plan);
        }

        let lineage: Vec<ContentId> = pages.iter().rev().flat_map(|p| p.lineage.clone()).collect();
        assert_eq!(lineage, vec![main[2].clone(), m4, m5.clone()]);
        // Only the merge's page carries the feature commits.
        let merged: Vec<&Vec<ContentId>> = pages.iter().map(|p| &p.merged).collect();
        assert_eq!(merged, [&Vec::new(), &feature, &Vec::new()]);

        // A base off the line is reported by the page that reaches it.
        let page = plan_commit_transfer_page(&store, &m5, Some(&feature[0]), 1)
            .await
            .unwrap()
            .expect("the first page ends above the base's t");
        assert!(page.next.is_some());
        let mut from = page.next;
        let mut outcome = Some(page.plan);
        while let (Some(cid), Some(_)) = (from.clone(), outcome.as_ref()) {
            let page = plan_commit_transfer_page(&store, &cid, Some(&feature[0]), 1)
                .await
                .unwrap();
            from = page.as_ref().and_then(|p| p.next.clone());
            outcome = page.map(|p| p.plan);
        }
        assert_eq!(outcome, None);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_page_counts_merged_commits() {
        // main:    m1 <- m2 <- m3 <- m4 <- m5
        // feature:  \- f2 <- f3 <- f4 <- f5 <- f6 -/
        // The receiver has m2. The merge brings in five commits.
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 3, None, 1).await;
        let feature = store_chain(&store, 2, 5, Some(main[0].clone()), 2).await;
        let m4 = store_merge(&store, 4, vec![main[2].clone(), feature[4].clone()], 1).await;
        let m5 = store_chain(&store, 5, 1, Some(m4.clone()), 1).await[0].clone();

        // The page stops at the merge, which alone is over the limit.
        let page = plan_commit_transfer_page(&store, &m5, Some(&main[1]), 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.plan.lineage, vec![m4.clone(), m5.clone()]);
        assert_eq!(page.plan.merged, feature);
        assert_eq!(page.next, Some(main[2].clone()));

        // Paging advances from there.
        let page = plan_commit_transfer_page(&store, &main[2], Some(&main[1]), 3)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.plan.lineage, vec![main[2].clone()]);
        assert!(page.plan.merged.is_empty());
        assert_eq!(page.next, None);

        // A page holds its line commit whatever the merge brings in.
        let page = plan_commit_transfer_page(&store, &m4, Some(&main[2]), 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.plan.lineage, vec![m4]);
        assert_eq!(page.plan.merged, feature);
        assert_eq!(page.next, None);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_skips_what_an_earlier_merge_sent() {
        // main: m1 <- m2 <- m3 <- m4
        // x:     \- x2 <- x3 -/     \- x4 <- x5 -/
        // m2 merges x at x3, m4 merges it again at x5.
        let store = MemoryContentStore::new();
        let m1 = store_chain(&store, 1, 1, None, 1).await[0].clone();
        let x = store_chain(&store, 2, 2, Some(m1.clone()), 2).await;
        let m2 = store_merge(&store, 2, vec![m1, x[1].clone()], 1).await;
        let m3 = store_chain(&store, 3, 1, Some(m2.clone()), 1).await[0].clone();
        let x_later = store_chain(&store, 4, 2, Some(x[1].clone()), 2).await;
        let m4 = store_merge(&store, 4, vec![m3.clone(), x_later[1].clone()], 1).await;

        // The receiver has the first merge, so it has x up to x3.
        let plan = plan_commit_transfer(&store, &m4, Some(&m2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, vec![m3.clone(), m4.clone()]);
        assert_eq!(plan.merged, x_later);

        // Same from a base above the first merge.
        let plan = plan_commit_transfer(&store, &m4, Some(&m3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.lineage, vec![m4.clone()]);
        assert_eq!(plan.merged, x_later);

        // A receiver with nothing gets both merges' commits.
        let plan = plan_commit_transfer(&store, &m4, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.merged, [x, x_later].concat());
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn plan_commit_transfer_rejects_a_base_off_the_line() {
        let store = MemoryContentStore::new();
        let main = store_chain(&store, 1, 3, None, 1).await;
        let feature = store_chain(&store, 2, 2, Some(main[0].clone()), 2).await;
        let m4 = store_merge(&store, 4, vec![main[2].clone(), feature[1].clone()], 1).await;
        let absent = make_test_content_id(ContentKind::Commit, "absent");

        // A merge parent, a commit below it, and a commit the store lacks.
        for base in [&feature[1], &feature[0], &absent] {
            let plan = plan_commit_transfer(&store, &m4, Some(base)).await.unwrap();
            assert_eq!(plan, None);
        }
    }

    // =========================================================================
    // CommitSummary / commit_to_summary / walk_commit_summaries tests
    // =========================================================================

    fn make_retract_flake(s: i64, p: i64, o: i64, t: i64) -> Flake {
        Flake::new(
            Sid::new(s as u16, format!("s{s}")),
            Sid::new(p as u16, format!("p{p}")),
            FlakeValue::Long(o),
            Sid::new(2, "long"),
            t,
            false,
            None,
        )
    }

    #[test]
    fn test_commit_to_summary_counts_asserts_and_retracts() {
        let cid = make_test_content_id(ContentKind::Commit, "summary-1");
        let mut commit = Commit::new(
            7,
            vec![
                make_test_flake(1, 2, 10, 7),
                make_test_flake(1, 3, 11, 7),
                make_retract_flake(2, 2, 20, 7),
            ],
        );
        commit.id = Some(cid.clone());
        commit.time = Some("2026-01-01T00:00:00Z".to_string());

        let summary = commit_to_summary(&commit);
        assert_eq!(summary.t, 7);
        assert_eq!(summary.commit_id, cid);
        assert_eq!(summary.asserts, 2);
        assert_eq!(summary.retracts, 1);
        assert_eq!(summary.flake_count, 3);
        assert_eq!(summary.time.as_deref(), Some("2026-01-01T00:00:00Z"));
        assert!(summary.message.is_none());
    }

    #[test]
    fn test_commit_to_summary_extracts_f_message() {
        let cid = make_test_content_id(ContentKind::Commit, "summary-msg");
        let mut commit = Commit::new(3, vec![]);
        commit.id = Some(cid);
        commit.txn_meta = vec![TxnMetaEntry::new(
            fluree_vocab::namespaces::FLUREE_DB,
            "message",
            TxnMetaValue::string("initial commit"),
        )];

        let summary = commit_to_summary(&commit);
        assert_eq!(summary.message.as_deref(), Some("initial commit"));
    }

    #[test]
    fn test_commit_to_summary_ignores_non_string_message() {
        let cid = make_test_content_id(ContentKind::Commit, "summary-msg-int");
        let mut commit = Commit::new(3, vec![]);
        commit.id = Some(cid);
        commit.txn_meta = vec![TxnMetaEntry::new(
            fluree_vocab::namespaces::FLUREE_DB,
            "message",
            TxnMetaValue::long(42),
        )];

        let summary = commit_to_summary(&commit);
        assert!(summary.message.is_none());
    }

    #[test]
    fn test_commit_to_summary_ignores_other_namespace_message() {
        let cid = make_test_content_id(ContentKind::Commit, "summary-msg-otherns");
        let mut commit = Commit::new(3, vec![]);
        commit.id = Some(cid);
        // Same local name "message" but different namespace — should be ignored.
        commit.txn_meta = vec![TxnMetaEntry::new(
            999,
            "message",
            TxnMetaValue::string("not-a-commit-message"),
        )];

        let summary = commit_to_summary(&commit);
        assert!(summary.message.is_none());
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_walk_commit_summaries_orders_newest_first() {
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 4, None, 1).await;

        let (summaries, total) = walk_commit_summaries(&store, chain.last().unwrap(), 0, None)
            .await
            .unwrap();

        assert_eq!(total, 4);
        assert_eq!(summaries.len(), 4);
        // Newest-first (descending t).
        assert_eq!(summaries[0].t, 4);
        assert_eq!(summaries[1].t, 3);
        assert_eq!(summaries[2].t, 2);
        assert_eq!(summaries[3].t, 1);
        // Each chain commit has one assert flake.
        assert!(summaries.iter().all(|s| s.asserts == 1 && s.retracts == 0));
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_walk_commit_summaries_respects_stop_at_t() {
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 4, None, 1).await;

        // stop_at_t = 2 → only commits with t > 2 (t=3 and t=4).
        let (summaries, total) = walk_commit_summaries(&store, chain.last().unwrap(), 2, None)
            .await
            .unwrap();

        assert_eq!(total, 2);
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].t, 4);
        assert_eq!(summaries[1].t, 3);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_walk_commit_summaries_caps_with_max() {
        let store = MemoryContentStore::new();
        let chain = store_chain(&store, 1, 5, None, 1).await;

        // 5 commits in the divergence; cap to 2.
        let (summaries, total) = walk_commit_summaries(&store, chain.last().unwrap(), 0, Some(2))
            .await
            .unwrap();

        assert_eq!(total, 5, "total should reflect the full divergence");
        assert_eq!(summaries.len(), 2, "summaries should be capped");
        // Newest first.
        assert_eq!(summaries[0].t, 5);
        assert_eq!(summaries[1].t, 4);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_walk_commit_summaries_handles_merge_commit() {
        // walk_commit_summaries from m4 with stop_at_t = 0 should visit each of
        // {m4, a3, a2, b2, c1} exactly once → total = 5.
        let store = MemoryContentStore::new();
        let (merge_id, _, _) = merge_fixture(&store).await;

        let (summaries, total) = walk_commit_summaries(&store, &merge_id, 0, None)
            .await
            .unwrap();

        assert_eq!(total, 5);
        assert_eq!(summaries.len(), 5);
        // Strictly t-descending.
        for pair in summaries.windows(2) {
            assert!(
                pair[0].t >= pair[1].t,
                "expected newest-first ordering: {} >= {}",
                pair[0].t,
                pair[1].t
            );
        }
    }

    // -------------------------------------------------------------------------
    // First-parent walk tests
    // -------------------------------------------------------------------------

    /// Fixture shared by the first-parent tests:
    ///   shared:   c1
    ///   branch_a: c1 <- a2 <- a3
    ///   branch_b: c1 <- b2
    ///   merge:    m4 with parents [a3, b2]
    /// Returns (m4, [c1, a2, a3], [b2]).
    #[cfg(feature = "credential")]
    async fn merge_fixture(
        store: &MemoryContentStore,
    ) -> (ContentId, Vec<ContentId>, Vec<ContentId>) {
        let shared = store_chain(store, 1, 1, None, 1).await;
        let branch_a = store_chain(store, 2, 2, Some(shared[0].clone()), 100).await;
        let branch_b = store_chain(store, 2, 1, Some(shared[0].clone()), 200).await;
        let merge_commit = Commit::new(4, vec![])
            .with_merge_parents(vec![branch_a.last().unwrap().clone(), branch_b[0].clone()]);
        let merge_id = store_commit(store, &merge_commit).await;
        let mut lineage_a = shared;
        lineage_a.extend(branch_a);
        (merge_id, lineage_a, branch_b)
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_collect_first_parent_cids_skips_merge_parent() {
        let store = MemoryContentStore::new();
        let (merge_id, lineage_a, branch_b) = merge_fixture(&store).await;

        let walked = collect_first_parent_cids(&store, &merge_id, 0)
            .await
            .unwrap();
        let ts: Vec<i64> = walked.iter().map(|(t, _)| *t).collect();
        assert_eq!(ts, vec![4, 3, 2, 1], "newest first, contiguous t");
        let cids: Vec<&ContentId> = walked.iter().map(|(_, c)| c).collect();
        assert_eq!(cids[0], &merge_id);
        assert_eq!(cids[1], &lineage_a[2]);
        assert_eq!(cids[2], &lineage_a[1]);
        assert_eq!(cids[3], &lineage_a[0]);
        assert!(
            !cids.contains(&&branch_b[0]),
            "the merged branch's own commit must not be visited"
        );

        // The DAG walk sees the same head and one more commit.
        let dag = collect_dag_cids(&store, &merge_id, 0).await.unwrap();
        assert_eq!(dag.len(), 5);
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_collect_first_parent_cids_stop_at_t() {
        let store = MemoryContentStore::new();
        let (merge_id, _, _) = merge_fixture(&store).await;

        let walked = collect_first_parent_cids(&store, &merge_id, 2)
            .await
            .unwrap();
        let ts: Vec<i64> = walked.iter().map(|(t, _)| *t).collect();
        assert_eq!(ts, vec![4, 3]);

        let none = collect_first_parent_cids(&store, &merge_id, 4)
            .await
            .unwrap();
        assert!(none.is_empty());
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_trace_first_parent_commits_by_id_streams_lineage() {
        use futures::StreamExt;

        let store = MemoryContentStore::new();
        let (merge_id, _, _) = merge_fixture(&store).await;

        let commits: Vec<Commit> = trace_first_parent_commits_by_id(store.clone(), merge_id, 0)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let ts: Vec<i64> = commits.iter().map(|c| c.t).collect();
        assert_eq!(ts, vec![4, 3, 2, 1]);
        // Only the merge commit has two parents; nothing from branch_b streamed.
        assert_eq!(commits[0].parents.len(), 2);
        assert!(commits[1..].iter().all(|c| c.parents.len() <= 1));
    }

    /// The walk reports the newest commit staged by value, read from each
    /// envelope's header: the commit a rebuild keeps its big-integer table
    /// through.
    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_first_parent_walk_reports_the_last_commit_staged_by_value() {
        use crate::NumBigTyping::{ByValue, Declared};

        async fn head_of(store: &MemoryContentStore, typings: &[crate::NumBigTyping]) -> ContentId {
            let mut parent: Option<ContentId> = None;
            for (t, typing) in (1..).zip(typings) {
                let mut commit = Commit::new(t, vec![make_test_flake(1, 1, t, t)]);
                commit.num_big_typing = *typing;
                if let Some(p) = parent.take() {
                    commit = commit.with_parent(p);
                }
                parent = Some(store_commit(store, &commit).await);
            }
            parent.expect("a commit")
        }

        let store = MemoryContentStore::new();
        for (typings, last) in [
            (vec![ByValue, ByValue, Declared], Some(2)),
            (vec![Declared, ByValue, Declared], Some(2)),
            (vec![ByValue, Declared, ByValue], Some(3)),
            (vec![Declared, Declared], None),
        ] {
            let head = head_of(&store, &typings).await;
            let walk = collect_first_parent_cids_with_split_mode(&store, &head, 0)
                .await
                .unwrap();
            assert_eq!(walk.last_by_value_t, last, "{typings:?}");
        }
    }

    #[cfg(feature = "credential")]
    #[tokio::test]
    async fn test_first_parent_walk_rejects_non_decreasing_t() {
        use futures::StreamExt;

        // `t` must strictly decrease toward genesis along a first-parent
        // lineage. A parent claiming its child's `t` is a corrupted chain,
        // not history to replay.
        let store = MemoryContentStore::new();
        let parent = store_commit(&store, &Commit::new(2, vec![make_test_flake(1, 1, 1, 2)])).await;
        let child = Commit::new(2, vec![make_test_flake(1, 1, 2, 2)]).with_parent(parent);
        let child_id = store_commit(&store, &child).await;

        let err = collect_first_parent_cids(&store, &child_id, 0)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("not t-decreasing"),
            "unexpected error: {err}"
        );

        let items: Vec<Result<Commit>> = trace_first_parent_commits_by_id(store, child_id, 0)
            .collect()
            .await;
        assert_eq!(items.len(), 2, "the child streams, then the error");
        assert!(items[0].is_ok());
        assert!(items[1]
            .as_ref()
            .is_err_and(|e| e.to_string().contains("not t-decreasing")));
    }
}
