//! Nameservice traits and implementations for Fluree DB
//!
//! This crate provides the core abstractions for ledger discovery and publishing.
//! Main traits:
//!
//! - [`NameService`]: Read-only lookup of ledger metadata
//! - [`Publisher`]: Publishing commit and index updates
//! - [`RefPublisher`]: Explicit compare-and-set ref operations for sync
//!
//! Event notification is provided by [`LedgerEventBus`], a standalone
//! broadcast channel. Wrap any nameservice in [`NotifyingNameService`] to
//! get automatic event emission after successful writes.
//!
//! # Implementations
//!
//! - [`MemoryNameService`]: In-memory implementation for testing
//! - [`FileNameService`]: File-based implementation using ns@v3 format
//! - [`StorageNameService`]: Storage-backed implementation using CAS operations

pub mod binding;
pub mod branched_store;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod error;
mod event_bus;
#[cfg(feature = "native")]
pub mod file;
pub mod ledger_config;
pub mod lifecycle;
pub mod memory;
pub mod migration;
pub mod mount;
mod notifying;
mod ns_cas;
pub(crate) mod ns_format;
pub mod source_instance;
pub mod storage_ns;
#[cfg(any(test, feature = "conformance"))]
pub mod testing;
pub mod tracking;
#[cfg(feature = "native")]
pub mod tracking_file;

pub use binding::{
    check_write_fence, fence_admits, lookup_resolved, new_instance_id, read_all_resolved,
    read_resolved, resolve_record, BindingState, BranchFence, BranchRecordStore, DroppedLedger,
    DroppedState, ExtraFields, Fence, FenceOutcome, LedgerRegistry, NameBinding, RegistryCas,
    Versioned, WriteBasis,
};
pub use branched_store::{
    branched_content_store_for_id, branched_content_store_for_record,
    branched_content_store_for_record_or_id, build_branched_store, content_store_for_record_or_id,
    load_default_context_blob,
};
pub use error::{NameServiceError, Result};
pub use event_bus::LedgerEventBus;
pub use ledger_config::{AuthRequirement, LedgerConfig, Origin, ReplicationDefaults};
pub use notifying::NotifyingNameService;

use fluree_db_core::StorageExtError;

/// Convert a serde_json error to a StorageExtError for use inside CAS closures.
fn json_ext_err(e: serde_json::Error) -> StorageExtError {
    StorageExtError::other(e.to_string())
}

/// Deserialize JSON bytes inside a CAS closure.
pub(crate) fn deserialize_json<T: for<'de> Deserialize<'de>>(
    data: &[u8],
) -> std::result::Result<T, StorageExtError> {
    serde_json::from_slice(data).map_err(json_ext_err)
}

/// Serialize a value to pretty-printed JSON bytes inside a CAS closure.
pub(crate) fn serialize_json<T: Serialize>(
    value: &T,
) -> std::result::Result<Vec<u8>, StorageExtError> {
    serde_json::to_vec_pretty(value).map_err(json_ext_err)
}

/// Check CAS expectation against the current value.
///
/// Returns `Some(conflict_result)` if there is a mismatch, `None` if the
/// expectation is satisfied and the caller should proceed with the write.
///
/// `allow_create` controls the `(None, None)` case: if `true`, creating a
/// new record when none exists is allowed; if `false`, it's a conflict.
pub(crate) fn check_cas_expectation<T: Clone, R>(
    expected: &Option<T>,
    current: &Option<T>,
    allow_create: bool,
    eq: impl Fn(&T, &T) -> bool,
    conflict: impl Fn(Option<T>) -> R,
) -> Option<R> {
    match (expected, current) {
        (None, None) => {
            if allow_create {
                None
            } else {
                Some(conflict(None))
            }
        }
        (None, Some(actual)) => Some(conflict(Some(actual.clone()))),
        (Some(_), None) => Some(conflict(None)),
        (Some(exp), Some(actual)) => {
            if eq(exp, actual) {
                None
            } else {
                Some(conflict(Some(actual.clone())))
            }
        }
    }
}

/// Compare two `RefValue`s by ContentId identity (ignoring `t`).
pub(crate) fn ref_values_match(a: &RefValue, b: &RefValue) -> bool {
    match (&a.id, &b.id) {
        (Some(x), Some(y)) => x == y,
        (None, None) => true,
        _ => false,
    }
}

/// Storage path segment for graph source artifacts.
///
/// Used when constructing storage addresses for BM25, vector, and other graph
/// source index artifacts, e.g. `fluree:file://graph-sources/{name}/{branch}/bm25/...`.
///
/// Aliased to the canonical constant next to `content_path` in fluree-db-core
/// so the forward layout and every reverse parser share one definition.
pub const STORAGE_SEGMENT_GRAPH_SOURCES: &str = fluree_db_core::storage::GRAPH_SOURCES_PATH_SEGMENT;
pub use storage_ns::StorageNameService;
pub use tracking::{MemoryTrackingStore, RemoteName, RemoteTrackingStore, TrackingRecord};
#[cfg(feature = "native")]
pub use tracking_file::FileTrackingStore;

use async_trait::async_trait;
use fluree_db_core::{
    format_ledger_id, ContentId, InstanceId, IntoLedgerId, LedgerId, StorageNamespace, StorageRoot,
};
use fluree_vocab::ns_types;
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Parse a default_context value.
///
/// **CID-only**: default context identities are always CID multibase strings
/// (e.g., `"bafy..."`). Legacy storage address strings are not supported.
pub fn parse_default_context_value(s: &str) -> Option<ContentId> {
    s.parse::<ContentId>().ok()
}

/// Nameservice record containing ledger metadata
///
/// This struct preserves the distinction between the ledger_id (canonical ledger:branch)
/// and the ledger name (without branch suffix).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NsRecord {
    /// Canonical ledger ID with branch (e.g., "mydb:main")
    ///
    /// This is the primary cache key and the fully-qualified identifier.
    /// Always equal to `name:branch`.
    #[serde(deserialize_with = "LedgerId::deserialize_persisted")]
    pub ledger_id: LedgerId,

    /// Ledger name without branch suffix (e.g., "mydb")
    pub name: String,

    /// Branch name (e.g., "main")
    pub branch: String,

    /// Content identifier for the head commit.
    /// This is the authoritative identity for CAS comparisons
    /// and commit-chain integrity checks.
    #[serde(default)]
    pub commit_head_id: Option<ContentId>,

    /// Transaction time of latest commit
    pub commit_t: i64,

    /// Content identifier for the head index root.
    /// This is the authoritative identity for index lookups.
    #[serde(default)]
    pub index_head_id: Option<ContentId>,

    /// Transaction time of latest index
    pub index_t: i64,

    /// The revision of this branch's index head. It rises with every change
    /// of the head (a publish, a replacement at the same `t`, a
    /// compare-and-set, a reset, a cleared head) and may rise on a write that
    /// leaves the head as it was. Readers order two heads of a branch by it
    /// alone, since `index_t` can repeat (a replacement) or fall (a reset),
    /// and take a later revision naming the root they hold as that head.
    /// `0` when the head's revision is not known; such a head is ordered by
    /// `index_t`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub index_seq: u64,

    /// Content identifier for the default JSON-LD context blob.
    #[serde(default)]
    pub default_context: Option<ContentId>,

    /// Whether this ledger has been retracted
    pub retracted: bool,

    /// Content identifier for the ledger configuration object (origin discovery).
    /// Points to a content-addressed `LedgerConfig` blob that describes
    /// origins, auth requirements, and replication defaults.
    #[serde(default)]
    pub config_id: Option<ContentId>,

    /// The branch this was created from (e.g., "main"). `None` for the
    /// initial branch. The divergence point is computed on demand by walking
    /// the commit chains rather than being stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_branch: Option<String>,

    /// Number of child branches that were created from this branch.
    /// Used for safe deletion: a branch with children cannot be fully purged
    /// until all children are dropped.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub branches: u32,

    /// The folder holding the ledger's artifacts, when it is not the ledger's
    /// name. `None` means the root is the name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_root: Option<StorageRoot>,

    /// The fence a writer must present to publish to this branch. The record
    /// is live only while its ledger's name binding lists this fence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<Fence>,

    /// Set by a drop: the branch accepts no more writes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub frozen: bool,

    /// The branch's erasure generation, as this node has installed it; see
    /// [`WriteBasis`]. Always 0 outside a cluster.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub erasure_generation: u64,

    /// Version of the runtime configuration, including the removal journal.
    /// `Some(0)` is an unborn config; `None` is an older or unknown projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_version: Option<i64>,
}

pub(crate) fn is_zero(v: &u32) -> bool {
    *v == 0
}

pub(crate) fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

impl NsRecord {
    /// Create a new NsRecord with minimal required fields
    pub fn new(ledger_id: impl IntoLedgerId) -> Self {
        let ledger_id = ledger_id.into_ledger_id();
        Self {
            name: ledger_id.name().to_string(),
            branch: ledger_id.branch().to_string(),
            ledger_id,
            commit_head_id: None,
            commit_t: 0,
            index_head_id: None,
            index_t: 0,
            index_seq: 0,
            default_context: None,
            retracted: false,
            config_id: None,
            source_branch: None,
            branches: 0,
            storage_root: None,
            fence: None,
            frozen: false,
            erasure_generation: 0,
            config_version: Some(0),
        }
    }

    /// Point the index head at `id` at `t`, adding one to
    /// [`Self::index_seq`] when that changes it. Whether it did.
    pub fn set_index_head(&mut self, t: i64, id: Option<ContentId>) -> bool {
        if self.index_t == t && self.index_head_id == id {
            return false;
        }
        self.index_t = t;
        self.index_head_id = id;
        self.index_seq += 1;
        true
    }

    /// What a write made from this record presents.
    pub fn write_basis(&self) -> WriteBasis {
        WriteBasis {
            fence: self.fence,
            erasure_generation: self.erasure_generation,
            source: None,
        }
    }

    /// The folder holding the ledger's artifacts.
    pub fn storage_root(&self) -> StorageRoot {
        self.storage_root
            .clone()
            .unwrap_or_else(|| StorageRoot::legacy(&self.ledger_id.ledger_name()))
    }

    /// The ledger this branch belongs to, from the root a lookup resolved:
    /// the instance its root names, or for a root at the name, from before
    /// name bindings, the instance the migration derives from the name.
    /// `None` for a record read without its binding.
    pub fn instance(&self) -> Option<InstanceId> {
        let root = self.storage_root.as_ref()?;
        Some(
            root.instance()
                .unwrap_or_else(|| lifecycle::legacy_instance(&self.ledger_id.ledger_name())),
        )
    }

    /// Where this branch's artifacts live.
    pub fn storage_namespace(&self) -> StorageNamespace {
        self.storage_root().namespace(&self.branch)
    }

    /// Check if this record has an index
    pub fn has_index(&self) -> bool {
        self.index_head_id.is_some()
    }

    /// Check if there are commits newer than the index
    pub fn has_novelty(&self) -> bool {
        self.commit_t > self.index_t
    }
}

// ============================================================================
// Graph Source types
// ============================================================================

/// Broad capability category for a graph source.
///
/// This provides a first-class way to distinguish *what kind of source*
/// a graph source is, without matching on every specific backend type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum GraphSourceKind {
    /// Default/named graphs stored in a ledger (RDF triple store)
    Ledger,
    /// Persisted indexes queried through graph-integrated patterns (BM25, Vector/HNSW, Geo)
    Index,
    /// Non-ledger data mapped into an RDF-shaped graph (Iceberg, R2RML/JDBC)
    Mapped,
}

/// Specific backend type for a graph source.
///
/// Each variant maps to a concrete implementation that knows how to build,
/// query, and sync a particular kind of graph source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphSourceType {
    /// BM25 full-text search index
    Bm25,
    /// Vector similarity search index (HNSW)
    Vector,
    /// S2 geospatial index
    Geo,
    /// R2RML relational mapping
    R2rml,
    /// Apache Iceberg table
    Iceberg,
    /// R2RML mapping over tables reached through a SQL endpoint
    Sql,
    /// R2RML mapping over Delta Lake tables
    Delta,
    /// Mapping over a JSON API, asked about one subject at a time
    Api,
    /// Unknown/custom graph source type
    Unknown(String),
}

impl GraphSourceType {
    /// Get the broad capability category for this source type.
    pub fn kind(&self) -> GraphSourceKind {
        match self {
            GraphSourceType::Bm25 | GraphSourceType::Vector | GraphSourceType::Geo => {
                GraphSourceKind::Index
            }
            GraphSourceType::R2rml
            | GraphSourceType::Iceberg
            | GraphSourceType::Sql
            | GraphSourceType::Delta
            | GraphSourceType::Api => GraphSourceKind::Mapped,
            GraphSourceType::Unknown(_) => GraphSourceKind::Index, // default assumption
        }
    }

    /// Convert to the compact JSON-LD @type string using `f:` prefix.
    ///
    /// Returns the compact form (e.g., `"f:Bm25Index"`) suitable for use in
    /// JSON files where the `@context` provides `{"f": "https://ns.flur.ee/db#"}`.
    pub fn to_type_string(&self) -> String {
        match self {
            GraphSourceType::Bm25 => "f:Bm25Index".to_string(),
            GraphSourceType::Vector => "f:HnswIndex".to_string(),
            GraphSourceType::Geo => "f:GeoIndex".to_string(),
            GraphSourceType::R2rml => "f:R2rmlMapping".to_string(),
            GraphSourceType::Iceberg => "f:IcebergMapping".to_string(),
            GraphSourceType::Sql => "f:SqlMapping".to_string(),
            GraphSourceType::Delta => "f:DeltaMapping".to_string(),
            GraphSourceType::Api => "f:ApiMapping".to_string(),
            GraphSourceType::Unknown(s) => s.clone(),
        }
    }

    /// Parse from a JSON-LD @type string.
    ///
    /// Accepts compact (`f:Bm25Index`) and full IRI
    /// (`https://ns.flur.ee/db#Bm25Index`) forms, plus fuzzy matching as fallback.
    pub fn from_type_string(s: &str) -> Self {
        match s {
            // Compact forms (primary, used in ns@v3 files)
            "f:Bm25Index" => GraphSourceType::Bm25,
            "f:HnswIndex" => GraphSourceType::Vector,
            "f:GeoIndex" => GraphSourceType::Geo,
            "f:R2rmlMapping" => GraphSourceType::R2rml,
            "f:IcebergMapping" => GraphSourceType::Iceberg,
            "f:SqlMapping" => GraphSourceType::Sql,
            "f:DeltaMapping" => GraphSourceType::Delta,
            "f:ApiMapping" => GraphSourceType::Api,
            // Full IRI forms
            ns_types::BM25_INDEX => GraphSourceType::Bm25,
            ns_types::HNSW_INDEX => GraphSourceType::Vector,
            ns_types::GEO_INDEX => GraphSourceType::Geo,
            ns_types::R2RML_MAPPING => GraphSourceType::R2rml,
            ns_types::ICEBERG_MAPPING => GraphSourceType::Iceberg,
            ns_types::SQL_MAPPING => GraphSourceType::Sql,
            ns_types::DELTA_MAPPING => GraphSourceType::Delta,
            ns_types::API_MAPPING => GraphSourceType::Api,
            _ => GraphSourceType::Unknown(s.to_string()),
        }
    }
}

/// Graph source nameservice record
///
/// Holds metadata for non-ledger graph sources (BM25, Vector, Geo, R2RML, Iceberg, etc.)
/// stored in the nameservice. Graph source records are separate from ledger records but
/// follow a similar ns@v3 storage pattern.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphSourceRecord {
    /// Canonical identifier for this graph source (e.g., "my-search:main")
    #[serde(deserialize_with = "LedgerId::deserialize_persisted")]
    pub graph_source_id: LedgerId,

    /// Base name of the graph source (e.g., "my-search")
    pub name: String,

    /// Branch name (e.g., "main")
    pub branch: String,

    /// Graph source type (BM25, Vector, Geo, R2RML, Iceberg, etc.)
    pub source_type: GraphSourceType,

    /// Configuration as JSON string (parsed by graph source implementation)
    pub config: String,

    /// Dependent ledger IDs (e.g., ["source-ledger:main"])
    pub dependencies: Vec<String>,

    /// Content identifier for the index snapshot (if any)
    pub index_id: Option<ContentId>,

    /// Index watermark (transaction time of indexed data)
    pub index_t: i64,

    /// Whether this graph source has been retracted
    pub retracted: bool,
}

impl GraphSourceRecord {
    /// Where the graph source's artifacts live: always under its own id.
    pub fn storage_namespace(&self) -> StorageNamespace {
        StorageNamespace::graph_source(&self.graph_source_id)
    }

    /// Create a new GraphSourceRecord with required fields
    pub fn new(
        name: impl Into<String>,
        branch: impl Into<String>,
        source_type: GraphSourceType,
        config: impl Into<String>,
        dependencies: Vec<String>,
    ) -> Self {
        let name = name.into();
        let branch = branch.into();
        let graph_source_id = format_ledger_id(&name, &branch).as_str().into_ledger_id();

        Self {
            graph_source_id,
            name,
            branch,
            source_type,
            config: config.into(),
            dependencies,
            index_id: None,
            index_t: 0,
            retracted: false,
        }
    }

    /// Check if this is a BM25 graph source
    pub fn is_bm25(&self) -> bool {
        matches!(self.source_type, GraphSourceType::Bm25)
    }

    /// Check if this is a Vector graph source
    pub fn is_vector(&self) -> bool {
        matches!(self.source_type, GraphSourceType::Vector)
    }

    /// Check if this graph source has an index
    pub fn has_index(&self) -> bool {
        self.index_id.is_some()
    }
}

/// Result of looking up a nameservice record
///
/// Can be either a ledger record or a graph source record.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum NsLookupResult {
    /// A ledger record
    Ledger(NsRecord),
    /// A graph source record (non-ledger)
    GraphSource(GraphSourceRecord),
    /// Record not found
    NotFound,
}

/// Read-only nameservice lookup surface.
///
/// Implementations provide ledger discovery by ledger ID and the
/// associated per-branch reads (refs, graph sources, status, config).
/// This is the read-only counterpart to [`NameService`].
///
/// Callers that only need to read should bind this trait — that lets
/// read-only backends (e.g., a replicated state machine projection)
/// implement the lookup surface without claiming write capability.
#[async_trait]
pub trait NameServiceLookup:
    GraphSourceLookup
    + RefLookup
    + StatusLookup
    + ConfigLookup
    + ReasoningIndexesLookup
    + Debug
    + Send
    + Sync
{
    /// Look up a ledger by its ledger ID (e.g. "mydb:main")
    ///
    /// Returns `None` if the ledger is not found.
    async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>>;

    /// Get all known ledger records
    ///
    /// Used for building in-memory query indexes over the nameservice.
    async fn all_records(&self) -> Result<Vec<NsRecord>>;

    /// Every branch record of `ledger_name`, retracted ones included: passing
    /// `"mydb"` returns `"mydb:main"`, `"mydb:feature-x"` and so on, but not a
    /// ledger nested under the name, such as `"mydb/sub:main"`.
    ///
    /// A record that cannot be read fails the call, as in
    /// [`all_records`](Self::all_records): a caller deciding what to delete
    /// would read a missing branch as one with nothing to protect. A retracted
    /// branch is restorable, so it is listed; the branches a user sees are the
    /// ones not [`retracted`](NsRecord::retracted).
    ///
    /// The default implementation filters [`all_records`](Self::all_records),
    /// which is O(ledgers). Backends that can list one ledger's branches
    /// directly override it, and wrappers must forward it.
    async fn branch_records(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
        let all = self.all_records().await?;
        Ok(all.into_iter().filter(|r| r.name == ledger_name).collect())
    }

    /// Read both head pointers without assembling a full [`NsRecord`].
    ///
    /// Prefer this (or [`RefLookup::get_ref`] for a single head) over
    /// [`lookup`](Self::lookup) whenever only `commit`/`index` identity or
    /// `t` is needed: the full record costs config/context/status parsing
    /// and, on remote backends, more items per read.
    ///
    /// `None` follows [`RefLookup::get_ref`] on the same backend — an
    /// unknown ledger, and (where the backend tombstones) a retracted one —
    /// and the heads are the ones `get_ref` and [`lookup`](Self::lookup)
    /// report.
    ///
    /// Retraction is not applied uniformly across backends — raft tombstones
    /// on this surface, file/DynamoDB/memory do not. See #1670.
    ///
    /// The default reads the two refs separately; backends override when
    /// they can serve both in one read.
    async fn heads(&self, ledger_id: &str) -> Result<Option<LedgerHeads>> {
        let Some(commit) = self.get_ref(ledger_id, RefKind::CommitHead).await? else {
            return Ok(None);
        };
        let index = self
            .get_ref(ledger_id, RefKind::IndexHead)
            .await?
            .unwrap_or(RefValue { id: None, t: 0 });
        Ok(Some(LedgerHeads { commit, index }))
    }

    /// The commit head of a ledger that has not been dropped, with the
    /// ledger's canonical id. `None` for an unknown ledger, a retracted one,
    /// and a graph source, on every backend: unlike [`RefLookup::get_ref`] and
    /// [`heads`](Self::heads), it applies retraction uniformly, so a caller
    /// deciding what may be read can rely on it.
    ///
    /// Prefer it over [`lookup`](Self::lookup) when the index head is not
    /// needed. An object store keeps that in a second object, which this does
    /// not read.
    ///
    /// The default reads the full record. Backends that can read less
    /// override it, and wrappers must forward it.
    async fn live_head(&self, ledger_id: &str) -> Result<Option<LiveHead>> {
        Ok(self
            .lookup(ledger_id)
            .await?
            .filter(|record| !record.retracted)
            .map(LiveHead::from))
    }
}

/// Branch writes outside publication: non-monotonic head reset and the
/// commit-CID index. Branches are created and dropped by the
/// [`lifecycle`] protocols.
///
/// Implementations that can't durably write (e.g., a Raft state-machine
/// projection where writes flow through consensus proposals instead) should
/// skip this trait entirely.
#[async_trait]
pub trait BranchLifecycle: Debug + Send + Sync {
    /// Force-reset a branch's commit head and index head to a previously
    /// captured snapshot.
    ///
    /// Unlike [`CommitPublisher::publish_commit_fenced`] and
    /// [`IndexPublisher::publish_index_fenced`], this bypasses monotonic guards — the new `t` values may be lower than
    /// the current ones. Used to roll back a branch after a failed rebase.
    ///
    /// # Errors
    /// Returns [`NotFound`](NameServiceError::NotFound) if the branch does not exist.
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn reset_head_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        snapshot: NsRecordSnapshot,
    ) -> Result<()>;

    /// Return commit CIDs with `t > since_t`, sorted ascending by `t`, when the
    /// backend maintains a commit-CID index.
    ///
    /// This lets incremental indexing skip the serial commit-DAG walk (one
    /// envelope round-trip per commit to chase parent pointers) and instead
    /// discover the chain in a single lookup, then fetch bodies in parallel.
    ///
    /// `Ok(None)` means the backend keeps no such index; callers MUST fall
    /// back to the serial DAG walk. `Ok(Some(v))` is the gap-free set of
    /// commits after `since_t`. The caller independently validates coverage
    /// before trusting it, so a stale or partial index is never a correctness
    /// hazard — only a missed optimization.
    async fn pending_commit_cids(
        &self,
        ledger_id: &str,
        since_t: i64,
    ) -> Result<Option<Vec<(i64, fluree_db_core::ContentId)>>> {
        let _ = (ledger_id, since_t);
        Ok(None)
    }

    /// Compact the commit-CID index, dropping entries with `t <= up_to_t`.
    ///
    /// Called after a successful index publish + GC so the index never grows
    /// without bound. Default is a no-op for backends that keep no index.
    async fn prune_commit_index(&self, ledger_id: &str, up_to_t: i64) -> Result<()> {
        let _ = (ledger_id, up_to_t);
        Ok(())
    }
}

/// Captured state of an `NsRecord` for rollback purposes.
///
/// Contains only the fields that `reset_head` restores — commit head,
/// index head.
#[derive(Clone, Debug)]
pub struct NsRecordSnapshot {
    pub commit_head_id: Option<ContentId>,
    pub commit_t: i64,
    pub index_head_id: Option<ContentId>,
    pub index_t: i64,
}

impl NsRecordSnapshot {
    /// Capture the restorable fields from an `NsRecord`.
    pub fn from_record(record: &NsRecord) -> Self {
        Self {
            commit_head_id: record.commit_head_id.clone(),
            commit_t: record.commit_t,
            index_head_id: record.index_head_id.clone(),
            index_t: record.index_t,
        }
    }
}

/// Commit-head publishing — what the transactor calls after each
/// successful commit.
#[async_trait]
pub trait CommitPublisher: Debug + Send + Sync {
    /// Publish a new commit
    ///
    /// Only updates if `new_t > existing_t`.
    ///
    /// This is called by the transactor after each successful commit.
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn publish_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()>;

    /// Get the publishing ledger ID for a ledger.
    ///
    /// Returns `None` for "private" publishing (don't write ns field to commit).
    /// Returns `Some(ledger_id)` for the value to write into commit's ns field.
    fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String>;
}

/// Index-head publishing — what the indexer calls when a new
/// index root has been written to the content store.
///
/// Carved off [`Publisher`] so embedders (notably the Raft index
/// publisher) can satisfy just this surface without faking the
/// commit / lifecycle writes they don't drive.
#[async_trait]
pub trait IndexPublisher: Debug + Send + Sync {
    /// Publish a new index
    ///
    /// Only updates if `new_t > existing_t` - STRICTLY monotonic.
    ///
    /// This is called by the indexer after successfully writing new index roots.
    /// The index is published to a separate file/attribute to avoid contention
    /// with commit publishing.
    ///
    /// Note: "equal t prefers index file" is a READ-TIME merge rule, not a write rule.
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn publish_index_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()>;
}

/// Combined write trait for nameservice records. A supertrait
/// composition of the responsibility-aligned write traits — types that
/// implement both get `Publisher` automatically.
///
/// Used as a `dyn` bound where callers genuinely need the full
/// write surface; the carved-off traits ([`IndexPublisher`],
/// [`CommitPublisher`]) are what to reach for when only one slice is
/// needed. Records are created and removed only by the
/// [`lifecycle`] protocols.
pub trait Publisher: IndexPublisher + CommitPublisher {}
impl<T> Publisher for T where T: IndexPublisher + CommitPublisher + ?Sized {}

/// Combined read-write nameservice trait.
///
/// A convenience super-trait for components that need lookup
/// ([`NameServiceLookup`]), branch lifecycle writes ([`BranchLifecycle`]),
/// and commit/index publishing ([`Publisher`]) access through a single
/// `dyn` reference. All types that implement the three automatically
/// implement this trait via the blanket impl.
/// Combined surface indexing reaches through: ledger discovery plus
/// index-head publishing. Carved off the broader
/// [`ReadWriteNameService`] because indexing only needs reads and
/// the one write — letting a replicated implementation (e.g.
/// `RaftNameService` in `fluree-db-consensus`) implement both
/// natively without having to fake the rest of the write surface.
///
/// All types that implement both halves automatically implement
/// this trait via the blanket impl.
pub trait IndexingNameService: NameServiceLookup + IndexPublisher + BranchLifecycle {}

impl<T> IndexingNameService for T where
    T: NameServiceLookup + IndexPublisher + BranchLifecycle + ?Sized
{
}

/// Combined read-write nameservice. Declared as
/// [`IndexingNameService`] + [`BranchLifecycle`] + [`Publisher`]
/// rather than [`NameServiceLookup`] + ... so that `dyn
/// ReadWriteNameService` upcasts to `dyn IndexingNameService`
/// directly — the embedder-friendly path for handing the same
/// nameservice to the indexer alongside the broader write paths.
/// (The constituent traits are unchanged; `IndexingNameService`
/// already requires `NameServiceLookup`, and `Publisher` requires
/// `IndexPublisher`, so the bound is materially the same.)
pub trait ReadWriteNameService: IndexingNameService + BranchLifecycle + Publisher {}

impl<T> ReadWriteNameService for T where T: IndexingNameService + BranchLifecycle + Publisher {}

/// Admin-level publisher operations
///
/// Unlike `Publisher`, these methods allow non-monotonic updates
/// for admin operations like reindexing.
#[async_trait]
pub trait AdminPublisher: Publisher {
    /// Publish index, allowing overwrite when t == existing_t
    ///
    /// Unlike `publish_index()` which enforces strict monotonicity (new_t > existing_t),
    /// this method allows overwriting when t == existing_t. This is needed for admin
    /// operations like `reindex()` where we rebuild to the same t with a new root.
    ///
    /// Note: This does NOT allow t < existing_t to preserve invariants for time-travel
    /// and snapshot history.
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn publish_index_allow_equal_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()>;

    /// Clear the index head of a frozen branch, whose index a purge has
    /// released: nothing loads a frozen branch, and a head naming deleted
    /// files would stop every index sweep of its ledger. `false`, changing
    /// nothing, unless the branch is frozen.
    async fn clear_frozen_index(&self, ledger_id: &str) -> Result<bool> {
        Err(NameServiceError::storage(format!(
            "clearing a frozen branch's index head is not supported here: {ledger_id}"
        )))
    }
}

/// Read-only graph source lookup trait.
///
/// Provides discovery of graph source records without write capability.
/// This is a supertrait of `NameService` so that query execution can
/// detect and resolve graph sources transparently.
#[async_trait]
pub trait GraphSourceLookup: Debug + Send + Sync {
    /// Look up a graph source by its graph_source_id (e.g. "my-search:main").
    ///
    /// Returns `None` if not found or if the record is a ledger (not a graph source).
    async fn lookup_graph_source(&self, graph_source_id: &str)
        -> Result<Option<GraphSourceRecord>>;

    /// Look up any record (ledger or graph source) and return unified result.
    ///
    /// `resource_id` can be either a ledger_id or graph_source_id.
    async fn lookup_any(&self, resource_id: &str) -> Result<NsLookupResult>;

    /// Get all known graph source records
    ///
    /// Used for building in-memory query indexes over the nameservice.
    /// Returns all graph source records including retracted ones (callers can filter by status).
    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>>;
}

/// Graph source publisher trait (read + write).
///
/// Extends `GraphSourceLookup` with publish/retract operations.
/// Required by APIs that create, update, or drop graph sources.
#[async_trait]
pub trait GraphSourcePublisher: GraphSourceLookup {
    /// Publish a graph source configuration record
    ///
    /// Creates or updates the graph source config in nameservice. This stores the
    /// definition (type, config, dependencies) but NOT the index state.
    ///
    /// The config record is stored at `ns@v3/{name}/{branch}.json`.
    async fn publish_graph_source(
        &self,
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: &[String],
    ) -> Result<()>;

    /// Update graph source index head pointer
    ///
    /// Only updates if: `new_index_t > existing_index_t` (strictly monotonic).
    ///
    /// The index record is stored at `ns@v3/{name}/{branch}.index.json`,
    /// separate from the config record to avoid contention.
    ///
    /// Config updates must NOT reset index watermark.
    /// Index updates must NOT rewrite config.
    ///
    /// `sources` names the erasure generation of each source ledger view
    /// the index was built from (see [`WriteBasis`]); a cluster refuses an
    /// index built from a view an erasure has since replaced. Other
    /// backends keep no generations and ignore it.
    async fn publish_graph_source_index(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()>;

    /// Retract a graph source
    ///
    /// Marks the graph source as retracted. Future lookups will return the record
    /// with `retracted: true`.
    async fn retract_graph_source(&self, name: &str, branch: &str) -> Result<()>;

    /// Clear the index head of a retracted graph source, so one created again
    /// under its name starts from no index at all. Otherwise the new index
    /// could not be published below the dropped one's `t`, as it must when
    /// it indexes a ledger that replaced the dropped one's. A live source is
    /// left as it is.
    async fn reset_graph_source_index(&self, name: &str, branch: &str) -> Result<()>;

    /// [`Self::publish_graph_source_index`], also replacing a head at the same
    /// `t`: an index rebuilt from the same state, as a purge rebuilds one
    /// that held erased values. Never one at a lower `t`. `sources` as
    /// there.
    async fn publish_graph_source_index_allow_equal(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        let _ = (index_id, index_t, sources);
        Err(NameServiceError::storage(format!(
            "replacing a graph source's index at the same t is not supported here: \
             {name}:{branch}"
        )))
    }
}

/// Subscription scope for filtering nameservice events.
///
/// Determines which events a subscriber will receive:
/// - `ResourceId(String)` - Only events matching this specific ledger_id or graph_source_id
/// - `All` - All events from any ledger or graph source
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubscriptionScope {
    /// Subscribe to events for a specific resource (ledger_id or graph_source_id)
    ResourceId(LedgerId),
    /// Subscribe to all events (all ledgers and graph sources)
    All,
}

impl SubscriptionScope {
    /// Create a scope for a specific resource ID (ledger_id or graph_source_id)
    pub fn resource_id(id: LedgerId) -> Self {
        Self::ResourceId(id)
    }

    /// Create a scope for all events
    pub fn all() -> Self {
        Self::All
    }

    /// Check if this scope matches a given event's resource_id
    pub fn matches(&self, event_resource_id: &LedgerId) -> bool {
        match self {
            Self::All => true,
            Self::ResourceId(id) => id == event_resource_id,
        }
    }
}

/// Nameservice event emitted when records change.
///
/// These events are **in-process only** (they are not persisted, and they do not
/// automatically propagate across multiple processes/machines even if the
/// nameservice backend is file/storage based).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NameServiceEvent {
    /// A ledger commit head was advanced.
    LedgerCommitPublished {
        ledger_id: LedgerId,
        commit_id: ContentId,
        commit_t: i64,
    },
    /// Runtime configuration changed, even if the commit head did not.
    LedgerConfigPublished {
        ledger_id: LedgerId,
        config_version: i64,
    },
    /// A ledger index head was advanced.
    LedgerIndexPublished {
        ledger_id: LedgerId,
        index_id: ContentId,
        index_t: i64,
    },
    /// A branch's authoritative state went away: fired for a ledger drop,
    /// a branch drop, and purge alike. Consumers use it uniformly to evict
    /// per-branch state, so the distinction between those transitions
    /// isn't conveyed. A branch drop fires it when it freezes the branch,
    /// and again when it deletes the record, which a branch with children
    /// defers until the last of them is dropped.
    ///
    /// `instance` names the ledger the branch belonged to, so a consumer
    /// holding a later ledger under the same name can tell the event is
    /// not about it. `None` when no binding listed the record as it was
    /// deleted: a branch drop unlists the branch first, and a record left
    /// by an interrupted operation is listed by none. The name holds the
    /// same ledger across a branch drop, so nothing is lost there.
    LedgerRetracted {
        ledger_id: LedgerId,
        #[serde(default)]
        instance: Option<InstanceId>,
    },
    /// A branch became visible: a create, import or restore finished, a
    /// branch was created, or a peer copied one. `instance` tells it from
    /// an earlier ledger that held the name. May be announced again, and
    /// before the branch can be looked up, so consumers look it up and
    /// treat it as idempotent.
    LedgerCreated {
        ledger_id: LedgerId,
        instance: InstanceId,
    },
    /// A branch's stored history changed without its heads moving: a
    /// permanent erasure published over its commits, or a purge rewrote its
    /// index. A state cached of it is stale; consumers evict it.
    LedgerRefresh { ledger_id: LedgerId },
    /// A graph source config was published/updated.
    GraphSourceConfigPublished {
        graph_source_id: LedgerId,
        source_type: GraphSourceType,
        dependencies: Vec<LedgerId>,
    },
    /// A graph source index head pointer was advanced.
    GraphSourceIndexPublished {
        graph_source_id: LedgerId,
        index_id: ContentId,
        index_t: i64,
    },
    /// A graph source was retracted.
    GraphSourceRetracted { graph_source_id: LedgerId },
}

/// Subscription handle for receiving ledger updates
#[derive(Debug)]
pub struct Subscription {
    /// The subscription scope (resource_id or all)
    pub scope: SubscriptionScope,
    /// Receiver for nameservice events (in-process).
    pub receiver: broadcast::Receiver<NameServiceEvent>,
}

// ---------------------------------------------------------------------------
// Ref-level CAS (compare-and-set) types and trait
// ---------------------------------------------------------------------------

/// Which ref is being read or updated.
///
/// `Copy` — small enum, pass by value at call sites.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RefKind {
    /// The commit head pointer (`f:commit` + `f:t` in ns@v3).
    CommitHead,
    /// The index head pointer (`f:index` + `f:indexT` in ns@v3).
    IndexHead,
}

/// A ref value: identity + transaction-time watermark.
///
/// Semantics when returned from [`RefPublisher::get_ref`]:
/// - `Some(RefValue { id: None, t: 0 })` — ref exists but is "unborn"
///   (ledger initialised, no commit yet — analogous to git's unborn HEAD).
/// - `Some(RefValue { id: Some(..), .. })` — ref exists with a CID identity.
/// - `None` (at the `Option` level) — ledger ID/ref is completely unknown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefValue {
    /// Content identifier — the **identity** of the referenced object.
    pub id: Option<ContentId>,
    /// Monotonic watermark (transaction time).
    pub t: i64,
}

/// Both head pointers of a ledger branch, read together.
///
/// The cheapest backend-agnostic "where is this ledger" read: every
/// [`NameServiceLookup`] returns it via [`NameServiceLookup::heads`], and
/// backends that can fetch both refs in one round trip override the default.
/// Carries identities (CIDs), not just watermarks, so the values can feed
/// staleness checks and [`RefPublisher::compare_and_set_ref_fenced`] directly.
///
/// The two refs are read together but not necessarily atomically (file
/// backends keep them in separate files), so `index.t > commit.t` is a
/// transient state callers must tolerate — the same rule as [`NsRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerHeads {
    pub commit: RefValue,
    pub index: RefValue,
}

/// The commit head of a ledger that has not been dropped, as
/// [`NameServiceLookup::live_head`] reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveHead {
    /// The ledger's canonical id.
    pub ledger_id: LedgerId,
    /// The ledger the record belongs to ([`NsRecord::instance`]).
    pub instance: Option<InstanceId>,
    pub commit: RefValue,
}

impl From<NsRecord> for LiveHead {
    fn from(record: NsRecord) -> Self {
        Self {
            instance: record.instance(),
            ledger_id: record.ledger_id,
            commit: RefValue {
                id: record.commit_head_id,
                t: record.commit_t,
            },
        }
    }
}

impl LedgerHeads {
    pub fn from_record(record: &NsRecord) -> Self {
        Self {
            commit: RefValue {
                id: record.commit_head_id.clone(),
                t: record.commit_t,
            },
            index: RefValue {
                id: record.index_head_id.clone(),
                t: record.index_t,
            },
        }
    }
}

impl From<&LedgerHeads> for NsRecordSnapshot {
    fn from(heads: &LedgerHeads) -> Self {
        Self {
            commit_head_id: heads.commit.id.clone(),
            commit_t: heads.commit.t,
            index_head_id: heads.index.id.clone(),
            index_t: heads.index.t,
        }
    }
}

/// Outcome of a compare-and-set operation.
///
/// Conflicts are **not errors** — they are expected outcomes of concurrent
/// writes and must be handled by the caller (retry, report, etc.).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CasResult {
    /// CAS succeeded — the ref was updated to the new value.
    Updated,
    /// CAS failed — `expected` did not match the current value.
    /// `actual` carries the current ref (if any) so the caller can decide
    /// what to do next (retry, diverge, etc.).
    Conflict { actual: Option<RefValue> },
}

/// Read-only ref access for ledger head pointers.
///
/// Provides `get_ref` for reading commit/index head refs.
/// This is the read-only counterpart to [`RefPublisher`].
#[async_trait]
pub trait RefLookup: Debug + Send + Sync {
    /// Read the current ref value for a ledger ID + kind.
    ///
    /// Returns:
    /// - `Some(RefValue { id: None, t: 0 })` — ref exists, unborn
    /// - `Some(RefValue { id: Some(..), .. })` — ref exists with CID identity
    /// - `None` — ledger ID/ref completely unknown
    async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>>;
}

/// Explicit ref-level CAS operations for sync.
///
/// CAS compares on **identity** via `id` (ContentId). `t` serves as a
/// **kind-dependent monotonic guard**:
///
/// | Kind         | Guard             | Rationale                          |
/// |--------------|-------------------|------------------------------------|
/// | `CommitHead` | `new.t > cur.t`   | No two commits share a `t`.        |
/// | `IndexHead`  | `new.t >= cur.t`  | Re-index at same `t` is allowed.   |
///
/// "Fast-forward" in Fluree is defined by `t`-ordering, **not** commit
/// ancestry.  If ancestry-based FF is ever needed, commit parent links and a
/// graph walk would be required — that is out of scope here.
#[async_trait]
pub trait RefPublisher: RefLookup {
    /// Atomic compare-and-set.
    ///
    /// Updates the ref **only if** the current identity matches `expected`.
    /// Every branch has both refs from its creation, an unborn branch's as
    /// `RefValue { id: None, t: 0 }`.
    ///
    /// The kind-dependent monotonic guard is also checked:
    /// - `CommitHead`: `new.t > current.t`
    /// - `IndexHead`: `new.t >= current.t`
    ///
    /// Returns [`CasResult::Conflict`] (with the actual value) on mismatch.
    /// A refused fence is an error, not a [`CasResult::Conflict`]: retrying
    /// cannot succeed.
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn compare_and_set_ref_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        kind: RefKind,
        expected: Option<&RefValue>,
        new: &RefValue,
    ) -> Result<CasResult>;

    /// Fast-forward the commit head with a retry loop.
    ///
    /// Succeeds only when `new.t > current.t` (strict monotonicity).
    /// On CAS conflict from a concurrent writer the method re-reads the
    /// current ref and retries if the update is still a fast-forward.
    /// Returns [`CasResult::Conflict`] once it determines the ref has
    /// diverged (`current.t >= new.t` after re-read).
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn fast_forward_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        new: &RefValue,
        max_retries: usize,
    ) -> Result<CasResult> {
        for _ in 0..max_retries {
            let current = self.get_ref(ledger_id, RefKind::CommitHead).await?;

            // Check whether fast-forward is still possible.
            if let Some(ref cur) = current {
                if new.t <= cur.t {
                    return Ok(CasResult::Conflict { actual: current });
                }
            }

            match self
                .compare_and_set_ref_fenced(
                    ledger_id,
                    basis.clone(),
                    RefKind::CommitHead,
                    current.as_ref(),
                    new,
                )
                .await?
            {
                CasResult::Updated => return Ok(CasResult::Updated),
                CasResult::Conflict { actual } => {
                    // Another writer advanced the ref — still FF-able?
                    if let Some(ref a) = actual {
                        if new.t <= a.t {
                            return Ok(CasResult::Conflict { actual });
                        }
                    }
                    // Retry — next iteration re-reads current.
                    continue;
                }
            }
        }
        // Exhausted retries — return latest known state.
        let current = self.get_ref(ledger_id, RefKind::CommitHead).await?;
        Ok(CasResult::Conflict { actual: current })
    }
}

// ---------------------------------------------------------------------------
// V2 Status and Config values
// ---------------------------------------------------------------------------

/// Status payload with extensible metadata.
///
/// The `state` field contains the primary status (e.g., "ready", "indexing", "error").
/// Additional metadata can be stored in `extra` using `#[serde(flatten)]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusPayload {
    /// Primary state value (e.g., "ready", "init", "indexing", "error", "retracted")
    pub state: String,

    /// Extensible metadata (queue_depth, locks, progress, error messages, etc.)
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

impl StatusPayload {
    /// Create a new status payload with just a state
    pub fn new(state: impl Into<String>) -> Self {
        Self {
            state: state.into(),
            extra: std::collections::HashMap::new(),
        }
    }

    /// Create a status payload with state and extra metadata
    pub fn with_extra(
        state: impl Into<String>,
        extra: std::collections::HashMap<String, serde_json::Value>,
    ) -> Self {
        Self {
            state: state.into(),
            extra,
        }
    }

    /// Check if the status indicates "ready" state
    pub fn is_ready(&self) -> bool {
        self.state == "ready"
    }

    /// Check if the status indicates "retracted" state
    pub fn is_retracted(&self) -> bool {
        self.state == "retracted"
    }
}

impl Default for StatusPayload {
    fn default() -> Self {
        Self::new("ready")
    }
}

/// Config payload with known fields + extensibility.
///
/// Contains common config fields like `default_context`, with additional
/// settings stored in `extra`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ConfigPayload {
    /// Content identifier for the default JSON-LD context blob.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_context: Option<ContentId>,

    /// Content ID of the LedgerConfig blob (origin discovery).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_id: Option<ContentId>,

    /// Additional config (index_threshold, replication settings, etc.)
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

impl ConfigPayload {
    /// Create a new empty config payload
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a config payload with a default context CID
    pub fn with_default_context(cid: ContentId) -> Self {
        Self {
            default_context: Some(cid),
            config_id: None,
            extra: std::collections::HashMap::new(),
        }
    }
}

/// Status value (watermark + payload).
///
/// The watermark `v` is a monotonically increasing counter that changes
/// on every status update. Status always has a payload (never unborn).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusValue {
    /// Watermark (monotonically increasing version counter)
    pub v: i64,
    /// Status payload (always present)
    pub payload: StatusPayload,
}

impl StatusValue {
    /// Create a new status value
    pub fn new(v: i64, payload: StatusPayload) -> Self {
        Self { v, payload }
    }

    /// Create initial status value (v=1, state="ready")
    pub fn initial() -> Self {
        Self {
            v: 1,
            payload: StatusPayload::default(),
        }
    }
}

/// Config value (watermark + optional payload).
///
/// The watermark `v` is a monotonically increasing counter. Config can be
/// "unborn" (v=0, payload=None) if no config has been set yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigValue {
    /// Watermark (monotonically increasing version counter)
    pub v: i64,
    /// Config payload (None if unborn)
    pub payload: Option<ConfigPayload>,
}

impl ConfigValue {
    /// Create a new config value
    pub fn new(v: i64, payload: Option<ConfigPayload>) -> Self {
        Self { v, payload }
    }

    /// Create an unborn config value (v=0, no payload)
    pub fn unborn() -> Self {
        Self {
            v: 0,
            payload: None,
        }
    }

    /// Check if this config is unborn (no config set yet)
    pub fn is_unborn(&self) -> bool {
        self.v == 0 && self.payload.is_none()
    }
}

/// Result of a compare-and-set operation for status.
///
/// Conflicts are NOT errors — they indicate the expected value didn't match
/// the current value. The caller should handle conflicts by examining `actual`
/// and deciding whether to retry or report divergence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatusCasResult {
    /// CAS succeeded — status was updated to the new value
    Updated,
    /// CAS failed — expected didn't match current.
    /// `actual` contains the current status value (if record exists).
    Conflict { actual: Option<StatusValue> },
}

/// Result of a compare-and-set operation for config.
///
/// Conflicts are NOT errors — they indicate the expected value didn't match
/// the current value. The caller should handle conflicts by examining `actual`
/// and deciding whether to retry or report divergence.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum ConfigCasResult {
    /// CAS succeeded — config was updated to the new value
    Updated,
    /// CAS failed — expected didn't match current.
    /// `actual` contains the current config value (if record exists).
    Conflict { actual: Option<ConfigValue> },
}

// ---------------------------------------------------------------------------
// V2 Publisher Traits (Status and Config)
// ---------------------------------------------------------------------------

/// Read-only status access.
///
/// Provides `get_status` for reading ledger operational status.
/// This is the read-only counterpart to [`StatusPublisher`].
#[async_trait]
pub trait StatusLookup: Debug + Send + Sync {
    /// Get current status for a ledger ID.
    ///
    /// Returns:
    /// - `Some(StatusValue)` — record exists with status
    /// - `None` — record doesn't exist at all
    async fn get_status(&self, ledger_id: &str) -> Result<Option<StatusValue>>;
}

/// Publisher for the status value (v2 extension).
///
/// Status tracks operational metadata like queue depth, locks, progress,
/// and error states. It uses a monotonically increasing watermark and
/// CAS semantics for coordination.
///
/// Status always exists once a record is created (initial state is "ready" with v=1).
#[async_trait]
pub trait StatusPublisher: StatusLookup {
    /// Push status with CAS semantics.
    ///
    /// Updates only if current matches expected. Returns conflict with actual on mismatch.
    ///
    /// # Arguments
    /// * `ledger_id` - The ledger ID
    /// * `expected` - The expected current status (`None` for initial creation)
    /// * `new` - The new status to set (must have `new.v > expected.v`)
    ///
    /// # Returns
    /// - `Updated` — successfully updated
    /// - `Conflict { actual }` — current didn't match expected
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn push_status_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&StatusValue>,
        new: &StatusValue,
    ) -> Result<StatusCasResult>;
}

/// Read-only config access.
///
/// Provides `get_config` for reading ledger configuration.
/// This is the read-only counterpart to [`ConfigPublisher`].
#[async_trait]
pub trait ConfigLookup: Debug + Send + Sync {
    /// Get current config for a ledger ID.
    ///
    /// Returns:
    /// - `Some(ConfigValue)` — record exists (may be unborn with v=0)
    /// - `None` — record doesn't exist at all
    async fn get_config(&self, ledger_id: &str) -> Result<Option<ConfigValue>>;
}

/// Publisher for the config value (v2 extension).
///
/// Config tracks settings like default context, index thresholds, and other
/// configuration options. It uses a monotonically increasing watermark and
/// CAS semantics.
///
/// Config can be "unborn" (v=0, payload=None) if no config has been set yet.
#[async_trait]
pub trait ConfigPublisher: ConfigLookup {
    /// Push config with CAS semantics.
    ///
    /// Updates only if current matches expected. Returns conflict with actual on mismatch.
    ///
    /// # Arguments
    /// * `ledger_id` - The ledger ID
    /// * `expected` - The expected current config (`None` for initial creation)
    /// * `new` - The new config to set (must have `new.v > expected.v`)
    ///
    /// # Returns
    /// - `Updated` — successfully updated
    /// - `Conflict { actual }` — current didn't match expected
    ///
    /// `fence` is the fence the writer captured when it loaded the branch.
    /// The write is refused with [`NameServiceError::Fenced`] unless the
    /// record carries that fence and is not frozen, so a write presenting
    /// `None`, or to a record that does not exist, is always refused. See
    /// [`binding::fence_admits`].
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&ConfigValue>,
        new: &ConfigValue,
    ) -> Result<ConfigCasResult>;
}

// ---------------------------------------------------------------------------
// Reasoning indexes
// ---------------------------------------------------------------------------

pub use fluree_db_core::reasoning_index::ReasoningIndexes;

/// Result of a compare-and-swap on a branch's reasoning-indexes document.
///
/// A conflict is not an error: `actual` is the document as it stands (`None`
/// when the branch record does not exist), and the caller rebuilds its
/// update from it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReasoningIndexesCasResult {
    Updated,
    Conflict { actual: Option<ReasoningIndexes> },
}

/// Read access to each branch's reasoning-indexes document.
#[async_trait]
pub trait ReasoningIndexesLookup: Debug + Send + Sync {
    /// The branch's document. `Some` with `v == 0` when the branch exists
    /// but no index was ever registered; `None` when the branch record does
    /// not exist (or is a tombstone).
    async fn get_reasoning_indexes(&self, ledger_id: &str) -> Result<Option<ReasoningIndexes>>;
}

/// Compare-and-swap on a branch's reasoning-indexes document.
///
/// Backends check only the version and the fence: the update lands when the
/// stored document's `v` equals `expected_v` and `new.v > expected_v`, and is
/// refused with [`NameServiceError::Fenced`] unless the record carries
/// `fence` and is not frozen. Publication rules (eligibility, basis,
/// progress) run above the nameservice, in
/// [`fluree_db_core::reasoning_index::admit`].
#[async_trait]
pub trait ReasoningIndexesPublisher: ReasoningIndexesLookup {
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected_v: i64,
        new: &ReasoningIndexes,
    ) -> Result<ReasoningIndexesCasResult>;

    /// The largest reasoning-indexes document this store holds, in bytes of
    /// its JSON; `None` for no limit. A larger push is refused before it
    /// writes anything.
    fn max_reasoning_indexes_bytes(&self) -> Option<usize>;
}

/// The version check every backend applies to a reasoning-indexes push.
pub(crate) fn reasoning_indexes_conflict(
    current: &ReasoningIndexes,
    expected_v: i64,
    new: &ReasoningIndexes,
) -> Option<ReasoningIndexesCasResult> {
    (current.v != expected_v || new.v <= current.v).then(|| ReasoningIndexesCasResult::Conflict {
        actual: Some(current.clone()),
    })
}

/// A dynamically-dispatched nameservice with full read-write capability.
///
/// This is the complete set of nameservice traits needed for full read-write
/// access to a nameservice. All concrete nameservice backends (File, Memory,
/// DynamoDB, S3 storage-backed) implement this automatically via the blanket
/// impl.
///
/// Use `Arc<dyn NameServicePublisher>` when a component needs ownership of a
/// nameservice that supports all operations.
pub trait NameServicePublisher:
    ReadWriteNameService
    + AdminPublisher
    + RefPublisher
    + GraphSourcePublisher
    + StatusPublisher
    + ConfigPublisher
    + ReasoningIndexesPublisher
    + LedgerRegistry
    + BranchRecordStore
{
}

impl<T> NameServicePublisher for T where
    T: ReadWriteNameService
        + AdminPublisher
        + RefPublisher
        + GraphSourcePublisher
        + StatusPublisher
        + ConfigPublisher
        + ReasoningIndexesPublisher
        + LedgerRegistry
        + BranchRecordStore
{
}

#[async_trait]
impl<T> LedgerRegistry for Arc<T>
where
    T: LedgerRegistry + ?Sized,
{
    async fn get_binding(&self, name: &str) -> Result<Option<Versioned<NameBinding>>> {
        (**self).get_binding(name).await
    }

    async fn cas_binding(
        &self,
        name: &str,
        expected: Option<u64>,
        new: Option<&NameBinding>,
    ) -> Result<RegistryCas<NameBinding>> {
        (**self).cas_binding(name, expected, new).await
    }

    async fn list_bindings(&self) -> Result<Vec<(String, Versioned<NameBinding>)>> {
        (**self).list_bindings().await
    }

    async fn get_dropped(
        &self,
        instance: &fluree_db_core::InstanceId,
    ) -> Result<Option<Versioned<DroppedLedger>>> {
        (**self).get_dropped(instance).await
    }

    async fn cas_dropped(
        &self,
        instance: &fluree_db_core::InstanceId,
        expected: Option<u64>,
        new: Option<&DroppedLedger>,
    ) -> Result<RegistryCas<DroppedLedger>> {
        (**self).cas_dropped(instance, expected, new).await
    }

    async fn list_dropped(&self) -> Result<Vec<Versioned<DroppedLedger>>> {
        (**self).list_dropped().await
    }

    fn max_dropped_entry_bytes(&self) -> Option<usize> {
        (**self).max_dropped_entry_bytes()
    }
}

#[async_trait]
impl<T> BranchRecordStore for Arc<T>
where
    T: BranchRecordStore + ?Sized,
{
    async fn raw_record(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        (**self).raw_record(ledger_id).await
    }

    async fn all_raw_records(&self) -> Result<Vec<NsRecord>> {
        (**self).all_raw_records().await
    }

    async fn insert_record(&self, record: &NsRecord) -> Result<Option<NsRecord>> {
        (**self).insert_record(record).await
    }

    async fn adopt_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        (**self).adopt_record(ledger_id, fence).await
    }

    async fn freeze_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        (**self).freeze_record(ledger_id, fence).await
    }

    async fn thaw_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        (**self).thaw_record(ledger_id, fence).await
    }

    async fn delete_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        (**self).delete_record(ledger_id, fence).await
    }
}

#[async_trait]
impl<T> GraphSourceLookup for Arc<T>
where
    T: GraphSourceLookup + ?Sized,
{
    async fn lookup_graph_source(
        &self,
        graph_source_id: &str,
    ) -> Result<Option<GraphSourceRecord>> {
        (**self).lookup_graph_source(graph_source_id).await
    }

    async fn lookup_any(&self, resource_id: &str) -> Result<NsLookupResult> {
        (**self).lookup_any(resource_id).await
    }

    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
        (**self).all_graph_source_records().await
    }
}

#[async_trait]
impl<T> RefLookup for Arc<T>
where
    T: RefLookup + ?Sized,
{
    async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>> {
        (**self).get_ref(ledger_id, kind).await
    }
}

#[async_trait]
impl<T> StatusLookup for Arc<T>
where
    T: StatusLookup + ?Sized,
{
    async fn get_status(&self, ledger_id: &str) -> Result<Option<StatusValue>> {
        (**self).get_status(ledger_id).await
    }
}

#[async_trait]
impl<T> ConfigLookup for Arc<T>
where
    T: ConfigLookup + ?Sized,
{
    async fn get_config(&self, ledger_id: &str) -> Result<Option<ConfigValue>> {
        (**self).get_config(ledger_id).await
    }
}

#[async_trait]
impl<T> ReasoningIndexesLookup for Arc<T>
where
    T: ReasoningIndexesLookup + ?Sized,
{
    async fn get_reasoning_indexes(&self, ledger_id: &str) -> Result<Option<ReasoningIndexes>> {
        (**self).get_reasoning_indexes(ledger_id).await
    }
}

#[async_trait]
impl<T> NameServiceLookup for Arc<T>
where
    T: NameServiceLookup + ?Sized,
{
    async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        (**self).lookup(ledger_id).await
    }

    async fn all_records(&self) -> Result<Vec<NsRecord>> {
        (**self).all_records().await
    }

    async fn branch_records(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
        (**self).branch_records(ledger_name).await
    }

    async fn heads(&self, ledger_id: &str) -> Result<Option<LedgerHeads>> {
        (**self).heads(ledger_id).await
    }

    async fn live_head(&self, ledger_id: &str) -> Result<Option<LiveHead>> {
        (**self).live_head(ledger_id).await
    }
}

#[async_trait]
impl<T> BranchLifecycle for Arc<T>
where
    T: BranchLifecycle + ?Sized,
{
    async fn reset_head_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        snapshot: NsRecordSnapshot,
    ) -> Result<()> {
        (**self).reset_head_fenced(ledger_id, basis, snapshot).await
    }

    async fn pending_commit_cids(
        &self,
        ledger_id: &str,
        since_t: i64,
    ) -> Result<Option<Vec<(i64, ContentId)>>> {
        (**self).pending_commit_cids(ledger_id, since_t).await
    }

    async fn prune_commit_index(&self, ledger_id: &str, up_to_t: i64) -> Result<()> {
        (**self).prune_commit_index(ledger_id, up_to_t).await
    }
}

#[async_trait]
impl<T> CommitPublisher for Arc<T>
where
    T: CommitPublisher + ?Sized,
{
    async fn publish_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()> {
        (**self)
            .publish_commit_fenced(ledger_id, basis, commit_t, commit_id)
            .await
    }

    fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
        (**self).publishing_ledger_id(ledger_id)
    }
}

#[async_trait]
impl<T> IndexPublisher for Arc<T>
where
    T: IndexPublisher + ?Sized,
{
    async fn publish_index_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        (**self)
            .publish_index_fenced(ledger_id, basis, index_t, index_id)
            .await
    }
}

#[async_trait]
impl<T> AdminPublisher for Arc<T>
where
    T: AdminPublisher + ?Sized,
{
    async fn publish_index_allow_equal_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        (**self)
            .publish_index_allow_equal_fenced(ledger_id, basis, index_t, index_id)
            .await
    }

    async fn clear_frozen_index(&self, ledger_id: &str) -> Result<bool> {
        (**self).clear_frozen_index(ledger_id).await
    }
}

#[async_trait]
impl<T> RefPublisher for Arc<T>
where
    T: RefPublisher + ?Sized,
{
    async fn compare_and_set_ref_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        kind: RefKind,
        expected: Option<&RefValue>,
        new: &RefValue,
    ) -> Result<CasResult> {
        (**self)
            .compare_and_set_ref_fenced(ledger_id, basis, kind, expected, new)
            .await
    }
}

#[async_trait]
impl<T> GraphSourcePublisher for Arc<T>
where
    T: GraphSourcePublisher + ?Sized,
{
    async fn publish_graph_source(
        &self,
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: &[String],
    ) -> Result<()> {
        (**self)
            .publish_graph_source(name, branch, source_type, config, dependencies)
            .await
    }

    async fn publish_graph_source_index(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        (**self)
            .publish_graph_source_index(name, branch, index_id, index_t, sources)
            .await
    }

    async fn retract_graph_source(&self, name: &str, branch: &str) -> Result<()> {
        (**self).retract_graph_source(name, branch).await
    }

    async fn reset_graph_source_index(&self, name: &str, branch: &str) -> Result<()> {
        (**self).reset_graph_source_index(name, branch).await
    }

    async fn publish_graph_source_index_allow_equal(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        (**self)
            .publish_graph_source_index_allow_equal(name, branch, index_id, index_t, sources)
            .await
    }
}

#[async_trait]
impl<T> StatusPublisher for Arc<T>
where
    T: StatusPublisher + ?Sized,
{
    async fn push_status_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&StatusValue>,
        new: &StatusValue,
    ) -> Result<StatusCasResult> {
        (**self)
            .push_status_fenced(ledger_id, fence, expected, new)
            .await
    }
}

#[async_trait]
impl<T> ReasoningIndexesPublisher for Arc<T>
where
    T: ReasoningIndexesPublisher + ?Sized,
{
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected_v: i64,
        new: &ReasoningIndexes,
    ) -> Result<ReasoningIndexesCasResult> {
        (**self)
            .push_reasoning_indexes_fenced(ledger_id, fence, expected_v, new)
            .await
    }

    fn max_reasoning_indexes_bytes(&self) -> Option<usize> {
        (**self).max_reasoning_indexes_bytes()
    }
}

#[async_trait]
impl<T> ConfigPublisher for Arc<T>
where
    T: ConfigPublisher + ?Sized,
{
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&ConfigValue>,
        new: &ConfigValue,
    ) -> Result<ConfigCasResult> {
        (**self)
            .push_config_fenced(ledger_id, fence, expected, new)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::ContentKind;

    #[test]
    fn test_ns_record_new() {
        let record = NsRecord::new("mydb:main");
        assert_eq!(record.name, "mydb");
        assert_eq!(record.branch, "main");
        assert_eq!(record.ledger_id, "mydb:main");
        assert_eq!(record.commit_t, 0);
        assert_eq!(record.index_t, 0);
        assert!(!record.retracted);
    }

    #[test]
    fn test_ns_record_has_novelty() {
        let mut record = NsRecord::new("mydb:main");
        assert!(!record.has_novelty());

        record.commit_t = 10;
        record.index_t = 5;
        assert!(record.has_novelty());

        record.index_t = 10;
        assert!(!record.has_novelty());
    }

    #[test]
    fn test_graph_source_type_to_string() {
        // to_type_string returns compact "f:" prefixed forms
        assert_eq!(GraphSourceType::Bm25.to_type_string(), "f:Bm25Index");
        assert_eq!(GraphSourceType::Vector.to_type_string(), "f:HnswIndex");
        assert_eq!(GraphSourceType::Geo.to_type_string(), "f:GeoIndex");
        assert_eq!(GraphSourceType::R2rml.to_type_string(), "f:R2rmlMapping");
        assert_eq!(
            GraphSourceType::Iceberg.to_type_string(),
            "f:IcebergMapping"
        );
        assert_eq!(
            GraphSourceType::Unknown("https://example.com/Custom".to_string()).to_type_string(),
            "https://example.com/Custom"
        );
    }

    #[test]
    fn test_graph_source_type_from_string() {
        // Full IRI forms
        assert_eq!(
            GraphSourceType::from_type_string(ns_types::BM25_INDEX),
            GraphSourceType::Bm25
        );
        assert_eq!(
            GraphSourceType::from_type_string(ns_types::HNSW_INDEX),
            GraphSourceType::Vector
        );
        assert_eq!(
            GraphSourceType::from_type_string(ns_types::GEO_INDEX),
            GraphSourceType::Geo
        );
        assert_eq!(
            GraphSourceType::from_type_string(ns_types::R2RML_MAPPING),
            GraphSourceType::R2rml
        );
        assert_eq!(
            GraphSourceType::from_type_string(ns_types::ICEBERG_MAPPING),
            GraphSourceType::Iceberg
        );
        // Unknown types
        assert_eq!(
            GraphSourceType::from_type_string("https://example.com/Custom"),
            GraphSourceType::Unknown("https://example.com/Custom".to_string())
        );
    }

    #[test]
    fn test_graph_source_type_kind() {
        assert_eq!(GraphSourceType::Bm25.kind(), GraphSourceKind::Index);
        assert_eq!(GraphSourceType::Vector.kind(), GraphSourceKind::Index);
        assert_eq!(GraphSourceType::Geo.kind(), GraphSourceKind::Index);
        assert_eq!(GraphSourceType::R2rml.kind(), GraphSourceKind::Mapped);
        assert_eq!(GraphSourceType::Iceberg.kind(), GraphSourceKind::Mapped);
    }

    #[test]
    fn test_graph_source_record_new() {
        let record = GraphSourceRecord::new(
            "my-search",
            "main",
            GraphSourceType::Bm25,
            r#"{"k1": 1.2, "b": 0.75}"#,
            vec!["source-ledger:main".to_string()],
        );

        assert_eq!(record.name, "my-search");
        assert_eq!(record.branch, "main");
        assert_eq!(record.graph_source_id, "my-search:main");
        assert_eq!(record.source_type, GraphSourceType::Bm25);
        assert_eq!(record.config, r#"{"k1": 1.2, "b": 0.75}"#);
        assert_eq!(record.dependencies, vec!["source-ledger:main".to_string()]);
        assert_eq!(record.index_id, None);
        assert_eq!(record.index_t, 0);
        assert!(!record.retracted);
    }

    #[test]
    fn test_graph_source_record_is_bm25() {
        let bm25 = GraphSourceRecord::new("search", "main", GraphSourceType::Bm25, "{}", vec![]);
        let r2rml = GraphSourceRecord::new("mapping", "main", GraphSourceType::R2rml, "{}", vec![]);

        assert!(bm25.is_bm25());
        assert!(!r2rml.is_bm25());
    }

    #[test]
    fn test_graph_source_record_has_index() {
        let mut record =
            GraphSourceRecord::new("search", "main", GraphSourceType::Bm25, "{}", vec![]);
        assert!(!record.has_index());

        record.index_id = Some(ContentId::new(
            ContentKind::IndexRoot,
            b"test-graph-source-index",
        ));
        record.index_t = 42;
        assert!(record.has_index());
    }

    // ========== V2 Status/Config Value Tests ==========

    #[test]
    fn test_status_payload_new() {
        let status = StatusPayload::new("ready");
        assert_eq!(status.state, "ready");
        assert!(status.extra.is_empty());
        assert!(status.is_ready());
        assert!(!status.is_retracted());
    }

    #[test]
    fn test_status_payload_with_extra() {
        let mut extra = std::collections::HashMap::new();
        extra.insert("queue_depth".to_string(), serde_json::json!(5));
        extra.insert("last_commit_ms".to_string(), serde_json::json!(42));

        let status = StatusPayload::with_extra("indexing", extra);
        assert_eq!(status.state, "indexing");
        assert_eq!(status.extra.get("queue_depth"), Some(&serde_json::json!(5)));
        assert!(!status.is_ready());
    }

    #[test]
    fn test_status_payload_default() {
        let status = StatusPayload::default();
        assert_eq!(status.state, "ready");
        assert!(status.extra.is_empty());
    }

    #[test]
    fn test_config_payload_new() {
        let config = ConfigPayload::new();
        assert_eq!(config.default_context, None);
        assert!(config.extra.is_empty());
    }

    #[test]
    fn test_config_payload_with_default_context() {
        let cid = ContentId::new(ContentKind::LedgerConfig, b"test-context-data");
        let config = ConfigPayload::with_default_context(cid.clone());
        assert_eq!(config.default_context, Some(cid));
    }

    #[test]
    fn test_status_value_new() {
        let status = StatusValue::new(42, StatusPayload::new("ready"));
        assert_eq!(status.v, 42);
        assert_eq!(status.payload.state, "ready");
    }

    #[test]
    fn test_status_value_initial() {
        let status = StatusValue::initial();
        assert_eq!(status.v, 1);
        assert_eq!(status.payload.state, "ready");
    }

    #[test]
    fn test_config_value_new() {
        let ctx_cid = ContentId::new(ContentKind::LedgerConfig, b"ctx");
        let config = ConfigValue::new(5, Some(ConfigPayload::with_default_context(ctx_cid)));
        assert_eq!(config.v, 5);
        assert!(config.payload.is_some());
        assert!(!config.is_unborn());
    }

    #[test]
    fn test_config_value_unborn() {
        let config = ConfigValue::unborn();
        assert_eq!(config.v, 0);
        assert!(config.payload.is_none());
        assert!(config.is_unborn());
    }

    #[test]
    fn test_status_cas_result() {
        let updated = StatusCasResult::Updated;
        let conflict = StatusCasResult::Conflict {
            actual: Some(StatusValue::initial()),
        };

        assert!(matches!(updated, StatusCasResult::Updated));
        assert!(matches!(conflict, StatusCasResult::Conflict { .. }));
    }

    #[test]
    fn test_config_cas_result() {
        let updated = ConfigCasResult::Updated;
        let conflict = ConfigCasResult::Conflict {
            actual: Some(ConfigValue::unborn()),
        };

        assert!(matches!(updated, ConfigCasResult::Updated));
        assert!(matches!(conflict, ConfigCasResult::Conflict { .. }));
    }

    /// Exercises the trait-default `heads()` — only `get_ref` is implemented,
    /// and the index ref is deliberately reported as unknown.
    #[derive(Debug)]
    struct RefOnlyNs;

    #[async_trait]
    impl RefLookup for RefOnlyNs {
        async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>> {
            Ok(match (ledger_id, kind) {
                ("db:main", RefKind::CommitHead) => Some(RefValue {
                    id: Some(ContentId::new(ContentKind::Commit, b"c")),
                    t: 7,
                }),
                _ => None,
            })
        }
    }
    #[async_trait]
    impl GraphSourceLookup for RefOnlyNs {
        async fn lookup_graph_source(&self, _: &str) -> Result<Option<GraphSourceRecord>> {
            Ok(None)
        }
        async fn lookup_any(&self, _: &str) -> Result<NsLookupResult> {
            Ok(NsLookupResult::NotFound)
        }
        async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
            Ok(vec![])
        }
    }
    #[async_trait]
    impl StatusLookup for RefOnlyNs {
        async fn get_status(&self, _: &str) -> Result<Option<StatusValue>> {
            Ok(None)
        }
    }
    #[async_trait]
    impl ConfigLookup for RefOnlyNs {
        async fn get_config(&self, _: &str) -> Result<Option<ConfigValue>> {
            Ok(None)
        }
    }
    #[async_trait]
    impl ReasoningIndexesLookup for RefOnlyNs {
        async fn get_reasoning_indexes(&self, _: &str) -> Result<Option<ReasoningIndexes>> {
            Ok(None)
        }
    }
    #[async_trait]
    impl NameServiceLookup for RefOnlyNs {
        async fn lookup(&self, _: &str) -> Result<Option<NsRecord>> {
            Ok(None)
        }
        async fn all_records(&self) -> Result<Vec<NsRecord>> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn heads_default_composes_get_ref() {
        let heads = RefOnlyNs.heads("db:main").await.unwrap().unwrap();
        assert_eq!(heads.commit.t, 7);
        assert_eq!(heads.index, RefValue { id: None, t: 0 });
        assert_eq!(RefOnlyNs.heads("other:main").await.unwrap(), None);
        let snap = NsRecordSnapshot::from(&heads);
        assert_eq!((snap.commit_t, snap.index_t), (7, 0));
    }
}
