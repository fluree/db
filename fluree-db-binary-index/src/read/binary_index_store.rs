//! Index store: loads FIR6 roots and provides value decoding via `o_type`.
//!
//! - `BranchManifest` for routing
//! - `o_type` table for decode dispatch
//! - `ColumnBatch` output

use std::cmp::Ordering;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::OnceLock;
use std::time::Duration;

use crate::format::run_record::LIST_INDEX_NONE;
use fluree_db_core::clock::Instant;
use fluree_db_core::ids::DatatypeDictId;
use fluree_db_core::ns_encoding::{
    canonical_split, encode_registered, table_full, NsLookup, NsSplitMode,
};
use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::o_type_registry::OTypeRegistry;
use fluree_db_core::stats_view::ValueCountsByPredicate;
use fluree_db_core::value_id::{ObjKey, ObjKind};
use fluree_db_core::{
    ContentBytes, ContentId, ContentStore, FlakeMeta, FlakeValue, PrefixTrie, RuntimeSmallDicts,
    Sid,
};
use fluree_db_core::{GraphId, NO_ARENA_GRAPH};
use fluree_vocab::{geo_names, jsonld_names, namespaces, rdf_names, xsd_names};
use parking_lot::RwLock;

use crate::dict::forward_pack::{KIND_STRING_FWD, KIND_SUBJECT_FWD};
use crate::dict::global_dict::{LanguageTagDict, PredicateDict};
use crate::dict::pack_reader::ForwardPackReader;
use crate::dict::term_dict::TermDictReader;
use crate::dict::DictTreeReader;
use crate::format::branch::{read_branch_from_bytes, BranchManifest};
use crate::format::index_root::{BranchTree, IndexRoot, OTypeTableEntry};
use crate::format::leaf::DecodedLeafDirV3;
use crate::format::run_record::RunSortOrder;
use crate::read::written::WrittenObjects;

use super::leaflet_cache::LeafletCache;

const HOT_REMOTE_LEAF_PROMOTION_TOUCHES: usize = 2;
#[cfg(not(target_arch = "wasm32"))]
const CAS_HELPER_RUNTIME_THREADS: usize = 2;

// ============================================================================
// Shared dictionary / CAS utilities
// ============================================================================

/// All dictionary and encoding state needed to translate between
/// human-readable IRIs/strings and compact integer IDs.
pub(crate) struct DictionarySet {
    pub(crate) predicates: PredicateDict,
    pub(crate) predicate_reverse: HashMap<String, u32>,
    /// Graph IRI → dict_index (0-based). g_id = dict_index + 1.
    pub(crate) graphs_reverse: HashMap<String, GraphId>,
    /// Subject forward packs keyed by ns_code.
    pub(crate) subject_forward_packs: std::collections::BTreeMap<u16, ForwardPackReader>,
    pub(crate) subject_reverse_tree: Option<Arc<DictTreeReader>>,
    /// String forward pack reader (all string IDs in one stream).
    pub(crate) string_forward_packs: ForwardPackReader,
    pub(crate) string_reverse_tree: Option<Arc<DictTreeReader>>,
    /// Triple-term dictionary; `None` when the root carries no term section.
    pub(crate) term_dict: Option<TermDictReader>,
    // Kept for: DictOverlay watermark computation (query overlay resolution).
    // Use when: DictOverlay is wired into V3 query execution for overlay transactions.
    #[expect(dead_code)]
    pub(crate) subject_count: u32,
    /// Total string count (for DictOverlay watermark).
    pub(crate) string_count: u32,
    /// Namespace tables and the prefix trie are shared with the previous
    /// store across a reload when the root's namespace table is unchanged
    /// (`Arc::make_mut` on augmentation), so a publish does not rebuild them.
    pub(crate) namespace_codes: Arc<HashMap<u16, String>>,
    pub(crate) namespace_reverse: Arc<HashMap<String, u16>>,
    pub(crate) prefix_trie: Arc<PrefixTrie>,
    pub(crate) language_tags: LanguageTagDict,
    pub(crate) dt_sids: Vec<Sid>,
}

/// Optional per-fetch ceiling for CAS reads bridged from sync code, from
/// `FLUREE_CAS_SYNC_TIMEOUT_MS`. `None` (the default) means no ceiling beyond
/// the storage backend's own request timeout (e.g. S3's 35s send_timeout).
/// Applied by the leaf, dict, and pack read bridges so a stalled fetch becomes
/// a bounded error instead of an unbounded block.
pub(crate) fn cas_sync_timeout() -> Option<Duration> {
    std::env::var("FLUREE_CAS_SYNC_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
}

/// How a remote leaf is fetched when a reader first needs its data.
///
/// Directory-only opens ([`BinaryIndexStore::open_leaf_dir`]) read just the
/// header+directory prefix under either policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RemoteLeafFetch {
    /// One GET for the whole leaf, persisted to the disk cache and shared by
    /// concurrent readers. A remote request costs about the same for a few KB
    /// as for a whole leaf, so this halves requests for a point read and
    /// bounds a traversal's requests by the leaves it touches.
    #[default]
    Whole,
    /// Header+directory, then byte-range reads per leaflet; the whole leaf
    /// is fetched once a leaf is reopened or scanned. Fewer bytes per cold
    /// touch, more requests.
    Ranged,
}

impl RemoteLeafFetch {
    /// `FLUREE_REMOTE_LEAF_FETCH=ranged|whole`, else the default.
    pub fn from_env() -> Self {
        match std::env::var("FLUREE_REMOTE_LEAF_FETCH").as_deref() {
            Ok("ranged") => Self::Ranged,
            Ok("whole") => Self::Whole,
            Ok(other) => {
                tracing::warn!(
                    value = other,
                    "unknown FLUREE_REMOTE_LEAF_FETCH; using whole"
                );
                Self::Whole
            }
            Err(_) => Self::default(),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn shared_cas_helper_runtime() -> io::Result<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();

    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(CAS_HELPER_RUNTIME_THREADS)
            .thread_name("fluree-cas-helper")
            .enable_all()
            .build()
            .map_err(|e| format!("failed to build shared CAS helper runtime: {e}"))
    })
    .as_ref()
    .map_err(|e| io::Error::other(e.clone()))
}

#[cfg(not(target_arch = "wasm32"))]
fn run_on_shared_cas_helper_thread<T, Fut>(fut: Fut) -> io::Result<T>
where
    T: Send + 'static,
    Fut: std::future::Future<Output = io::Result<T>> + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel::<io::Result<T>>(1);
    std::thread::Builder::new()
        .name("fluree-cas-helper-bridge".into())
        .spawn(move || {
            let result = shared_cas_helper_runtime().and_then(|rt| rt.block_on(fut));
            let _ = tx.send(result);
        })
        .map_err(|e| io::Error::other(format!("failed to spawn CAS helper bridge: {e}")))?;
    rx.recv()
        .map_err(|_| io::Error::other("CAS helper bridge thread panicked"))?
}

/// Drive an async future to completion from synchronous code, safely on any
/// Tokio runtime flavor.
///
/// On a **multi-thread** runtime this uses `block_in_place(handle.block_on)`:
/// the calling worker is converted to a blocking thread and Tokio promotes a
/// replacement that keeps driving the IO reactor / timer, so the awaited
/// future (e.g. an S3 `get`) makes progress even while this thread blocks.
/// On a **current-thread** (or unknown) runtime it moves the blocking wait to a
/// helper thread backed by the process-wide CAS helper runtime, so it never
/// deadlocks the single thread. With no ambient runtime (e.g. Rayon workers),
/// it drives the future directly on that same long-lived helper runtime.
///
/// This is the canonical sync→async bridge for the index read path. All
/// CAS-backed reads (leaf bytes, dict-tree leaves, forward packs) must go
/// through it. A hand-rolled bridge that spawns a thread, calls
/// `Handle::block_on` on the outer runtime, and waits on `rx.recv()` instead
/// re-injects the fetch onto the outer runtime with no `block_in_place`; on a
/// small (e.g. 2-worker) runtime every worker can then park in `recv` with no
/// thread left to drive the reactor, so the fetch never completes — a hard wedge.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn run_sync_on_runtime<T, Fut>(fut: Fut) -> io::Result<T>
where
    T: Send + 'static,
    Fut: std::future::Future<Output = io::Result<T>> + Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::MultiThread => {
                // Safe on multithread runtimes: allow blocking in-place while we
                // drive the async future to completion.
                tokio::task::block_in_place(|| handle.block_on(fut))
            }
            tokio::runtime::RuntimeFlavor::CurrentThread => {
                // Avoid deadlock:
                // - We're on the single runtime thread.
                // - Calling `Runtime::block_on` directly here can panic or stall.
                // Move the wait to a plain thread, but keep the async work on the
                // long-lived CAS helper runtime so SDK dispatch tasks outlive each
                // individual fetch.
                run_on_shared_cas_helper_thread(fut)
            }
            _ => {
                // Future-proofing: treat unknown flavors conservatively.
                run_on_shared_cas_helper_thread(fut)
            }
        },
        Err(_) => {
            // No runtime context available (for example a Rayon worker). Use the
            // process-wide runtime so pooled async-client connections keep their
            // dispatch tasks on a runtime that is not dropped after each fetch.
            shared_cas_helper_runtime()?.block_on(fut)
        }
    }
}

/// wasm32: no threads and no `block_on` — a sync-context CAS fetch cannot be
/// bridged. Every CAS-backed sync read path short-circuits *before* reaching
/// this bridge: it serves already-resident bytes via
/// `ContentStore::get_local` and surfaces a typed
/// [`super::need_fetch::NeedFetch`] miss (naming the wanted CID) for an async
/// caller to fetch and retry. Reaching this stub therefore means a read path
/// gained a bridge call without a wasm residency arm — keep it an error, not
/// an `unreachable!`, so that bug degrades to a failed query. SEAM(wasm).
#[cfg(target_arch = "wasm32")]
#[allow(dead_code)]
pub(crate) fn run_sync_on_runtime<T, Fut>(fut: Fut) -> io::Result<T>
where
    T: Send + 'static,
    Fut: std::future::Future<Output = io::Result<T>> + Send + 'static,
{
    // Intentionally discard the future: there is no runtime to drive it on
    // wasm32, and reaching this stub is itself the bug (a read path missing
    // its residency arm). `drop` rather than `let _ =` so the discard is
    // explicit and clippy's `let_underscore_future` does not read it as an
    // accidental un-awaited future.
    drop(fut);
    Err(io::Error::other(
        "sync CAS fetch bridge unavailable on wasm32; this read path is missing \
         a residency-tier arm (expected get_local + NeedFetch)",
    ))
}

/// Wait on a synchronous single-flight (moka `get_with`/`try_get_with`,
/// `OnceCell::get_or_try_init`, `OnceLock::get_or_init`) in a Tokio blocking
/// region when on a multi-thread runtime.
///
/// A single-flight wait is **synchronous**: when N callers contend on one key
/// or cell, one runs the initializer and the other N-1 **block the calling
/// thread** until it finishes. The leader's load can need runtime tasks to run
/// (a CAS fetch through [`run_sync_on_runtime`]), and a waiter that parks its
/// worker outright can starve them two ways:
///
/// - On a small (e.g. AWS Lambda 2-worker) runtime the waiters park every
///   worker, leaving nothing to drive the IO reactor (one envelope's
///   sub-queries, contending the same cold dict/column key, burn the
///   container).
/// - A parked worker keeps the task in its LIFO slot, which no other worker
///   can steal. When that task is one the leader's fetch needs, the fetch
///   never completes, however many workers are idle.
///
/// Either way the key or cell stays locked forever: a hard, permanent wedge.
/// `block_in_place` converts the waiting worker: Tokio promotes a replacement
/// that keeps the reactor live, and the LIFO slot's task moves to the
/// stealable queue.
///
/// Callers MUST peek first (non-blocking `get`) and only enter this region on
/// a miss, so hits never pay the conversion cost (every scan and dictionary
/// lookup flows through these waits).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn in_blocking_region<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// wasm32 is single-threaded: there is no worker to convert, run inline.
#[cfg(target_arch = "wasm32")]
pub(crate) fn in_blocking_region<T>(f: impl FnOnce() -> T) -> T {
    f()
}

// ============================================================================
// Per-graph V3 index data
// ============================================================================

/// What a single-graph scan reads: see [`BinaryIndexStore::graph_tree`].
#[derive(Clone)]
pub struct GraphTree {
    pub branch: Arc<BranchManifest>,
    /// The order of `branch` — pooled when `g_filter` is set.
    pub order: RunSortOrder,
    /// Keep only this graph's rows (pooled tree).
    pub g_filter: Option<GraphId>,
}

/// The pooled tree shared by small named graphs.
struct PoolIndex {
    /// Membership by graph id.
    member: Vec<bool>,
    /// Pooled graph ids, sorted.
    graphs: Vec<GraphId>,
    /// Pooled graphs without a `graph_indexes` entry (one holding only
    /// arenas), so the graph count needs no walk.
    unindexed: usize,
    orders: HashMap<RunSortOrder, Arc<BranchManifest>>,
    /// Branch cid behind each order; what a reload matches on to reuse it.
    order_cids: HashMap<RunSortOrder, ContentId>,
    /// Each secondary order's delta events since its base, every run merged
    /// and sorted by the order's key, with the run cids they came from.
    deltas: HashMap<RunSortOrder, (Vec<ContentId>, Arc<[crate::read::types::OverlayOp]>)>,
}

impl PoolIndex {
    #[inline]
    fn contains(&self, g_id: GraphId) -> bool {
        self.member.get(g_id as usize).copied().unwrap_or(false)
    }
}

struct GraphIndex {
    orders: HashMap<RunSortOrder, Arc<BranchManifest>>,
    /// Branch cid behind each named-graph order (default-graph orders are
    /// inline in the root); what a reload matches on to reuse the manifest.
    order_cids: HashMap<RunSortOrder, ContentId>,
    numbig: HashMap<u32, crate::arena::numbig::NumBigArena>,
    vectors: HashMap<u32, crate::arena::vector::LazyVectorArena>,
    spatial: HashMap<u32, Arc<dyn crate::wasm_compat::SpatialIndexProvider>>,
    /// Fulltext arenas keyed by `(p_id, lang_id)` — one arena per language
    /// on each property. `@fulltext`-datatype and configured-English content
    /// both resolve to the dict-assigned id for `"en"` and share a bucket.
    fulltext: HashMap<(u32, u16), Arc<crate::arena::fulltext::FulltextArena>>,
}

impl GraphIndex {
    fn empty() -> Self {
        Self {
            orders: HashMap::new(),
            order_cids: HashMap::new(),
            numbig: HashMap::new(),
            vectors: HashMap::new(),
            spatial: HashMap::new(),
            fulltext: HashMap::new(),
        }
    }
}

// ============================================================================
// BinaryIndexStore
// ============================================================================

/// Process-global source of [`BinaryIndexStore`] instance ids. Stamped once at
/// construction; every from-scratch load/rebuild (initial load, reindex swap,
/// refresh-on-new-namespace, historical-view load) gets a new id, while ordinary
/// commits reuse the same store `Arc` (so the id is stable across commits).
///
/// Used to key the per-segment overlay-translation cache: this id identifies the
/// FROZEN dictionary id-assignment (predicate / string / subject / namespace)
/// that translation reads. `max_t` (= `index_t`) does NOT, because a same-`index_t`
/// rebuild (or a refresh-on-new-namespace) can re-rank dict ids at an unchanged
/// `max_t`. INVARIANT: every from-scratch dict rebuild must construct a new store
/// (true today — the only in-place dict mutation, novelty append via
/// `apply_single_commit`, preserves existing ids). If that ever changes, this id
/// must change with it, or the translation cache will serve stale ids.
static NEXT_STORE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A store error as the `io::Error` the sync read path speaks.
fn storage_io_error(e: fluree_db_core::Error) -> io::Error {
    match e {
        fluree_db_core::Error::NotFound(msg) => io::Error::new(io::ErrorKind::NotFound, msg),
        other => io::Error::other(other.to_string()),
    }
}

/// [`ContentStore::prefetch`] every distinct id in `ids`, concurrently up to
/// the permits `budget` has free, holding a permit per fetch. Returns how
/// many ids were asked for. Failures are logged and skipped: a prefetch only
/// saves the sync read a fetch.
async fn prefetch_all(
    cs: &Arc<dyn ContentStore>,
    ids: impl IntoIterator<Item = ContentId>,
    budget: &Arc<tokio::sync::Semaphore>,
    what: &'static str,
) -> usize {
    use futures::stream::StreamExt;
    let mut seen = std::collections::HashSet::new();
    let targets: Vec<ContentId> = ids
        .into_iter()
        .filter(|id| seen.insert(id.clone()))
        .collect();
    let count = targets.len();
    let width = budget.available_permits().max(1);
    futures::stream::iter(targets)
        .for_each_concurrent(width, |cid| async move {
            let Ok(_permit) = budget.acquire().await else {
                return;
            };
            if let Err(e) = cs.prefetch(&cid).await {
                tracing::debug!(%cid, error = %e, what, "prefetch failed; continuing");
            }
        })
        .await;
    count
}

/// Memo behind [`BinaryIndexStore::predicate_id_for_sid`]: the map, and per
/// namespace code the name lengths (mod 64) its predicates have, so most IRIs
/// that are not predicates — every one outside a predicate's namespace — are
/// answered without hashing their name.
struct PredicateIdsBySid {
    by_sid: rustc_hash::FxHashMap<Sid, u32>,
    /// Indexed by namespace code, up to the highest one a predicate uses.
    name_lengths: Box<[u64]>,
}

impl PredicateIdsBySid {
    fn new(sids: &[Sid]) -> Self {
        let top = sids
            .iter()
            .map(|sid| usize::from(sid.namespace_code) + 1)
            .max()
            .unwrap_or(0);
        let mut name_lengths = vec![0u64; top];
        let mut by_sid = rustc_hash::FxHashMap::default();
        by_sid.reserve(sids.len());
        for (p_id, sid) in sids.iter().enumerate() {
            name_lengths[usize::from(sid.namespace_code)] |= Self::length_bit(sid);
            by_sid.insert(sid.clone(), p_id as u32);
        }
        Self {
            by_sid,
            name_lengths: name_lengths.into(),
        }
    }

    #[inline]
    fn length_bit(sid: &Sid) -> u64 {
        1 << (sid.name.len() % 64)
    }

    #[inline]
    fn get(&self, sid: &Sid) -> Option<u32> {
        let lengths = *self.name_lengths.get(usize::from(sid.namespace_code))?;
        if lengths & Self::length_bit(sid) == 0 {
            return None;
        }
        self.by_sid.get(sid).copied()
    }
}

/// Slot of [`BinaryIndexStore::predicate_subject_id`]'s memo before its
/// predicate is resolved.
const PREDICATE_SUBJECT_UNRESOLVED: u64 = u64::MAX;
/// Slot of a predicate whose IRI is no subject.
const PREDICATE_NOT_A_SUBJECT: u64 = u64::MAX - 1;

/// Index store — reads FLI3/FBR3/FHS1 artifacts via FIR6 root.
///
/// - Routing via `BranchManifest` (sidecar CIDs for history)
/// - Value decoding via `o_type` table
/// - Dict/arena infrastructure (same types, same loading)
pub struct BinaryIndexStore {
    /// Process-unique instance id (see [`NEXT_STORE_ID`]) — the identity of this
    /// store's frozen dictionary id-assignment, for the per-segment cache key.
    store_id: u64,
    /// Shared with the stores [`Self::without_graphs`] derives.
    dicts: Arc<DictionarySet>,
    /// Shared per graph with the stores [`Self::without_graphs`] derives.
    graph_indexes: HashMap<GraphId, Arc<GraphIndex>>,
    pool: Option<PoolIndex>,
    /// o_type table: full list (for iteration / serialization).
    o_type_table: Vec<OTypeTableEntry>,
    /// O(1) lookup: o_type value → index into o_type_table.
    o_type_index: HashMap<u16, usize>,
    cas: Option<Arc<dyn ContentStore>>,
    /// Cached at construction: whether `cas` carries a sync residency tier.
    ///
    /// This is a fixed property of the store — `cas` is assigned once in each
    /// constructor and never reassigned — but reading it went through
    /// `dyn ContentStore::miss_register`, a vtable call, at six sites and up
    /// to ~3 times per leaf open. Caching it also takes dyn dispatch out of
    /// the `residency`-enabled build, which is the build the api benches
    /// compile (see the dev-dependency note in `fluree-db-api/Cargo.toml`),
    /// narrowing the gap between what is measured and what ships.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    residency_mode: bool,
    leaflet_cache: Option<Arc<LeafletCache>>,
    /// Remote leaf metadata cache keyed by leaf CID.
    ///
    /// This avoids re-fetching the same header+directory ranges when repeated
    /// scans reopen the same remote leaf within a query/session.
    remote_leaf_metadata: RwLock<HashMap<ContentId, DecodedLeafDirV3>>,
    /// Remote leaf open counts keyed by leaf CID.
    ///
    /// Once a remote leaf is touched repeatedly, we promote it to the local
    /// disk cache so subsequent opens use `FullBlobLeafHandle`.
    remote_leaf_open_counts: RwLock<HashMap<ContentId, usize>>,
    remote_leaf_fetch: RemoteLeafFetch,
    max_t: i64,
    base_t: i64,
    language_tags: Vec<String>,
    lex_sorted_string_ids: bool,
    ordered_string_ids: u32,
    /// Decimal-encoding policy of the loaded root. Governs how query constants
    /// encode so they match stored rows (inline vs NumBig arena).
    decimal_encoding: fluree_db_core::DecimalEncoding,
    /// How the loaded root types its NumBig arena values. Governs the o_type
    /// a big-number constant or novelty fact encodes to, as
    /// `decimal_encoding` does for decimals.
    num_big_typing: fluree_db_core::NumBigTyping,
    /// Ledger-fixed split mode for canonical IRI encoding.
    /// Set from the snapshot's `ns_split_mode` via `set_ns_split_mode()`.
    ns_split_mode: NsSplitMode,
    /// Whether `set_ns_split_mode` was called. Debug-asserted on first encode.
    ns_split_mode_set: bool,
    /// Lazily-built persisted `p_id → Sid` table, shared by scan operators.
    /// Initialized on first query use — always after load-time `&mut`
    /// configuration (`set_ns_split_mode`, namespace augmentation), which
    /// cannot occur once the store is behind `Arc`.
    p_sid_table: std::sync::OnceLock<Arc<[Sid]>>,
    scan_hidden_p_ids: std::sync::OnceLock<Box<[u32]>>,
    /// Per persisted predicate, the subject id of its IRI, each resolved on
    /// its first use. See [`Self::predicate_subject_id`].
    pred_subject_ids: std::sync::OnceLock<Box<[std::sync::atomic::AtomicU64]>>,
    /// Persisted `Sid → p_id`, built on first use from `p_sid_table`. See
    /// [`Self::predicate_id_for_sid`].
    p_id_by_sid: std::sync::OnceLock<PredicateIdsBySid>,
    /// Conclusive per-`(graph, predicate)` decimal-only proofs. Index contents
    /// are immutable per store, so a proof holds for the store's lifetime.
    decimal_only_proofs: RwLock<HashMap<(GraphId, u32), bool>>,
    /// Per `(graph, predicate)` vector arena, its identity table, built on
    /// first use. The store owns it, so it lives and dies with the store's
    /// immutable arenas. See [`Self::vector_identity`].
    vector_identities: RwLock<HashMap<(GraphId, u32), IdentityCell>>,
    /// Identity tables this store has built.
    #[cfg(test)]
    identity_builds: std::sync::atomic::AtomicUsize,
    /// The predicates with list rows, built on first use. See
    /// [`Self::list_predicate_ids`].
    list_predicate_ids: std::sync::OnceLock<Arc<std::collections::HashSet<u32>>>,
    /// Per SPOT leaf, the subjects with list rows, sorted. See
    /// [`Self::subject_holds_lists`].
    leaf_list_subjects: RwLock<HashMap<ContentId, Arc<[u64]>>>,
    /// Per graph, its list census. See [`Self::list_census`].
    list_census: RwLock<HashMap<GraphId, Arc<HashMap<u32, ListCensus>>>>,
    /// The root's statistics store summaries, once a reader loads them for
    /// the per-graph stats; the next root's load reuses its segments.
    stats_view: std::sync::OnceLock<Arc<super::stats_store_view::StatsStoreView>>,
    /// The root's per-graph class tables, when its statistics store keeps
    /// them. See [`Self::class_table`].
    class_tables: super::class_tables::ClassTables,
    /// The root's value tables decoded to values, with the root they were
    /// decoded for. See [`Self::decoded_value_counts`].
    value_counts: std::sync::OnceLock<(ContentId, Option<Arc<ValueCountsByPredicate>>)>,
}

/// One predicate's compactly stored lists in a graph's index: the lists,
/// the members, and the lists the nested ones hold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ListCensus {
    pub lists: u64,
    pub members: u64,
    /// Inner lists: each begins at one leaf, which counts it in its
    /// `opens` ([`fluree_db_core::list_index::Leaf`]).
    pub inner: u64,
}

/// Lowercase the root's language tags, preserving position.
///
/// `lang_id` indexes this vec, so the mapping must stay 1:1 — case-variant
/// entries are kept as separate ids, not folded. Read-side compares
/// (`binary_scan`) normalize the query's tag, so a root written before tag
/// normalization would otherwise fail every tagged match against its own data.
fn normalize_root_lang_tags(tags: &[String]) -> Vec<String> {
    tags.iter()
        .map(|t| fluree_db_core::normalize_lang_tag(t).into_owned())
        .collect()
}

impl BinaryIndexStore {
    /// A field-complete store with no graphs, dictionaries, or leaves.
    ///
    /// Readers that scan through a [`crate::BinaryCursor`] need an
    /// `Arc<BinaryIndexStore>` even when the snapshot they are reading has no
    /// index root at all — a ledger that has been committed to but never
    /// indexed holds every row in the novelty overlay, and the cursor's
    /// overlay-only tail emits them once its (empty) leaf range is exhausted.
    /// Handing such a reader this store is what lets it run without a
    /// structural `Option` at every use site.
    ///
    /// The store resolves nothing on its own: callers are expected to supply a
    /// `DictNovelty` alongside it, and to seed the namespace table with
    /// [`Self::augment_namespace_codes`] from the snapshot's
    /// `shared_namespaces()` so ID→IRI resolution can complete.
    pub fn empty() -> Self {
        Self {
            store_id: NEXT_STORE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dicts: Arc::new(DictionarySet {
                predicates: PredicateDict::new(),
                predicate_reverse: HashMap::new(),
                graphs_reverse: HashMap::new(),
                subject_forward_packs: std::collections::BTreeMap::new(),
                subject_reverse_tree: None,
                string_forward_packs: ForwardPackReader::empty(),
                string_reverse_tree: None,
                term_dict: None,
                subject_count: 0,
                string_count: 0,
                namespace_codes: Arc::new(HashMap::new()),
                namespace_reverse: Arc::new(HashMap::new()),
                prefix_trie: Arc::new(PrefixTrie::new()),
                language_tags: LanguageTagDict::new(),
                dt_sids: Vec::new(),
            }),
            graph_indexes: HashMap::new(),
            pool: None,
            o_type_table: Vec::new(),
            o_type_index: HashMap::new(),
            #[cfg(any(target_arch = "wasm32", feature = "residency"))]
            residency_mode: false,
            cas: None,
            leaflet_cache: None,
            remote_leaf_metadata: RwLock::new(HashMap::new()),
            remote_leaf_open_counts: RwLock::new(HashMap::new()),
            remote_leaf_fetch: RemoteLeafFetch::from_env(),
            max_t: 0,
            base_t: 0,
            language_tags: Vec::new(),
            lex_sorted_string_ids: false,
            ordered_string_ids: 0,
            decimal_encoding: fluree_db_core::DecimalEncoding::ArenaOnly,
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
            ns_split_mode: NsSplitMode::default(),
            ns_split_mode_set: true,
            p_sid_table: std::sync::OnceLock::new(),
            scan_hidden_p_ids: std::sync::OnceLock::new(),
            pred_subject_ids: std::sync::OnceLock::new(),
            p_id_by_sid: std::sync::OnceLock::new(),
            decimal_only_proofs: RwLock::new(HashMap::new()),
            vector_identities: RwLock::new(HashMap::new()),
            #[cfg(test)]
            identity_builds: std::sync::atomic::AtomicUsize::new(0),
            list_predicate_ids: std::sync::OnceLock::new(),
            leaf_list_subjects: RwLock::new(HashMap::new()),
            list_census: RwLock::new(HashMap::new()),
            stats_view: std::sync::OnceLock::new(),
            class_tables: Default::default(),
            value_counts: std::sync::OnceLock::new(),
        }
    }

    /// Decode FIR6 bytes and load the store.
    pub async fn load_from_root_bytes(
        cs: Arc<dyn ContentStore>,
        bytes: &[u8],
        leaflet_cache: Option<Arc<LeafletCache>>,
    ) -> io::Result<Self> {
        let root = IndexRoot::decode(bytes)?;
        Self::load_from_root_v6(cs, &root, leaflet_cache).await
    }

    /// Load from a parsed IndexRoot.
    pub async fn load_from_root_v6(
        cs: Arc<dyn ContentStore>,
        root: &IndexRoot,
        leaflet_cache: Option<Arc<LeafletCache>>,
    ) -> io::Result<Self> {
        Self::load_from_root_v6_reusing(cs, root, leaflet_cache, None, None).await
    }

    /// [`Self::load_from_root_v6`] for a reload of the same ledger: every
    /// artifact `root` shares with `prev` by content id — forward pack
    /// handles, reverse dictionary readers and their leaf paths, named-graph
    /// branch manifests, the namespace tables — is carried over instead of
    /// being re-opened and re-decoded.
    ///
    /// An incremental index publish changes a handful of artifacts and keeps
    /// thousands, so loading from scratch on every publish spent most of its
    /// time re-stating and re-reading files it already had open. The reuse is
    /// keyed purely on content ids, so a mismatched or absent `prev` only
    /// costs the fresh load. The store id is still fresh: a publish can
    /// re-rank dictionary ids, and the overlay translation cache keys on it.
    ///
    /// A branch manifest or dictionary branch `written` holds (the build of
    /// `root` wrote it in this process) is taken from there, not storage.
    pub async fn load_from_root_v6_reusing(
        cs: Arc<dyn ContentStore>,
        root: &IndexRoot,
        leaflet_cache: Option<Arc<LeafletCache>>,
        prev: Option<&BinaryIndexStore>,
        written: Option<&WrittenObjects>,
    ) -> io::Result<Self> {
        // Boxed: a store load is rare and I/O-bound, and inlined, it nests
        // deep in the futures of the query and load paths that reach it.
        Box::pin(Self::load_root(cs, root, leaflet_cache, prev, written)).await
    }

    async fn load_root(
        cs: Arc<dyn ContentStore>,
        root: &IndexRoot,
        leaflet_cache: Option<Arc<LeafletCache>>,
        prev: Option<&BinaryIndexStore>,
        written: Option<&WrittenObjects>,
    ) -> io::Result<Self> {
        tracing::debug!("BinaryIndexStore::load_from_root_v6 starting");
        let phase = Instant::now();

        // ── Dict loading ──────────────────────────────────────────────────────────────
        let dicts = build_dictionary_set(
            Arc::clone(&cs),
            root,
            leaflet_cache.as_ref(),
            prev.map(|p| &*p.dicts),
            written,
        )
        .await?;

        let dicts_us = phase.elapsed().as_micros() as u64;
        let phase = Instant::now();

        // ── Per-graph specialty arenas ───────────────────────────────
        let mut per_graph_arenas =
            load_per_graph_arenas(Arc::clone(&cs), &root.graph_arenas, leaflet_cache.as_ref())
                .await?;

        let arenas_us = phase.elapsed().as_micros() as u64;
        let phase = Instant::now();

        // ── Graph index routing ────────────────────────────────────
        let mut graph_indexes: HashMap<GraphId, GraphIndex> = HashMap::new();

        // Default graph (g_id=0): inline leaf entries from root.
        for dgo in &root.default_graph_orders {
            let branch = BranchManifest {
                leaves: dgo.leaves.clone(),
            };
            let gi = graph_indexes.entry(0).or_insert_with(GraphIndex::empty);
            gi.orders.insert(dgo.order, Arc::new(branch));
        }

        // Branch manifests — each named graph's own and the pooled tree's —
        // from CAS, or from the previous store when the cid is unchanged.
        let mut pool_orders: HashMap<RunSortOrder, Arc<BranchManifest>> = HashMap::new();
        let mut pool_order_cids: HashMap<RunSortOrder, ContentId> = HashMap::new();
        for (tree, order, branch_cid) in root.branches() {
            let carried = match tree {
                BranchTree::Graph(g_id) => prev
                    .and_then(|p| p.graph_indexes.get(&g_id))
                    .filter(|gi| gi.order_cids.get(&order) == Some(branch_cid))
                    .and_then(|gi| gi.orders.get(&order)),
                BranchTree::Pool => prev
                    .and_then(|p| p.pool.as_ref())
                    .filter(|pi| pi.order_cids.get(&order) == Some(branch_cid))
                    .and_then(|pi| pi.orders.get(&order)),
            }
            .cloned();
            let branch = match carried {
                Some(branch) => branch,
                None => {
                    let branch_bytes = super::written::fetch(cs.as_ref(), written, branch_cid)
                        .await
                        .map_err(storage_io_error)?;
                    Arc::new(read_branch_from_bytes(&branch_bytes)?)
                }
            };
            match tree {
                BranchTree::Graph(g_id) => {
                    let gi = graph_indexes.entry(g_id).or_insert_with(GraphIndex::empty);
                    gi.orders.insert(order, branch);
                    gi.order_cids.insert(order, branch_cid.clone());
                }
                BranchTree::Pool => {
                    pool_orders.insert(order, branch);
                    pool_order_cids.insert(order, branch_cid.clone());
                }
            }
        }

        let mut pool_deltas = HashMap::new();
        let deltas_started = Instant::now();
        // Orders whose runs need fetching: (order, run cids, runs already
        // decoded, their events).
        let mut pending: Vec<(
            RunSortOrder,
            Vec<ContentId>,
            usize,
            Vec<crate::read::types::OverlayOp>,
        )> = Vec::new();
        for (order, runs) in root.pool.iter().flat_map(|p| &p.deltas) {
            if runs.is_empty() {
                continue;
            }
            let cids: Vec<ContentId> = runs.iter().map(|r| r.cid.clone()).collect();
            // A build appends runs, so the previous store's merged events
            // usually cover a prefix of them.
            let carried = prev
                .and_then(|p| p.pool.as_ref())
                .and_then(|pi| pi.deltas.get(order))
                .filter(|(prev_cids, _)| cids.starts_with(prev_cids));
            match carried {
                Some((prev_cids, events)) if prev_cids.len() == cids.len() => {
                    pool_deltas.insert(*order, (cids, Arc::clone(events)));
                }
                Some((prev_cids, events)) => {
                    pending.push((*order, cids, prev_cids.len(), events.to_vec()));
                }
                None => pending.push((*order, cids, 0, Vec::new())),
            }
        }
        // Every order's missing runs at once.
        let fetches: Vec<(usize, ContentId)> = pending
            .iter()
            .enumerate()
            .flat_map(|(i, (_, cids, done, _))| cids[*done..].iter().map(move |c| (i, c.clone())))
            .collect();
        let runs_fetched = fetches.len();
        let fetched: Vec<(usize, Vec<crate::read::types::OverlayOp>)> = {
            use futures::stream::{StreamExt, TryStreamExt};
            let cs = &cs;
            futures::stream::iter(fetches)
                .map(|(i, cid)| async move {
                    let bytes = cs.get(&cid).await.map_err(storage_io_error)?;
                    Ok::<_, io::Error>((i, crate::format::pool_delta::decode_delta_run(&bytes)?.1))
                })
                .buffered(crate::format::pool_delta::RUN_FETCH_WIDTH)
                .try_collect()
                .await?
        };
        for (i, events) in fetched {
            pending[i].3.extend(events);
        }
        for (order, cids, _, mut events) in pending {
            crate::read::types::sort_overlay_ops_stable(&mut events, order);
            pool_deltas.insert(order, (cids, Arc::from(events)));
        }
        if !pool_deltas.is_empty() {
            tracing::debug!(
                orders = pool_deltas.len(),
                runs = pool_deltas
                    .values()
                    .map(|(cids, _)| cids.len())
                    .sum::<usize>(),
                runs_fetched,
                events = pool_deltas.values().map(|(_, e)| e.len()).sum::<usize>(),
                elapsed_ms = deltas_started.elapsed().as_millis() as u64,
                "pool deltas loaded"
            );
        }

        let mut pool = root.pool.as_ref().map(|routing| {
            let graphs: Vec<GraphId> = routing.graph_ids().collect();
            let mut member = vec![false; graphs.last().map_or(0, |&g| g as usize + 1)];
            for &g in &graphs {
                member[g as usize] = true;
            }
            PoolIndex {
                member,
                graphs,
                unindexed: 0,
                orders: pool_orders,
                order_cids: pool_order_cids,
                deltas: pool_deltas,
            }
        });

        // Inject per-graph arenas into graph indexes.
        for (g_id, arenas) in per_graph_arenas.drain() {
            let gi = graph_indexes.entry(g_id).or_insert_with(GraphIndex::empty);
            gi.numbig = arenas.numbig;
            gi.vectors = arenas.vectors;
            gi.spatial = arenas.spatial;
            gi.fulltext = arenas.fulltext;
        }

        if let Some(pool) = pool.as_mut() {
            pool.unindexed = pool
                .graphs
                .iter()
                .filter(|g| !graph_indexes.contains_key(g))
                .count();
        }

        let leaf_count: usize = graph_indexes
            .values()
            .flat_map(|gi| gi.orders.values())
            .map(|b| b.leaves.len())
            .sum();
        tracing::debug!(
            target: "fluree::write_path",
            graphs = graph_indexes.len(),
            leaves = leaf_count,
            dicts_us,
            arenas_us,
            graphs_us = phase.elapsed().as_micros() as u64,
            "store load phases"
        );

        let o_type_table = root.o_type_table.clone();
        let o_type_index: HashMap<u16, usize> = o_type_table
            .iter()
            .enumerate()
            .map(|(i, e)| (e.o_type, i))
            .collect();

        Ok(Self {
            store_id: NEXT_STORE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dicts: Arc::new(dicts),
            graph_indexes: graph_indexes
                .into_iter()
                .map(|(g_id, gi)| (g_id, Arc::new(gi)))
                .collect(),
            pool,
            o_type_table,
            o_type_index,
            #[cfg(any(target_arch = "wasm32", feature = "residency"))]
            residency_mode: cs.miss_register().is_some(),
            cas: Some(cs),
            leaflet_cache,
            remote_leaf_metadata: RwLock::new(HashMap::new()),
            remote_leaf_open_counts: RwLock::new(HashMap::new()),
            remote_leaf_fetch: RemoteLeafFetch::from_env(),
            max_t: root.index_t,
            base_t: root.base_t,
            language_tags: normalize_root_lang_tags(&root.language_tags),
            lex_sorted_string_ids: root.lex_sorted_string_ids,
            ordered_string_ids: root.ordered_string_ids(),
            decimal_encoding: root.decimal_encoding(),
            num_big_typing: root.num_big_typing,
            ns_split_mode: root.ns_split_mode,
            ns_split_mode_set: true,
            p_sid_table: std::sync::OnceLock::new(),
            scan_hidden_p_ids: std::sync::OnceLock::new(),
            pred_subject_ids: std::sync::OnceLock::new(),
            p_id_by_sid: std::sync::OnceLock::new(),
            decimal_only_proofs: RwLock::new(HashMap::new()),
            vector_identities: RwLock::new(HashMap::new()),
            #[cfg(test)]
            identity_builds: std::sync::atomic::AtomicUsize::new(0),
            list_predicate_ids: std::sync::OnceLock::new(),
            leaf_list_subjects: RwLock::new(HashMap::new()),
            list_census: RwLock::new(HashMap::new()),
            stats_view: std::sync::OnceLock::new(),
            class_tables: super::class_tables::ClassTables::reusing(
                root.class_store.clone(),
                prev.map(|p| &p.class_tables),
            ),
            value_counts: std::sync::OnceLock::new(),
        })
    }

    /// The value tables of `root`, decoded by `decode` once for this store:
    /// a store is one root, so each root decodes once however many ledgers
    /// the process serves. A store asked for another root decodes without
    /// keeping the result.
    pub fn decoded_value_counts(
        &self,
        root: &ContentId,
        decode: impl FnOnce() -> Option<Arc<ValueCountsByPredicate>>,
    ) -> Option<Arc<ValueCountsByPredicate>> {
        let mut decode = Some(decode);
        // The decode reads the string dictionary, whose cold packs load
        // remotely: a caller waiting on another's decode parks outside the
        // worker, as `PackHandle::ensure_loaded` does (see
        // `in_blocking_region`). The peek keeps a decoded root off it.
        let (cached_root, counts) = match self.value_counts.get() {
            Some(held) => held,
            None => in_blocking_region(|| {
                self.value_counts
                    .get_or_init(|| (root.clone(), (decode.take().expect("decoded once"))()))
            }),
        };
        if cached_root == root {
            return counts.clone();
        }
        decode.and_then(|decode| decode())
    }

    // ── Public accessors ───────────────────────────────────────────

    /// Process-unique store-instance id (see [`NEXT_STORE_ID`]). Identifies the
    /// frozen dictionary id-assignment; stable across commits, changes on every
    /// from-scratch store rebuild.
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    /// The dictionaries, to write in a test's hand-built store.
    #[cfg(test)]
    fn dicts_mut(&mut self) -> &mut DictionarySet {
        Arc::get_mut(&mut self.dicts).expect("a test store does not share its dictionaries")
    }

    /// The per-graph property stats of this store's root, read from its
    /// statistics store `refs`. The summaries stay with this store, so
    /// loading the next root's through it as `prev` decodes only the hot
    /// object and the segments compaction rewrote.
    pub async fn graph_stats(
        &self,
        refs: &crate::StatsStoreRefs,
        prev: Option<&BinaryIndexStore>,
        written: Option<&WrittenObjects>,
    ) -> io::Result<Vec<fluree_db_core::index_stats::GraphStatsEntry>> {
        use super::stats_store_view::StatsStoreView;
        if let Some(view) = self.stats_view.get() {
            return Ok(view.graph_stats());
        }
        let cs = self
            .cas
            .as_deref()
            .ok_or_else(|| io::Error::other("statistics store read needs a content store"))?;
        let started = Instant::now();
        let (view, load) = StatsStoreView::load(
            cs,
            refs,
            prev.and_then(|p| p.stats_view.get()).map(|v| &**v),
            written,
        )
        .await?;
        let graphs = view.graph_stats();
        tracing::debug!(
            objects_read = load.objects_read,
            bytes_read = load.bytes_read,
            segments_reused = load.segments_reused,
            graphs = graphs.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "per-graph stats read from the statistics store"
        );
        let _ = self.stats_view.set(Arc::new(view));
        Ok(graphs)
    }

    /// Graph `g_id`'s class table when this store's root keeps the
    /// per-graph tables in its statistics store and the table has been read
    /// under the predicate keys `keys` ([`Self::load_class_tables`]); `None`
    /// when it is unknown here.
    pub fn class_table(
        &self,
        g_id: GraphId,
        keys: &HashMap<fluree_db_core::Sid, fluree_db_core::Sid>,
    ) -> Option<fluree_db_core::index_stats::SharedList<fluree_db_core::index_stats::ClassStatEntry>>
    {
        self.class_tables.cached(g_id, keys)
    }

    /// Where a snapshot of this store's root finds the class tables read
    /// from its statistics store (`LedgerSnapshot::set_class_table_source`):
    /// this store's, sharing what it reads. `None` when the root keeps them
    /// inline.
    pub fn class_table_source(
        &self,
    ) -> Option<Arc<dyn fluree_db_core::index_stats::ClassTableSource>> {
        let cs = self.cas.as_ref().filter(|_| self.class_tables.in_store())?;
        Some(Arc::new(super::class_tables::StoredClassTables::new(
            self.class_tables.clone(),
            Arc::clone(cs),
        )))
    }

    /// This store's class tables: what it has read of its root's class
    /// family.
    pub fn class_tables(&self) -> &super::class_tables::ClassTables {
        &self.class_tables
    }

    /// Whether this store's root keeps its per-graph class tables in its
    /// statistics store.
    pub fn class_tables_in_store(&self) -> bool {
        self.class_tables.in_store()
    }

    /// Read the class tables of `g_ids` from the statistics store, unless
    /// already read, keying each predicate `keys` names by the Sid it maps
    /// to (the snapshot's `stats_predicate_keys`).
    pub async fn load_class_tables(
        &self,
        g_ids: &[GraphId],
        keys: &HashMap<fluree_db_core::Sid, fluree_db_core::Sid>,
        written: Option<&WrittenObjects>,
    ) -> io::Result<()> {
        if !self.class_tables.in_store() {
            return Ok(());
        }
        let cs = self
            .cas
            .as_deref()
            .ok_or_else(|| io::Error::other("class table read needs a content store"))?;
        let started = Instant::now();
        let load = self.class_tables.load(cs, written, g_ids, keys).await?;
        if load.objects_read > 0 {
            tracing::debug!(
                objects_read = load.objects_read,
                bytes_read = load.bytes_read,
                graphs = load.graphs,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "class tables read from the statistics store"
            );
        }
        Ok(())
    }

    pub fn max_t(&self) -> i64 {
        self.max_t
    }

    pub fn base_t(&self) -> i64 {
        self.base_t
    }

    /// Set the ledger's split mode for canonical IRI encoding.
    ///
    /// Called after loading to sync with the snapshot's `ns_split_mode`.
    pub fn set_remote_leaf_fetch(&mut self, policy: RemoteLeafFetch) {
        self.remote_leaf_fetch = policy;
    }

    pub fn set_ns_split_mode(&mut self, mode: NsSplitMode) {
        self.ns_split_mode = mode;
        self.ns_split_mode_set = true;
    }

    /// True if `StringId` / `LEX_ID` ordering is lexicographic by UTF-8 bytes.
    #[inline]
    pub fn lex_sorted_string_ids(&self) -> bool {
        self.lex_sorted_string_ids
    }

    /// String ids below this are in the UTF-8 byte order of their strings.
    /// A string written since those were assigned has an id at or past it,
    /// in the index or in novelty, and orders by its text alone.
    #[inline]
    pub fn ordered_string_ids(&self) -> u32 {
        self.ordered_string_ids
    }

    /// This store less what it holds of `g_ids`: their branches, leaves,
    /// arenas and pooled-tree membership. Everything else — the
    /// dictionaries, the other graphs, the pooled tree itself, the leaf
    /// caches — is shared, so this costs a map clone, not a load.
    ///
    /// For a ledger that dropped those graphs after this store's `max_t`:
    /// the index still holds their facts from before the drop, which no read
    /// may return. Without an index of its own, a graph reads from novelty
    /// alone, exactly as one created since the last index build does — so
    /// every reader, scans, fast paths and arenas alike, sees what the drop
    /// left without knowing about drops.
    ///
    /// The derived store gets its own id: a cache keyed by store id may hold
    /// what this store read of the removed graphs.
    pub fn without_graphs(&self, g_ids: &[GraphId]) -> Self {
        // Short slices scan cheaply, so keep those allocation-free. Large
        // drops must not scan the list for every indexed or pooled graph
        // (quadratic for DROP ALL); amortize the set over a large store too.
        const LINEAR_DROP_LIMIT: usize = 512;
        let stored = self.graph_indexes.len() + self.pool.as_ref().map_or(0, |p| p.graphs.len());
        let dropped: Option<std::collections::HashSet<GraphId>> = (g_ids.len() > LINEAR_DROP_LIMIT
            && stored > LINEAR_DROP_LIMIT)
            .then(|| g_ids.iter().copied().collect());
        let is_dropped = |g_id: &GraphId| {
            dropped
                .as_ref()
                .map_or_else(|| g_ids.contains(g_id), |ids| ids.contains(g_id))
        };
        let graph_indexes: HashMap<GraphId, Arc<GraphIndex>> = self
            .graph_indexes
            .iter()
            .filter(|(g_id, _)| !is_dropped(g_id))
            .map(|(g_id, gi)| (*g_id, Arc::clone(gi)))
            .collect();
        let pool = self.pool.as_ref().map(|pool| {
            let mut member = pool.member.clone();
            for &g_id in g_ids {
                if let Some(slot) = member.get_mut(g_id as usize) {
                    *slot = false;
                }
            }
            let graphs: Vec<GraphId> = pool
                .graphs
                .iter()
                .copied()
                .filter(|g_id| !is_dropped(g_id))
                .collect();
            let unindexed = graphs
                .iter()
                .filter(|g| !graph_indexes.contains_key(g))
                .count();
            PoolIndex {
                member,
                graphs,
                unindexed,
                orders: pool.orders.clone(),
                order_cids: pool.order_cids.clone(),
                deltas: pool.deltas.clone(),
            }
        });
        Self {
            store_id: NEXT_STORE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dicts: Arc::clone(&self.dicts),
            graph_indexes,
            pool,
            o_type_table: self.o_type_table.clone(),
            o_type_index: self.o_type_index.clone(),
            #[cfg(any(target_arch = "wasm32", feature = "residency"))]
            residency_mode: self.residency_mode,
            cas: self.cas.clone(),
            leaflet_cache: self.leaflet_cache.clone(),
            remote_leaf_metadata: RwLock::new(HashMap::new()),
            remote_leaf_open_counts: RwLock::new(HashMap::new()),
            remote_leaf_fetch: self.remote_leaf_fetch,
            max_t: self.max_t,
            base_t: self.base_t,
            language_tags: self.language_tags.clone(),
            lex_sorted_string_ids: self.lex_sorted_string_ids,
            ordered_string_ids: self.ordered_string_ids,
            decimal_encoding: self.decimal_encoding,
            num_big_typing: self.num_big_typing,
            ns_split_mode: self.ns_split_mode,
            ns_split_mode_set: self.ns_split_mode_set,
            p_sid_table: std::sync::OnceLock::new(),
            scan_hidden_p_ids: std::sync::OnceLock::new(),
            pred_subject_ids: std::sync::OnceLock::new(),
            p_id_by_sid: std::sync::OnceLock::new(),
            decimal_only_proofs: RwLock::new(HashMap::new()),
            vector_identities: RwLock::new(HashMap::new()),
            #[cfg(test)]
            identity_builds: std::sync::atomic::AtomicUsize::new(0),
            list_predicate_ids: std::sync::OnceLock::new(),
            leaf_list_subjects: RwLock::new(HashMap::new()),
            list_census: RwLock::new(HashMap::new()),
            stats_view: self.stats_view.clone(),
            class_tables: self.class_tables.without(g_ids),
            // Decoded from the snapshot's stats, which a drop changes.
            value_counts: std::sync::OnceLock::new(),
        }
    }

    /// Whether this store holds an index for `g_id`: branches or arenas of
    /// its own, or rows in the pooled tree.
    pub fn has_graph_index(&self, g_id: GraphId) -> bool {
        self.graph_indexes.contains_key(&g_id) || self.is_pooled(g_id)
    }

    /// The loaded root's decimal-encoding policy. Query constants must encode
    /// under this policy so they match stored `(o_type, o_key)` rows.
    #[inline]
    pub fn decimal_encoding(&self) -> fluree_db_core::DecimalEncoding {
        self.decimal_encoding
    }

    /// How the loaded root types its NumBig arena values. A big-number
    /// constant or novelty fact must take the o_type this names to match
    /// stored rows, and a scan over every NumBig row reads
    /// [`NumBigTyping::o_types`](fluree_db_core::NumBigTyping::o_types).
    #[inline]
    pub fn num_big_typing(&self) -> fluree_db_core::NumBigTyping {
        self.num_big_typing
    }

    /// Whether `g_id` lives in the pooled tree. A pooled graph has no tree of
    /// its own: [`Self::dedicated_branch`] returns `None` for it, and readers
    /// scan [`Self::pool_branch`] filtered to the graph instead.
    #[inline]
    pub fn is_pooled(&self, g_id: GraphId) -> bool {
        self.pool.as_ref().is_some_and(|p| p.contains(g_id))
    }

    /// Graphs held by the pooled tree, sorted.
    pub fn pooled_graph_ids(&self) -> &[GraphId] {
        self.pool.as_ref().map_or(&[], |p| p.graphs.as_slice())
    }

    /// The pooled tree's branch for a pooled order.
    pub fn pool_branch(&self, order: RunSortOrder) -> Option<&Arc<BranchManifest>> {
        self.pool.as_ref().and_then(|p| p.orders.get(&order))
    }

    /// The events a pooled secondary order holds beyond its branch, sorted by
    /// its key, which every cursor over that branch merges in (see
    /// [`crate::format::pool_delta`]).
    pub fn pool_delta(&self, order: RunSortOrder) -> Option<&Arc<[crate::read::types::OverlayOp]>> {
        self.pool
            .as_ref()
            .and_then(|p| p.deltas.get(&order))
            .map(|(_, events)| events)
    }

    /// The tree a scan of one graph in `order` reads: the graph's own branch,
    /// or — for a pooled graph — the pooled tree in the corresponding pooled
    /// order, with the graph to filter rows on.
    ///
    /// A pooled scan reads GSPO for SPOT and PSOT (one graph's rows are
    /// contiguous there, and with the graph fixed they come back in SPOT
    /// order, which for a fixed predicate is PSOT's), and POST/OPST with the
    /// graph last (value lookups are selective across graphs). In every case
    /// the rows of the one graph arrive in `order`'s sequence.
    pub fn graph_tree(&self, g_id: GraphId, order: RunSortOrder) -> Option<GraphTree> {
        if self.is_pooled(g_id) {
            let pooled = Self::pooled_order_for(order);
            return self.pool_branch(pooled).map(|branch| GraphTree {
                branch: Arc::clone(branch),
                order: pooled,
                g_filter: Some(g_id),
            });
        }
        self.dedicated_branch(g_id, order).map(|branch| GraphTree {
            branch: Arc::clone(branch),
            order,
            g_filter: None,
        })
    }

    /// The pooled order a single-graph scan in `order` reads (see
    /// [`Self::graph_tree`]).
    #[inline]
    pub fn pooled_order_for(order: RunSortOrder) -> RunSortOrder {
        match order.base() {
            RunSortOrder::Spot | RunSortOrder::Psot => RunSortOrder::Gspo,
            base => base.pooled(),
        }
    }

    /// The branch manifest of a graph's own tree for `order` (the default
    /// graph's included). `None` for a pooled graph: a reader that can scan
    /// one reads [`Self::graph_tree`] instead, and paths that read a
    /// graph's leaf metadata whole (the fast paths) decline it.
    pub fn dedicated_branch(
        &self,
        g_id: GraphId,
        order: RunSortOrder,
    ) -> Option<&Arc<BranchManifest>> {
        self.graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.orders.get(&order))
    }

    pub fn leaflet_cache(&self) -> Option<&Arc<LeafletCache>> {
        self.leaflet_cache.as_ref()
    }

    /// `(shared, total)` forward-pack handles this store has in common with
    /// `other` — the number of packs a reload carried over rather than
    /// reopened. Diagnostic for the index publish path.
    pub fn forward_packs_shared_with(&self, other: &BinaryIndexStore) -> (usize, usize) {
        let mut shared = self
            .dicts
            .string_forward_packs
            .packs_shared_with(&other.dicts.string_forward_packs);
        let mut total = self.dicts.string_forward_packs.pack_count();
        for (ns_code, reader) in &self.dicts.subject_forward_packs {
            total += reader.pack_count();
            if let Some(o) = other.dicts.subject_forward_packs.get(ns_code) {
                shared += reader.packs_shared_with(o);
            }
        }
        (shared, total)
    }

    /// Whether this store's namespace tables are the same allocation as
    /// `other`'s (carried over by a reload with an unchanged namespace table).
    pub fn shares_namespace_tables_with(&self, other: &BinaryIndexStore) -> bool {
        Arc::ptr_eq(&self.dicts.namespace_codes, &other.dicts.namespace_codes)
            && Arc::ptr_eq(&self.dicts.prefix_trie, &other.dicts.prefix_trie)
    }

    /// Best-effort concurrent prewarm of the leaves a `[min_key, max_key]`
    /// scan over `order` will touch. Routes via the same `BranchManifest` +
    /// comparator the read path uses, so the warmed leaves are exactly those the
    /// scan reads. Warms the store's local tier ([`ContentStore::prefetch`],
    /// which a local store ignores) — results are byte-identical. Bounded by
    /// the shared `budget`; per-leaf failures are logged and ignored — the
    /// scan fetches them the old way.
    pub async fn prefetch_leaves_for_range(
        &self,
        g_id: GraphId,
        order: RunSortOrder,
        min_key: &crate::format::run_record_v2::RunRecordV2,
        max_key: &crate::format::run_record_v2::RunRecordV2,
        budget: &Arc<tokio::sync::Semaphore>,
    ) {
        use crate::format::run_record_v2::cmp_v2_for_order;

        let Some(cs) = self.cas.as_ref() else {
            return;
        };
        let Some(branch) = self.dedicated_branch(g_id, order) else {
            return;
        };

        let cmp = cmp_v2_for_order(order);
        let range = branch.find_leaves_in_range(min_key, max_key, cmp);
        let targets = branch.leaves[range]
            .iter()
            .map(|entry| entry.leaf_cid.clone());
        let warmed = prefetch_all(cs, targets, budget, "range leaf").await;
        tracing::debug!(
            g_id,
            ?order,
            leaves = warmed,
            "leaf range prefetch complete"
        );
    }

    /// Residency mode: the reverse-dict leaves that overlay translation of
    /// the given novelty entries will touch and that are not yet resident,
    /// for [`Self::prefetch_wants`] to fetch in one concurrent round at load
    /// time.
    ///
    /// Query-time overlay translation resolves every novelty subject and
    /// string against the persisted reverse trees through SYNC lookups
    /// (`find_subject_id_by_parts` / `find_string_id`); without this
    /// prewarm, each distinct cold reverse-tree leaf costs a retry round on
    /// a residency-mode peer. Routing mirrors the lookups exactly
    /// (`touched_leaf_addresses` over the same key encodings).
    ///
    /// Sync and apart from the fetch, so the callers' iterator types stay
    /// out of the fetch future, which sits on the ledger-load path.
    ///
    /// Empty outside residency mode.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    pub fn novelty_reverse_wants<'a>(
        &self,
        subjects: impl Iterator<Item = (u16, &'a str)>,
        strings: impl Iterator<Item = &'a str>,
    ) -> Vec<super::need_fetch::Want> {
        use super::need_fetch::{FetchKind, Want};

        if !self.residency_mode() {
            return Vec::new();
        }
        let Some(cs) = self.cas.as_ref() else {
            return Vec::new();
        };

        let mut seen: std::collections::HashSet<ContentId> = std::collections::HashSet::new();
        let mut wants: Vec<Want> = Vec::new();
        if let Some(tree) = self.dicts.subject_reverse_tree.as_ref() {
            let keys: Vec<Vec<u8>> = subjects
                .map(|(ns_code, suffix)| {
                    crate::dict::reverse_leaf::subject_reverse_key(ns_code, suffix.as_bytes())
                })
                .collect();
            for address in tree.touched_leaf_addresses(keys.iter().map(Vec::as_slice)) {
                if let Some(cid) = tree.leaf_cid(address) {
                    if !super::need_fetch::is_resident(cs.as_ref(), cid) && seen.insert(cid.clone())
                    {
                        wants.push(Want {
                            cid: cid.clone(),
                            kind: FetchKind::DictLeaf,
                        });
                    }
                }
            }
        }
        if let Some(tree) = self.dicts.string_reverse_tree.as_ref() {
            // The tree keys the values by its own scheme.
            let keys: Vec<&[u8]> = strings.map(str::as_bytes).collect();
            for address in tree.touched_leaf_addresses(keys.iter().copied()) {
                if let Some(cid) = tree.leaf_cid(address) {
                    if !super::need_fetch::is_resident(cs.as_ref(), cid) && seen.insert(cid.clone())
                    {
                        wants.push(Want {
                            cid: cid.clone(),
                            kind: FetchKind::DictLeaf,
                        });
                    }
                }
            }
        }
        wants
    }

    /// Residency mode: fetch [`Self::novelty_reverse_wants`] into the
    /// resident tier, `width` at a time, through the store's fetch-pins
    /// contract ([`super::need_fetch::fetch_wants`]) — no filesystem
    /// involvement, so it is wasm-safe. Best-effort: failures are logged by
    /// the caller via the returned outcome; lookups fall back to the retry
    /// loop.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    pub async fn prefetch_wants(
        &self,
        wants: Vec<super::need_fetch::Want>,
        width: usize,
    ) -> super::need_fetch::FetchOutcome {
        match self.cas.as_ref() {
            Some(cs) if !wants.is_empty() => {
                super::need_fetch::fetch_wants(cs.as_ref(), wants, width).await
            }
            _ => super::need_fetch::FetchOutcome {
                wanted: 0,
                newly_resident: 0,
                failures: Vec::new(),
            },
        }
    }

    /// Best-effort concurrent prewarm of the subject reverse-tree leaves a batch
    /// of `(ns_code, suffix)` reverse lookups will touch. Encodes keys exactly as
    /// [`Self::find_subject_id_by_parts`] does (`subject_reverse_key` over the same
    /// `subject_reverse_tree`), so the warmed leaves are precisely those a
    /// subsequent serial `reverse_lookup` reads. Warms the store's local tier
    /// ([`ContentStore::prefetch`]) — lookup results are byte-identical.
    /// Bounded by the shared `budget`; per-leaf failures are logged and
    /// ignored — the serial lookup fetches them the old way.
    pub async fn prefetch_subject_reverse_leaves(
        &self,
        parts: &[(u16, String)],
        budget: &Arc<tokio::sync::Semaphore>,
    ) {
        let Some(cs) = self.cas.as_ref() else {
            return;
        };
        let Some(tree) = self.dicts.subject_reverse_tree.as_ref() else {
            return;
        };
        let keys: Vec<Vec<u8>> = parts
            .iter()
            .map(|(ns_code, suffix)| {
                crate::dict::reverse_leaf::subject_reverse_key(*ns_code, suffix.as_bytes())
            })
            .collect();
        let targets: Vec<ContentId> = tree
            .touched_leaf_addresses(keys.iter().map(Vec::as_slice))
            .into_iter()
            .filter_map(|address| tree.leaf_cid(address).cloned())
            .collect();
        let warmed = prefetch_all(cs, targets, budget, "subject reverse leaf").await;
        tracing::debug!(leaves = warmed, "subject reverse leaf prefetch complete");
    }

    fn note_remote_leaf_open(&self, leaf_cid: &ContentId) -> usize {
        let mut counts = self.remote_leaf_open_counts.write();
        let count = counts.entry(leaf_cid.clone()).or_insert(0);
        *count += 1;
        *count
    }

    /// Whole leaf bytes: the shared mapping or the store's own bytes when the
    /// leaf is on this machine, else fetched. Point-lookup scan lanes read
    /// whole leaves through this; a local leaf is mapped once and shared
    /// through the [`LeafletCache`] rather than read per call.
    pub fn get_leaf_bytes_shared(&self, leaf_cid: &ContentId) -> io::Result<ContentBytes> {
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.residency_mode() {
            return self.resident_leaf_bytes(leaf_cid, super::need_fetch::FetchKind::IndexLeaf);
        }
        self.get_leaf_bytes_shared_native(leaf_cid)
    }

    /// True when the content store carries a sync residency tier (it exposes
    /// a miss register): sync reads are then served exclusively from
    /// `get_local` + `NeedFetch` misses, never the filesystem or bridge
    /// tiers. Always true for browser stores; native stores opt in (tests)
    /// by exposing a register.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    pub(crate) fn residency_mode(&self) -> bool {
        self.residency_mode
    }

    /// The CAS content store backing this index, when one is configured.
    /// Residency retry frames use it to drain the miss register and fetch
    /// wants; see [`super::need_fetch::RetryBudget`].
    pub fn content_store(&self) -> Option<&Arc<dyn ContentStore>> {
        self.cas.as_ref()
    }

    /// Residency tier: serve `cid` from the content store's `get_local` or
    /// surface a typed [`super::need_fetch::NeedFetch`] miss (recorded in the
    /// store's miss register) for an async caller to fetch and retry. No
    /// I/O, no blocking.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn resident_leaf_bytes(
        &self,
        cid: &ContentId,
        kind: super::need_fetch::FetchKind,
    ) -> io::Result<ContentBytes> {
        let cs = self
            .cas
            .as_ref()
            .ok_or_else(|| io::Error::other("no content store"))?;
        super::need_fetch::resident_or_need_fetch(cs.as_ref(), cid, kind)
    }

    fn get_leaf_bytes_shared_native(&self, leaf_cid: &ContentId) -> io::Result<ContentBytes> {
        let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());
        if let Some(cs) = self.cas.as_ref() {
            if let Some(bytes) = self.local_leaf_bytes(cs, leaf_cid, leaf_id)? {
                return Ok(bytes);
            }
        }
        self.fetch_whole_leaf(leaf_cid, leaf_id)
    }

    /// A leaf's bytes when they are on this machine: the shared cache entry
    /// or the store's local tier (for a remote store, its disk cache). `None`
    /// means the leaf has to be fetched.
    ///
    /// Bytes the store already shares (memory storage) are returned as they
    /// are; caching them again would charge the budget for memory the store
    /// holds anyway. Mapped and heap bytes enter the cache, so a local leaf is
    /// opened and mapped once rather than per read. The lookup runs outside
    /// the cache's single-flight loader: nothing here fetches over the
    /// sync→async bridge, and the loader's `block_in_place` would otherwise
    /// be paid on every open of a leaf the cache never holds. The exception
    /// is a store whose local reads decrypt: there the loader runs the read
    /// once per leaf, off the async worker, however many cursors open it.
    fn local_leaf_bytes(
        &self,
        cs: &Arc<dyn ContentStore>,
        leaf_cid: &ContentId,
        leaf_id: u128,
    ) -> io::Result<Option<ContentBytes>> {
        if let Some(cache) = &self.leaflet_cache {
            if cs.costly_local_reads() {
                return cache.try_get_or_load_leaf_bytes(leaf_id, || {
                    cs.get_local(leaf_cid).map_err(storage_io_error)
                });
            }
            if let Some(bytes) = cache.get_leaf_bytes(leaf_id) {
                return Ok(Some(bytes));
            }
        }
        let Some(bytes) = cs.get_local(leaf_cid).map_err(storage_io_error)? else {
            return Ok(None);
        };
        if matches!(bytes, ContentBytes::Shared(_)) {
            return Ok(Some(bytes));
        }
        Ok(Some(match &self.leaflet_cache {
            Some(cache) => cache.get_or_insert_leaf_bytes(leaf_id, bytes),
            None => bytes,
        }))
    }

    pub fn get_leaf_bytes_sync(&self, leaf_cid: &ContentId) -> io::Result<ContentBytes> {
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.residency_mode() {
            return self.resident_leaf_bytes(leaf_cid, super::need_fetch::FetchKind::IndexLeaf);
        }
        self.get_leaf_bytes_sync_native(leaf_cid)
    }

    fn get_leaf_bytes_sync_native(&self, leaf_cid: &ContentId) -> io::Result<ContentBytes> {
        let cs = self
            .cas
            .as_ref()
            .ok_or_else(|| io::Error::other("no content store"))?;
        if let Some(bytes) = cs.get_local(leaf_cid).map_err(storage_io_error)? {
            return Ok(bytes);
        }
        // Fetch over the sync→async bridge without deadlocking current-thread
        // runtimes.
        let cs = Arc::clone(cs);
        let cid = leaf_cid.clone();
        let timeout = cas_sync_timeout();
        run_sync_on_runtime(async move {
            let fut = cs.get(&cid);
            if let Some(dur) = timeout {
                tokio::time::timeout(dur, fut)
                    .await
                    .map_err(|_| {
                        io::Error::other(format!(
                            "CAS fetch timed out after {}ms (cid={})",
                            dur.as_millis(),
                            cid
                        ))
                    })?
                    .map_err(|e| io::Error::other(format!("CAS fetch failed: {e}")))
            } else {
                fut.await
                    .map_err(|e| io::Error::other(format!("CAS fetch failed: {e}")))
            }
        })
    }

    /// Fetch a remote leaf whole and keep it in the cache, so later opens
    /// neither fetch nor range-read it. Whatever backs the fetched bytes,
    /// the store does not serve them locally, so the cache is what holds
    /// them.
    fn fetch_whole_leaf(&self, leaf_cid: &ContentId, leaf_id: u128) -> io::Result<ContentBytes> {
        let bytes = self.get_leaf_bytes_sync(leaf_cid)?;
        Ok(match &self.leaflet_cache {
            Some(cache) => cache.get_or_insert_leaf_bytes(leaf_id, bytes),
            None => bytes,
        })
    }

    // ── LeafHandle-based access ──────────────────────────────────────

    /// Open a leaf for reading, choosing the optimal access strategy.
    ///
    /// - On this machine (a local file, the store's memory, or a copy
    ///   promoted into the disk cache): a `FullBlobLeafHandle` over the
    ///   shared bytes, with the directory shared through the cache.
    /// - Remote (S3/etc): a `RangeReadLeafHandle` (header+dir only, lazy
    ///   column fetch via byte-range reads), promoted to a whole-blob fetch
    ///   once the leaf is opened again — or at once, for a store that
    ///   cannot read ranges without fetching the whole object.
    pub fn open_leaf_handle(
        &self,
        leaf_cid: &ContentId,
        sidecar_cid: Option<&ContentId>,
        need_replay: bool,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.residency_mode() {
            return self.open_resident_leaf_handle(leaf_cid, sidecar_cid, need_replay);
        }
        self.open_leaf_handle_native(leaf_cid, sidecar_cid, need_replay, self.remote_leaf_fetch)
    }

    /// [`Self::open_leaf_handle`] for reading a few leaflets' columns: a
    /// remote leaf is range-read whatever [`RemoteLeafFetch`] the store uses,
    /// so a walk that reads one leaflet in many leaves fetches no whole leaf.
    pub fn open_leaf_handle_ranged(
        &self,
        leaf_cid: &ContentId,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.residency_mode() {
            return self.open_resident_leaf_handle(leaf_cid, None, false);
        }
        self.open_leaf_handle_native(leaf_cid, None, false, RemoteLeafFetch::Ranged)
    }

    /// Residency-mode leaf open: whole leaf (and sidecar when replaying)
    /// must be resident; a miss surfaces as `NeedFetch` and is recorded in
    /// the miss register. The local and range-read tiers are bypassed — on
    /// wasm there is no filesystem, and the residency tier holds full blobs.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn open_resident_leaf_handle(
        &self,
        leaf_cid: &ContentId,
        sidecar_cid: Option<&ContentId>,
        need_replay: bool,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        use super::need_fetch::FetchKind;
        let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());
        let bytes = self.resident_leaf_bytes(leaf_cid, FetchKind::IndexLeaf)?;
        let sidecar = match (need_replay, sidecar_cid) {
            (true, Some(sc_cid)) => {
                Some(self.resident_leaf_bytes(sc_cid, FetchKind::HistorySidecar)?)
            }
            _ => None,
        };
        Ok(Box::new(super::leaf_access::FullBlobLeafHandle::new(
            bytes, sidecar, leaf_id,
        )?))
    }

    fn open_leaf_handle_native(
        &self,
        leaf_cid: &ContentId,
        sidecar_cid: Option<&ContentId>,
        need_replay: bool,
        remote_fetch: RemoteLeafFetch,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        use super::leaf_access::{fetch_header_and_directory, RangeReadLeafHandle};
        let cs = self
            .cas
            .as_ref()
            .ok_or_else(|| io::Error::other("no content store"))?;

        let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());

        if let Some(source) = self.local_leaf_source(cs, leaf_cid, leaf_id, true)? {
            return self.leaf_handle_from_source(
                cs,
                leaf_cid,
                leaf_id,
                source,
                sidecar_cid,
                need_replay,
            );
        }
        if let Some(bytes) = self.local_leaf_bytes(cs, leaf_cid, leaf_id)? {
            return self.leaf_handle_from_bytes(bytes, leaf_id, sidecar_cid, need_replay);
        }

        // The whole-leaf policy, and a store whose range reads fetch the whole
        // object anyway, fetch a leaf whole on its first open.
        if remote_fetch == RemoteLeafFetch::Whole || !cs.supports_ranged_reads() {
            tracing::debug!(leaf = %leaf_cid, need_replay, source = "remote_whole", "binary leaf open");
            let bytes = self.fetch_whole_leaf(leaf_cid, leaf_id)?;
            return self.leaf_handle_from_bytes(bytes, leaf_id, sidecar_cid, need_replay);
        }

        let touch_count = self.note_remote_leaf_open(leaf_cid);
        // A directory-only open (`open_leaf_dir`) caches the directory in the
        // leaflet cache, keyed by the leaf's content id: it is the directory a
        // second fetch would return.
        let known_dir = self
            .remote_leaf_metadata
            .read()
            .get(leaf_cid)
            .cloned()
            .or_else(|| {
                self.leaflet_cache
                    .as_ref()
                    .and_then(|cache| cache.get_leaf_dir(leaf_id))
                    .map(|dir| (*dir).clone())
            });

        // A leaf opened again is fetched whole rather than range-read again.
        if known_dir.is_some() && touch_count >= HOT_REMOTE_LEAF_PROMOTION_TOUCHES {
            tracing::debug!(
                leaf = %leaf_cid,
                need_replay,
                source = "remote_whole",
                touch_count,
                "fetching remote leaf whole"
            );
            let bytes = self.fetch_whole_leaf(leaf_cid, leaf_id)?;
            return self.leaf_handle_from_bytes(bytes, leaf_id, sidecar_cid, need_replay);
        }

        if let Some(dir) = known_dir {
            let sc_cid = if need_replay {
                sidecar_cid.cloned()
            } else {
                None
            };
            return Ok(Box::new(RangeReadLeafHandle::new(
                leaf_cid.clone(),
                dir.clone(),
                dir.payload_base as u64,
                leaf_id,
                Arc::new(ContentStoreRangeFetcher::new(Arc::clone(cs)))
                    as Arc<dyn super::leaf_access::RangeReadFetcher>,
                sc_cid,
            )));
        }

        // Slow path: remote — use range reads for column-selective access.
        tracing::debug!(
            leaf = %leaf_cid,
            need_replay,
            source = "remote_range",
            touch_count,
            "binary leaf open"
        );
        let fetcher = Arc::new(ContentStoreRangeFetcher::new(Arc::clone(cs)));

        let (dir, payload_base, whole) = fetch_header_and_directory(fetcher.as_ref(), leaf_cid)?;
        self.remote_leaf_metadata
            .write()
            .insert(leaf_cid.clone(), dir.clone());
        if let Some(bytes) = whole {
            return self.leaf_handle_from_bytes(bytes.into(), leaf_id, sidecar_cid, need_replay);
        }

        let sc_cid = if need_replay {
            sidecar_cid.cloned()
        } else {
            None
        };

        Ok(Box::new(RangeReadLeafHandle::new(
            leaf_cid.clone(),
            dir,
            payload_base,
            leaf_id,
            fetcher as Arc<dyn super::leaf_access::RangeReadFetcher>,
            sc_cid,
        )))
    }

    /// A leaf on this machine read by range, for a store whose whole-leaf
    /// local read decrypts the leaf: only the segments a read touches are
    /// decrypted, and the leaf is never held whole. `None` when the store
    /// reads the leaf whole (an older envelope), or the leaf is not here.
    ///
    /// With `keep`, the source enters the cache, so a leaf is opened (mapped,
    /// its key derived) once rather than per open; a directory walk that
    /// touches many leaves it never scans passes `false`. A leaf the cache
    /// already holds whole is read from that.
    fn local_leaf_source(
        &self,
        cs: &Arc<dyn ContentStore>,
        leaf_cid: &ContentId,
        leaf_id: u128,
        keep: bool,
    ) -> io::Result<Option<Arc<dyn fluree_db_core::RangeSource>>> {
        if !cs.costly_local_reads() {
            return Ok(None);
        }
        if let Some(cache) = &self.leaflet_cache {
            if let Some(source) = cache.get_ranged_leaf(leaf_id) {
                return Ok(Some(source));
            }
            if cache.get_leaf_bytes(leaf_id).is_some() {
                return Ok(None);
            }
        }
        let Some(source) = cs.get_local_ranged(leaf_cid).map_err(storage_io_error)? else {
            return Ok(None);
        };
        Ok(Some(match &self.leaflet_cache {
            Some(cache) if keep => {
                // Its decrypted units are kept too, so a reader that loads
                // columns without the decoded cache does not decrypt again.
                let source: Arc<dyn fluree_db_core::RangeSource> = Arc::new(
                    super::cached_units::CachedUnits::new(source, Arc::clone(cache)),
                );
                cache.get_or_insert_ranged_leaf(leaf_id, source)
            }
            _ => source,
        }))
    }

    /// The handle for a leaf read by range from a local source, its
    /// directory shared through the cache like a whole leaf's.
    fn leaf_handle_from_source(
        &self,
        cs: &Arc<dyn ContentStore>,
        leaf_cid: &ContentId,
        leaf_id: u128,
        source: Arc<dyn fluree_db_core::RangeSource>,
        sidecar_cid: Option<&ContentId>,
        need_replay: bool,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        let read_unit = source.read_unit();
        let fetcher: Arc<dyn super::leaf_access::RangeReadFetcher> = Arc::new(
            LocalSourceFetcher::new(leaf_cid.clone(), source, Arc::clone(cs)),
        );
        let load_dir = || {
            super::leaf_access::fetch_header_and_directory(fetcher.as_ref(), leaf_cid)
                .map(|(dir, _, _)| Arc::new(dir))
        };
        let dir = match &self.leaflet_cache {
            Some(cache) => cache.try_get_or_load_leaf_dir(leaf_id, load_dir)?,
            None => load_dir()?,
        };
        let sidecar = if need_replay {
            sidecar_cid.cloned()
        } else {
            None
        };
        Ok(Box::new(
            super::leaf_access::RangeReadLeafHandle::over_local_source(
                leaf_cid.clone(),
                dir,
                leaf_id,
                fetcher,
                sidecar,
                read_unit,
            ),
        ))
    }

    /// Build the handle for a leaf whose bytes are on this machine, sharing
    /// the decoded directory through the cache: content-addressed, so it is
    /// parsed once per leaf CID however many times the leaf is opened.
    fn leaf_handle_from_bytes(
        &self,
        bytes: ContentBytes,
        leaf_id: u128,
        sidecar_cid: Option<&ContentId>,
        need_replay: bool,
    ) -> io::Result<Box<dyn super::leaf_access::LeafHandle>> {
        let decode = || {
            let header = crate::format::leaf::decode_leaf_header_v3(&bytes)?;
            crate::format::leaf::decode_leaf_dir_v3_with_base(&bytes, &header).map(Arc::new)
        };
        let dir = if let Some(cache) = &self.leaflet_cache {
            cache.try_get_or_load_leaf_dir(leaf_id, decode)?
        } else {
            decode()?
        };
        let sidecar = if need_replay {
            self.fetch_sidecar_bytes_sync(sidecar_cid)?
        } else {
            None
        };
        Ok(Box::new(super::leaf_access::FullBlobLeafHandle::with_dir(
            bytes, dir, sidecar, leaf_id,
        )))
    }

    /// Open just a leaf's decoded directory — no column payload access.
    ///
    /// For directory-only walks (metadata counts, leaflet skips). Decoded
    /// directories are cached in the shared [`LeafletCache`] keyed by leaf
    /// CID — content-addressed, so entries never go stale. Callers that may
    /// need `load_columns` must use [`Self::open_leaf_handle`].
    pub fn open_leaf_dir(&self, leaf_cid: &ContentId) -> io::Result<Arc<DecodedLeafDirV3>> {
        let key = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());
        if let Some(cache) = &self.leaflet_cache {
            return cache
                .try_get_or_load_leaf_dir(key, || self.load_leaf_dir_uncached(leaf_cid, key));
        }
        self.load_leaf_dir_uncached(leaf_cid, key)
    }

    /// A local leaf's directory is decoded from its bytes without entering
    /// them into the cache: a directory walk touches many leaves it never
    /// scans, and only the header and directory pages of each are read. A
    /// remote leaf's directory comes from a prefix range read, so the walk
    /// never downloads column payloads.
    fn load_leaf_dir_uncached(
        &self,
        leaf_cid: &ContentId,
        leaf_id: u128,
    ) -> io::Result<Arc<DecodedLeafDirV3>> {
        // A prior full open may already have memoized this remote leaf's
        // directory — reuse it rather than re-fetching.
        if let Some(dir) = self.remote_leaf_metadata.read().get(leaf_cid) {
            return Ok(Arc::new(dir.clone()));
        }
        let cs = self
            .cas
            .as_ref()
            .ok_or_else(|| io::Error::other("no content store"))?;
        if let Some(source) = self.local_leaf_source(cs, leaf_cid, leaf_id, false)? {
            let fetcher = LocalSourceFetcher::new(leaf_cid.clone(), source, Arc::clone(cs));
            let (dir, _, _) = super::leaf_access::fetch_header_and_directory(&fetcher, leaf_cid)?;
            return Ok(Arc::new(dir));
        }
        let local = match self
            .leaflet_cache
            .as_ref()
            .and_then(|cache| cache.get_leaf_bytes(leaf_id))
        {
            Some(bytes) => Some(bytes),
            None => cs.get_local(leaf_cid).map_err(storage_io_error)?,
        };
        let local = match local {
            Some(bytes) => Some(bytes),
            // Range reads that fetch the whole leaf anyway: fetch it once.
            None if !cs.supports_ranged_reads() => Some(self.fetch_whole_leaf(leaf_cid, leaf_id)?),
            None => None,
        };
        if let Some(bytes) = local {
            let header = crate::format::leaf::decode_leaf_header_v3(&bytes)?;
            return crate::format::leaf::decode_leaf_dir_v3_with_base(&bytes, &header)
                .map(Arc::new);
        }
        let fetcher = ContentStoreRangeFetcher::new(Arc::clone(cs));
        let (dir, _, _) = super::leaf_access::fetch_header_and_directory(&fetcher, leaf_cid)?;
        Ok(Arc::new(dir))
    }

    /// Fetch sidecar bytes by CID (full object, sync).
    ///
    /// Used by both the cursor (`open_leaf_handle`) and external callers
    /// that walk leaflet base columns directly (batched join probes) and
    /// need to reconstruct historical state via `replay_leaflet_at_t`.
    pub fn fetch_sidecar_bytes_sync(
        &self,
        sidecar_cid: Option<&ContentId>,
    ) -> io::Result<Option<ContentBytes>> {
        let sc_cid = match sidecar_cid {
            Some(cid) => cid,
            None => return Ok(None),
        };
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.residency_mode() {
            return self
                .resident_leaf_bytes(sc_cid, super::need_fetch::FetchKind::HistorySidecar)
                .map(Some);
        }
        self.get_leaf_bytes_sync(sc_cid).map(Some)
    }

    // ── Value decoding ─────────────────────────────────────────────

    /// Decode a value from `(o_type, o_key)` to `FlakeValue`.
    ///
    /// Routes via `OType::decode_kind()` for static dispatch. Per-graph arenas
    /// (NumBig, Vector) require `(g_id, p_id)` context. Dict-backed types
    /// (String, IRI, JSON, langString) go through forward pack lookups.
    ///
    /// Uses the same decode helpers as V5's `decode_value_no_graph` (ObjKey methods,
    /// chrono conversions, temporal parsing) to ensure output compatibility.
    pub fn decode_value_v3(
        &self,
        o_type: u16,
        o_key: u64,
        p_id: u32,
        g_id: GraphId,
    ) -> io::Result<FlakeValue> {
        let ot = OType::from_u16(o_type);
        let key = ObjKey::from_u64(o_key);

        match ot.decode_kind() {
            DecodeKind::Sentinel | DecodeKind::Null => Ok(FlakeValue::Null),
            DecodeKind::Bool => Ok(FlakeValue::Boolean(o_key != 0)),
            DecodeKind::I64 => Ok(FlakeValue::Long(key.decode_i64())),
            DecodeKind::F64 => Ok(FlakeValue::Double(key.decode_f64())),
            DecodeKind::Decimal => Ok(FlakeValue::Decimal(Box::new(key.decode_decimal()))),
            // The temporal types own their canonical form; building them from
            // the key directly is what makes an indexed value identical to the
            // same value parsed from a commit (see fluree_db_core::temporal).
            DecodeKind::Date => {
                let days = key.decode_date();
                Ok(fluree_db_core::temporal::Date::from_days_since_epoch(days)
                    .map(|d| FlakeValue::Date(Box::new(d)))
                    .unwrap_or_else(|| FlakeValue::String(format!("<date {days}>"))))
            }
            DecodeKind::Time => {
                let micros = key.decode_time();
                Ok(
                    fluree_db_core::temporal::Time::from_micros_since_midnight(micros)
                        .map(|t| FlakeValue::Time(Box::new(t)))
                        .unwrap_or_else(|| FlakeValue::String(format!("<time {micros}>"))),
                )
            }
            DecodeKind::DateTime => {
                let micros = key.decode_datetime();
                Ok(
                    fluree_db_core::temporal::DateTime::from_epoch_micros(micros)
                        .map(|d| FlakeValue::DateTime(Box::new(d)))
                        .unwrap_or_else(|| FlakeValue::String(format!("<dateTime {micros}>"))),
                )
            }
            DecodeKind::GYear => Ok(FlakeValue::GYear(Box::new(
                fluree_db_core::temporal::GYear::from_year(key.decode_g_year()),
            ))),
            DecodeKind::GYearMonth => {
                let (year, month) = key.decode_g_year_month();
                Ok(FlakeValue::GYearMonth(Box::new(
                    fluree_db_core::temporal::GYearMonth::from_components(year, month),
                )))
            }
            DecodeKind::GMonth => Ok(FlakeValue::GMonth(Box::new(
                fluree_db_core::temporal::GMonth::from_month(key.decode_g_month()),
            ))),
            DecodeKind::GDay => Ok(FlakeValue::GDay(Box::new(
                fluree_db_core::temporal::GDay::from_day(key.decode_g_day()),
            ))),
            DecodeKind::GMonthDay => {
                let (month, day) = key.decode_g_month_day();
                Ok(FlakeValue::GMonthDay(Box::new(
                    fluree_db_core::temporal::GMonthDay::from_components(month, day),
                )))
            }
            DecodeKind::YearMonthDuration => Ok(FlakeValue::YearMonthDuration(Box::new(
                fluree_db_core::temporal::YearMonthDuration::from_months(
                    key.decode_year_month_dur(),
                ),
            ))),
            DecodeKind::DayTimeDuration => Ok(FlakeValue::DayTimeDuration(Box::new(
                fluree_db_core::temporal::DayTimeDuration::from_micros(key.decode_day_time_dur()),
            ))),
            DecodeKind::Duration => {
                // Generic duration: o_key is the string-dictionary id of the
                // canonical lexical form (see the resolver's DurationStr arm).
                let s = self.resolve_string_value(o_key as u32).map_err(|e| {
                    tracing::debug!(
                        g_id,
                        str_id = o_key as u32,
                        error = %e,
                        "binary index failed to resolve duration lexical value"
                    );
                    e
                })?;
                match fluree_db_core::temporal::Duration::parse(&s) {
                    Ok(d) => Ok(FlakeValue::Duration(Box::new(d))),
                    Err(_) => Ok(FlakeValue::String(s)),
                }
            }
            DecodeKind::GeoPoint => Ok(FlakeValue::GeoPoint(fluree_db_core::GeoPointBits(o_key))),
            DecodeKind::BlankNode => {
                // Blank node: o_key is an opaque bnode integer, not a subject dict ID.
                // Synthesize a blank node IRI `_:b{o_key}` and encode as a Sid.
                let bnode_iri = format!("_:b{o_key}");
                Ok(FlakeValue::Ref(Sid::new(0, &bnode_iri)))
            }
            DecodeKind::IriRef => {
                // Decoded as a subject is: re-encoding the IRI through the
                // namespace table would give an OVERFLOW subject the EMPTY
                // code, a Sid no stored fact has.
                let sid = self
                    .resolve_subject_parts(o_key)
                    .and_then(|(ns_code, suffix)| self.subject_sid_of_parts(ns_code, suffix))
                    .map_err(|e| {
                        tracing::debug!(
                            g_id,
                            o_key,
                            error = %e,
                            "binary index failed to resolve IRI ref subject"
                        );
                        e
                    })?;
                Ok(FlakeValue::Ref(sid))
            }
            DecodeKind::StringDict => {
                let s = self.resolve_string_value(o_key as u32).map_err(|e| {
                    tracing::debug!(
                        g_id,
                        str_id = o_key as u32,
                        error = %e,
                        "binary index failed to resolve string dictionary value"
                    );
                    e
                })?;
                Ok(FlakeValue::String(s))
            }
            DecodeKind::JsonArena => {
                // Despite the "Arena" name in DecodeKind, JSON values are currently
                // stored in the string dictionary (same as ObjKind::JSON_ID).
                // A dedicated JSON arena may be introduced later.
                let json_str = self.resolve_string_value(o_key as u32).map_err(|e| {
                    tracing::debug!(
                        g_id,
                        str_id = o_key as u32,
                        error = %e,
                        "binary index failed to resolve JSON dictionary value"
                    );
                    e
                })?;
                Ok(FlakeValue::Json(json_str))
            }
            DecodeKind::NumBigArena => {
                let handle = o_key as u32;
                let arena = self
                    .graph_indexes
                    .get(&g_id)
                    .and_then(|gi| gi.numbig.get(&p_id))
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            format!("no NumBig arena for g_id={g_id}, p_id={p_id}"),
                        )
                    })?;
                let stored = arena.get_by_handle(handle).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("NumBig handle {handle} not found for g_id={g_id}, p_id={p_id}"),
                    )
                })?;
                Ok(stored.to_flake_value())
            }
            DecodeKind::VectorArena => {
                let handle = o_key as u32;
                let arena = self
                    .graph_indexes
                    .get(&g_id)
                    .and_then(|gi| gi.vectors.get(&p_id))
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            format!("no vector arena for g_id={g_id}, p_id={p_id}"),
                        )
                    })?;
                let vs = arena.lookup_vector(handle)?.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("vector handle {handle} not found for g_id={g_id}, p_id={p_id}"),
                    )
                })?;
                let f64_vec: Vec<f64> = vs.as_f32().iter().map(|&x| x as f64).collect();
                Ok(FlakeValue::Vector(f64_vec.into()))
            }
            DecodeKind::SpatialArena => Err(io::Error::other(
                "spatial arena decode not yet implemented in V6",
            )),
            DecodeKind::TripleTermDict => self.decode_triple_term(o_key),
        }
    }

    /// Zero-copy lookup of an indexed vector by arena handle.
    ///
    /// Returns the shard-backed [`VectorSlice`](crate::arena::vector::VectorSlice)
    /// for `(g_id, p_id, handle)` — `as_f32()` borrows the packed shard data
    /// directly, with no per-call allocation or f64 widening (unlike the
    /// `decode_value` path, which collects a fresh `Vec<f64>` per call).
    /// `None` when the predicate has no arena or the handle is out of range
    /// (e.g. an ephemeral novelty handle) — callers fall back to the
    /// decoding path in that case.
    pub fn vector_slice(
        &self,
        g_id: GraphId,
        p_id: u32,
        handle: u32,
    ) -> io::Result<Option<crate::arena::vector::VectorSlice>> {
        let arena = match self
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        {
            Some(a) => a,
            None => return Ok(None),
        };
        arena.lookup_vector(handle)
    }

    /// Record in a residency host's miss register every shard of `g_id`'s
    /// vector arenas that holds one of `handles` (`(p_id, handle)`) and that
    /// the resident tier lacks, for a reader about to read those vectors in
    /// an order of its own: one retry round then fetches them all, rather
    /// than one round per shard. Without a residency tier, nothing.
    pub fn register_missing_vector_shards(
        &self,
        g_id: GraphId,
        handles: impl IntoIterator<Item = (u32, u32)>,
    ) {
        let Some(gi) = self.graph_indexes.get(&g_id) else {
            return;
        };
        let mut handles = handles.into_iter().peekable();
        while let Some(&(p_id, _)) = handles.peek() {
            let mut of_predicate = Vec::new();
            while let Some((_, handle)) = handles.next_if(|&(p, _)| p == p_id) {
                of_predicate.push(handle);
            }
            if let Some(arena) = gi.vectors.get(&p_id) {
                arena.register_missing_shards_of(of_predicate);
            }
        }
    }

    /// The length of `(g_id, p_id)`'s vectors, from the arena manifest (no
    /// shard is loaded). `None` when the predicate has no vectors in `g_id`.
    pub fn vector_dims(&self, g_id: GraphId, p_id: u32) -> Option<u16> {
        self.graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
            .map(crate::arena::vector::LazyVectorArena::dims)
            .filter(|&dims| dims != 0)
    }

    /// The predicates of `g_id` that have a vector arena.
    pub fn vector_predicates(&self, g_id: GraphId) -> impl Iterator<Item = u32> + '_ {
        self.graph_indexes
            .get(&g_id)
            .into_iter()
            .flat_map(|gi| gi.vectors.keys().copied())
    }

    /// Whether any predicate of `g_id` has a vector arena, whose object keys
    /// are not value identities even within the predicate
    /// (`OType::o_key_is_predicate_identifying`).
    pub fn graph_holds_vectors(&self, g_id: GraphId) -> bool {
        self.graph_indexes
            .get(&g_id)
            .is_some_and(|gi| !gi.vectors.is_empty())
    }

    /// Pin all of `(g_id, p_id)`'s vector shards for direct scan access.
    ///
    /// See [`crate::arena::vector::LazyVectorArena::snapshot`] — scan loops
    /// use this to avoid the per-row shard-cache probe that
    /// [`Self::vector_slice`] pays. `None` when the predicate has no arena.
    pub fn vector_arena_snapshot(
        &self,
        g_id: GraphId,
        p_id: u32,
    ) -> io::Result<Option<crate::arena::vector::VectorArenaSnapshot>> {
        match self
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        {
            Some(arena) => Ok(Some(arena.snapshot()?)),
            None => Ok(None),
        }
    }

    /// Find the existing vector arena handle for the given quantized f32
    /// `value` under `(g_id, p_id)`. Returns `None` if no arena exists for
    /// the predicate, or if the value isn't stored.
    ///
    /// **Value-only lookup.** When two distinct subjects hold the same
    /// vector value under the same predicate, both have separate handles
    /// and this returns whichever was inserted first — caller must
    /// handle the ambiguity (or use [`find_vector_handle_by_fact`] for
    /// the retraction-cancellation case).
    pub fn find_vector_handle(
        &self,
        g_id: GraphId,
        p_id: u32,
        value: &[f32],
    ) -> io::Result<Option<u32>> {
        let arena = match self
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        {
            Some(a) => a,
            None => return Ok(None),
        };
        arena.find_handle_by_value(value)
    }

    /// Find the vector arena handle for a specific *fact* identified by
    /// `(g_id, s_id, p_id, o_i, value)`. Returns `None` if no row matches.
    ///
    /// This is the correct primitive for vector-retraction overlay
    /// translation: scans the SPOT prefix `(s_id, p_id, o_type=VECTOR, o_i)`,
    /// then for each candidate row decodes the arena value and bit-compares
    /// to `value` before returning its `o_key`.
    ///
    /// `value` must be the f32-quantized vector (same form the arena stores).
    /// The value-comparison step is required because:
    /// - Two distinct subjects can hold the same value under the same
    ///   predicate (each with its own handle), AND
    /// - One subject can hold MULTIPLE different values under the same
    ///   predicate without a list index (all share `o_i = LIST_INDEX_NONE`),
    ///   so `(s, p, o_i)` alone is not unique.
    ///
    /// `o_i` should be `LIST_INDEX_NONE` for non-list
    /// vector facts.
    pub fn find_vector_handle_by_fact(
        self: &Arc<Self>,
        g_id: GraphId,
        s_id: u64,
        p_id: u32,
        o_i: u64,
        value: &[f32],
    ) -> io::Result<Option<u32>> {
        use crate::format::run_record::RunSortOrder;
        use crate::read::binary_cursor::BinaryCursor;
        use crate::read::column_types::{BinaryFilter, ColumnProjection, ColumnSet};
        use fluree_db_core::o_type::OType;

        let Some(tree) = self.graph_tree(g_id, RunSortOrder::Spot) else {
            return Ok(None);
        };
        let arena = self
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id));

        let filter = BinaryFilter {
            s_id: Some(s_id),
            p_id: Some(p_id),
            o_type: Some(OType::VECTOR.as_u16()),
            o_i: Some(o_i),
            g_id: tree.g_filter,
            ..Default::default()
        };
        let projection = ColumnProjection::for_scan(ColumnSet::EMPTY, false, tree.order);
        // The fact's (graph, subject, predicate) run; the graph bounds only
        // the pooled tree's keys.
        let bound = |low: bool| crate::format::run_record_v2::RunRecordV2 {
            s_id: fluree_db_core::subject_id::SubjectId(s_id),
            o_key: if low { 0 } else { u64::MAX },
            p_id,
            t: if low { 0 } else { u32::MAX },
            o_i: if low { 0 } else { u64::MAX },
            o_type: if low { 0 } else { u16::MAX },
            g_id,
        };
        let mut cursor = BinaryCursor::new(
            Arc::clone(self),
            tree.order,
            tree.branch,
            &bound(true),
            &bound(false),
            filter,
            projection,
        );

        while let Some(batch) = cursor.next_batch()? {
            for i in 0..batch.row_count {
                if batch.s_id.get(i) == s_id
                    && batch.p_id.get(i) == p_id
                    && batch.o_type.get_or(i, 0) == OType::VECTOR.as_u16()
                    && batch.o_i.get_or(i, LIST_INDEX_NONE) == o_i
                {
                    let candidate_handle = batch.o_key.get(i) as u32;
                    if let Some(arena) = arena {
                        if let Some(slice) = arena.lookup_vector(candidate_handle)? {
                            let stored = slice.as_f32();
                            if stored.len() == value.len()
                                && stored
                                    .iter()
                                    .zip(value.iter())
                                    .all(|(a, b)| a.to_bits() == b.to_bits())
                            {
                                return Ok(Some(candidate_handle));
                            }
                        }
                    }
                }
            }
        }
        Ok(None)
    }

    /// Decode an `s_id` into its `(ns_code, suffix)` parts via the subject
    /// forward pack — the inverse of `sid_for_iri`'s split. Returns
    /// `Err(NotFound)` if the namespace code or local ID isn't registered.
    /// Useful for incremental indexing where we need the canonical
    /// subject-name pair (not the joined IRI) as a HashMap key.
    pub fn resolve_subject_parts(&self, s_id: u64) -> io::Result<(u16, String)> {
        let sid = fluree_db_core::subject_id::SubjectId::from_u64(s_id);
        let ns_code = sid.ns_code();
        let local_id = sid.local_id();
        let reader = self
            .dicts
            .subject_forward_packs
            .get(&ns_code)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no subject forward pack for ns_code={ns_code}"),
                )
            })?;
        let suffix = reader.forward_lookup_str(local_id)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("subject local_id {local_id} not found in ns {ns_code}"),
            )
        })?;
        Ok((ns_code, suffix))
    }

    /// Resolve a subject ID (u64) to its full IRI string.
    pub fn resolve_subject_iri(&self, s_id: u64) -> io::Result<String> {
        let sid = fluree_db_core::subject_id::SubjectId::from_u64(s_id);
        let ns_code = sid.ns_code();
        let local_id = sid.local_id();

        let reader = self
            .dicts
            .subject_forward_packs
            .get(&ns_code)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no subject forward pack for ns_code={ns_code}"),
                )
            })?;

        let suffix = reader.forward_lookup_str(local_id)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("subject local_id {local_id} not found in ns {ns_code}"),
            )
        })?;
        if namespaces::is_full_iri(ns_code) {
            return Ok(suffix);
        }
        let prefix = self.dicts.namespace_codes.get(&ns_code).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("no namespace prefix for code={ns_code}"),
            )
        })?;

        Ok(format!("{prefix}{suffix}"))
    }

    /// Compare two subject IDs by lexicographic full IRI order without allocating.
    ///
    /// This avoids constructing `String`s for MIN/MAX comparisons over `Binding::EncodedSid`.
    pub fn compare_subject_iri_lex(&self, a: u64, b: u64) -> io::Result<Ordering> {
        if a == b {
            return Ok(Ordering::Equal);
        }

        let a_sid = fluree_db_core::subject_id::SubjectId::from_u64(a);
        let b_sid = fluree_db_core::subject_id::SubjectId::from_u64(b);

        let a_prefix = self
            .dicts
            .namespace_codes
            .get(&a_sid.ns_code())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no namespace prefix for code={}", a_sid.ns_code()),
                )
            })?;
        let b_prefix = self
            .dicts
            .namespace_codes
            .get(&b_sid.ns_code())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no namespace prefix for code={}", b_sid.ns_code()),
                )
            })?;

        let a_reader = self
            .dicts
            .subject_forward_packs
            .get(&a_sid.ns_code())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no subject forward pack for ns_code={}", a_sid.ns_code()),
                )
            })?;
        let b_reader = self
            .dicts
            .subject_forward_packs
            .get(&b_sid.ns_code())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no subject forward pack for ns_code={}", b_sid.ns_code()),
                )
            })?;

        let mut a_suffix = Vec::new();
        let mut b_suffix = Vec::new();
        let a_found = a_reader.forward_lookup_into(a_sid.local_id(), &mut a_suffix)?;
        let b_found = b_reader.forward_lookup_into(b_sid.local_id(), &mut b_suffix)?;
        if !a_found || !b_found {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "subject local_id not found in forward pack",
            ));
        }

        Ok(compare_prefix_suffix_bytes(
            a_prefix.as_bytes(),
            &a_suffix,
            b_prefix.as_bytes(),
            &b_suffix,
        ))
    }

    /// Compare two string dictionary IDs by lexicographic string value.
    ///
    /// Use when value order is needed but raw ID order can't stand in for it —
    /// i.e. on indexes without `lex_sorted_string_ids`.
    pub fn compare_string_lex(&self, a: u32, b: u32) -> io::Result<Ordering> {
        if a == b {
            return Ok(Ordering::Equal);
        }
        let mut a_bytes = Vec::new();
        let mut b_bytes = Vec::new();
        let a_found = self
            .dicts
            .string_forward_packs
            .forward_lookup_into(a as u64, &mut a_bytes)?;
        let b_found = self
            .dicts
            .string_forward_packs
            .forward_lookup_into(b as u64, &mut b_bytes)?;
        if !a_found || !b_found {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "string id not found in forward packs",
            ));
        }
        Ok(a_bytes.cmp(&b_bytes))
    }

    /// Hot-path: lookup string bytes into `out`. Returns `true` if ID found.
    pub fn string_lookup_into(&self, str_id: u32, out: &mut Vec<u8>) -> io::Result<bool> {
        self.dicts
            .string_forward_packs
            .forward_lookup_into(str_id as u64, out)
    }

    /// Resolve a string dictionary ID to its value.
    pub fn resolve_string_value(&self, str_id: u32) -> io::Result<String> {
        let result = self
            .dicts
            .string_forward_packs
            .forward_lookup_str(str_id as u64)?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("string id {str_id} not found in forward packs"),
                )
            });
        if let Err(err) = &result {
            tracing::debug!(
                str_id,
                error = %err,
                "resolve_string_value failed"
            );
        }
        result
    }

    /// Resolve a predicate ID to its IRI.
    pub fn resolve_predicate_iri(&self, p_id: u32) -> Option<&str> {
        self.dicts.predicates.resolve(p_id)
    }

    /// Shared persisted `p_id → Sid` table, built once per store on first use.
    ///
    /// Scan opens previously rebuilt this table (one dictionary resolve +
    /// namespace encode per predicate) on every call — a fixed cost
    /// proportional to the ledger's predicate count that dominated
    /// bound-subject point lookups.
    pub fn p_sid_table(&self) -> &Arc<[Sid]> {
        self.p_sid_table.get_or_init(|| {
            let mut table = Vec::new();
            for p_id in 0u32.. {
                match self.resolve_predicate_iri(p_id) {
                    Some(iri) => table.push(self.encode_iri(iri)),
                    None => break,
                }
            }
            table.into()
        })
    }

    /// Persisted p_ids of the predicates wildcard scans hide
    /// ([`fluree_db_core::is_scan_hidden_predicate`]). Empty unless the
    /// ledger's history holds legacy annotation bundles, so a
    /// variable-predicate scan of any other ledger checks no row.
    pub fn scan_hidden_p_ids(&self) -> &[u32] {
        self.scan_hidden_p_ids.get_or_init(|| {
            fluree_vocab::reifies_iris::ALL
                .iter()
                .filter_map(|iri| self.find_predicate_id(iri))
                .collect()
        })
    }

    /// The persisted subject id of predicate `p_id`'s IRI: `Some` when that
    /// IRI is also a subject or a ref object in this index, `None` when it is
    /// only ever a predicate (or `p_id` is not a persisted predicate).
    ///
    /// One IRI is encoded twice: as an `EncodedPid` where a pattern reaches it
    /// in predicate position, as an `EncodedSid` where it is a subject or
    /// object. Equality surfaces map the first onto the second through this on
    /// every predicate-valued key, so it must cost a load, not a dictionary
    /// lookup. Each predicate resolves on its own first use, so a query pays
    /// one dictionary lookup per predicate it meets, never one per predicate
    /// the index holds. A dictionary I/O error is reported as `None` and not
    /// memoized.
    #[inline]
    pub fn predicate_subject_id(&self, p_id: u32) -> Option<u64> {
        use std::sync::atomic::Ordering;
        let slot = self
            .pred_subject_ids
            .get()
            .and_then(|slots| slots.get(p_id as usize));
        if let Some(slot) = slot {
            match slot.load(Ordering::Relaxed) {
                PREDICATE_NOT_A_SUBJECT => return None,
                PREDICATE_SUBJECT_UNRESOLVED => {}
                s_id => return Some(s_id),
            }
        }
        self.predicate_subject_id_slow(p_id)
    }

    #[cold]
    #[inline(never)]
    fn predicate_subject_id_slow(&self, p_id: u32) -> Option<u64> {
        use std::sync::atomic::{AtomicU64, Ordering};
        let slot = self
            .pred_subject_ids
            .get_or_init(|| {
                (0..self.p_sid_table().len())
                    .map(|_| AtomicU64::new(PREDICATE_SUBJECT_UNRESOLVED))
                    .collect()
            })
            .get(p_id as usize)?;
        let sid = &self.p_sid_table()[p_id as usize];
        match self.find_subject_id_by_parts(sid.namespace_code, &sid.name) {
            Ok(found) => {
                // A subject id is a namespace code and a local id below the
                // two sentinels; one that is not is answered unmemoized.
                match found {
                    None => slot.store(PREDICATE_NOT_A_SUBJECT, Ordering::Relaxed),
                    Some(s_id) if s_id < PREDICATE_NOT_A_SUBJECT => {
                        slot.store(s_id, Ordering::Relaxed);
                    }
                    Some(_) => {}
                }
                found
            }
            Err(e) => {
                tracing::debug!(p_id, error = %e, "predicate subject id lookup failed");
                None
            }
        }
    }

    /// The persisted `p_id` of a predicate IRI given as a canonical `Sid`,
    /// without building its IRI string — the per-row form of
    /// [`Self::sid_to_p_id`]. An IRI in no predicate's namespace answers on a
    /// bit test.
    #[inline]
    pub fn predicate_id_for_sid(&self, sid: &Sid) -> Option<u32> {
        self.p_id_by_sid
            .get_or_init(|| PredicateIdsBySid::new(self.p_sid_table()))
            .get(sid)
    }

    /// Lookup a predicate IRI → p_id.
    pub fn find_predicate_id(&self, iri: &str) -> Option<u32> {
        self.dicts.predicate_reverse.get(iri).copied()
    }

    /// Encode an IRI to a namespaced `Sid` using canonical splitting and
    /// exact-prefix lookup, per [`encode_registered`]: an IRI whose prefix has
    /// no code is `Sid(OVERFLOW, iri)` once the table is full, else
    /// `Sid(EMPTY, iri)`. No longest-prefix-match — canonical encoding
    /// prohibits `starts_with` matching.
    pub fn encode_iri(&self, iri: &str) -> Sid {
        debug_assert!(
            self.ns_split_mode_set,
            "BinaryIndexStore::encode_iri called before ns_split_mode was set"
        );
        encode_registered(
            iri,
            self.ns_split_mode,
            |prefix| self.dicts.namespace_reverse.get(prefix).copied(),
            || table_full(&self.dicts.namespace_codes),
        )
    }

    /// Resolve language ID to BCP 47 tag string.
    ///
    /// `lang_id` in the OType payload is 1-based (lang_id=1 is the first tag).
    /// `language_tags` is a 0-based Vec, so we subtract 1.
    pub fn resolve_lang_tag(&self, o_type: u16) -> Option<&str> {
        let ot = OType::from_u16(o_type);
        if ot.is_lang_string() {
            self.lang_tag_for_id(ot.lang_id()?)
        } else {
            None
        }
    }

    /// Borrowed tag for a 1-based `lang_id` (`None` for the 0 sentinel).
    ///
    /// Same source as [`Self::resolve_lang_tag`], reachable without first
    /// resolving an `OType` — callers holding the encoded triple would
    /// otherwise build an `OTypeRegistry` per row just to get here.
    pub fn lang_tag_for_id(&self, lang_id: u16) -> Option<&str> {
        if lang_id == 0 {
            return None;
        }
        self.language_tags
            .get(lang_id as usize - 1)
            .map(std::string::String::as_str)
    }

    /// Resolve o_type to a datatype Sid (for materializing datatype IRIs in output).
    /// O(1) via the pre-built o_type index.
    pub fn resolve_datatype_sid(&self, o_type: u16) -> Option<Sid> {
        let ot = OType::from_u16(o_type);

        // Customer-defined datatypes encode the DatatypeDictId directly in the payload.
        // We can resolve it without any IRI parsing/encoding round-trip.
        if ot.is_customer_datatype() {
            let dt_id = ot.payload() as usize;
            return self.dicts.dt_sids.get(dt_id).cloned();
        }

        // rdf:langString encodes the language tag in the payload (lang_id). The datatype
        // itself is constant and must be rdf:langString (not tag-qualified).
        if ot.is_lang_string() {
            return Some(Sid::new(namespaces::RDF, rdf_names::LANG_STRING));
        }

        // Built-ins: construct SIDs directly in reserved namespace code space.
        // This avoids relying on the FIR6 root's `o_type_table.datatype_iri` strings,
        // which historically used compact forms like "xsd:string" (not full IRIs),
        // and avoids an encode/decode round-trip in a hot path.
        match ot {
            OType::NULL => Some(Sid::new(namespaces::XSD, xsd_names::STRING)),
            OType::XSD_BOOLEAN => Some(Sid::new(namespaces::XSD, xsd_names::BOOLEAN)),
            OType::XSD_INTEGER => Some(Sid::new(namespaces::XSD, xsd_names::INTEGER)),
            OType::XSD_LONG => Some(Sid::new(namespaces::XSD, xsd_names::LONG)),
            OType::XSD_INT => Some(Sid::new(namespaces::XSD, xsd_names::INT)),
            OType::XSD_SHORT => Some(Sid::new(namespaces::XSD, xsd_names::SHORT)),
            OType::XSD_BYTE => Some(Sid::new(namespaces::XSD, xsd_names::BYTE)),
            OType::XSD_UNSIGNED_LONG => Some(Sid::new(namespaces::XSD, xsd_names::UNSIGNED_LONG)),
            OType::XSD_UNSIGNED_INT => Some(Sid::new(namespaces::XSD, xsd_names::UNSIGNED_INT)),
            OType::XSD_UNSIGNED_SHORT => Some(Sid::new(namespaces::XSD, xsd_names::UNSIGNED_SHORT)),
            OType::XSD_UNSIGNED_BYTE => Some(Sid::new(namespaces::XSD, xsd_names::UNSIGNED_BYTE)),
            OType::XSD_NON_NEGATIVE_INTEGER => {
                Some(Sid::new(namespaces::XSD, xsd_names::NON_NEGATIVE_INTEGER))
            }
            OType::XSD_POSITIVE_INTEGER => {
                Some(Sid::new(namespaces::XSD, xsd_names::POSITIVE_INTEGER))
            }
            OType::XSD_NON_POSITIVE_INTEGER => {
                Some(Sid::new(namespaces::XSD, xsd_names::NON_POSITIVE_INTEGER))
            }
            OType::XSD_NEGATIVE_INTEGER => {
                Some(Sid::new(namespaces::XSD, xsd_names::NEGATIVE_INTEGER))
            }
            OType::XSD_DOUBLE => Some(Sid::new(namespaces::XSD, xsd_names::DOUBLE)),
            OType::XSD_FLOAT => Some(Sid::new(namespaces::XSD, xsd_names::FLOAT)),
            OType::XSD_DECIMAL => Some(Sid::new(namespaces::XSD, xsd_names::DECIMAL)),
            OType::XSD_DECIMAL_INLINE => Some(Sid::new(namespaces::XSD, xsd_names::DECIMAL)),
            OType::XSD_DATE => Some(Sid::new(namespaces::XSD, xsd_names::DATE)),
            OType::XSD_TIME => Some(Sid::new(namespaces::XSD, xsd_names::TIME)),
            OType::XSD_DATE_TIME => Some(Sid::new(namespaces::XSD, xsd_names::DATE_TIME)),
            OType::XSD_G_YEAR => Some(Sid::new(namespaces::XSD, xsd_names::G_YEAR)),
            OType::XSD_G_YEAR_MONTH => Some(Sid::new(namespaces::XSD, xsd_names::G_YEAR_MONTH)),
            OType::XSD_G_MONTH => Some(Sid::new(namespaces::XSD, xsd_names::G_MONTH)),
            OType::XSD_G_DAY => Some(Sid::new(namespaces::XSD, xsd_names::G_DAY)),
            OType::XSD_G_MONTH_DAY => Some(Sid::new(namespaces::XSD, xsd_names::G_MONTH_DAY)),
            OType::XSD_YEAR_MONTH_DURATION => {
                Some(Sid::new(namespaces::XSD, xsd_names::YEAR_MONTH_DURATION))
            }
            OType::XSD_DAY_TIME_DURATION => {
                Some(Sid::new(namespaces::XSD, xsd_names::DAY_TIME_DURATION))
            }
            OType::XSD_DURATION => Some(Sid::new(namespaces::XSD, xsd_names::DURATION)),

            // Dict/arena-backed built-ins
            OType::XSD_STRING => Some(Sid::new(namespaces::XSD, xsd_names::STRING)),
            OType::XSD_ANY_URI => Some(Sid::new(namespaces::XSD, xsd_names::ANY_URI)),
            OType::XSD_NORMALIZED_STRING => {
                Some(Sid::new(namespaces::XSD, xsd_names::NORMALIZED_STRING))
            }
            OType::XSD_TOKEN => Some(Sid::new(namespaces::XSD, xsd_names::TOKEN)),
            OType::XSD_LANGUAGE => Some(Sid::new(namespaces::XSD, xsd_names::LANGUAGE)),
            OType::XSD_BASE64_BINARY => Some(Sid::new(namespaces::XSD, xsd_names::BASE64_BINARY)),
            OType::XSD_HEX_BINARY => Some(Sid::new(namespaces::XSD, xsd_names::HEX_BINARY)),
            OType::IRI_REF | OType::BLANK_NODE => {
                Some(Sid::new(namespaces::JSON_LD, jsonld_names::ID))
            }
            OType::RDF_JSON => Some(Sid::new(namespaces::RDF, rdf_names::JSON)),
            OType::VECTOR => Some(Sid::new(namespaces::FLUREE_DB, "embeddingVector")),
            OType::FULLTEXT => Some(Sid::new(namespaces::FLUREE_DB, "fullText")),
            OType::GEO_POINT => Some(Sid::new(namespaces::OGC_GEO, geo_names::WKT_LITERAL)),
            OType::TRIPLE_TERM => Some(fluree_db_core::triple_term_datatype_sid().clone()),
            // A typed NumBig o_type names the datatype of its inline twin.
            ot if ot.is_num_big_typed() => ot
                .inline_twin()
                .and_then(|twin| self.resolve_datatype_sid(twin.as_u16())),

            // Types without a stable datatype (or not representable as typed literals)
            // return None so callers can either skip constraints or use a safe fallback.
            _ => None,
        }
    }

    /// Resolve the datatype Sid for a decoded value, disambiguating o_types
    /// that name no single datatype.
    ///
    /// Only the by-value [`OType::NUM_BIG_OVERFLOW`] of a `main` (v2) root
    /// needs it: that o_type holds overflow `xsd:integer` (BigInt) and
    /// `xsd:decimal` (BigDecimal) values alike, so [`resolve_datatype_sid`]
    /// returns `None` and the decoded value's variant names the datatype
    /// (issue #1329). A typed NumBig o_type names its own datatype.
    ///
    /// [`resolve_datatype_sid`]: Self::resolve_datatype_sid
    pub fn resolve_datatype_sid_for_value(&self, o_type: u16, val: &FlakeValue) -> Option<Sid> {
        self.resolve_datatype_sid(o_type)
            .or_else(|| val.overflow_numeric_datatype_sid())
    }

    /// Resolve the datatype Sid of a decoded `EncodedLit` — the `dt_id`-keyed
    /// twin of [`resolve_datatype_sid_for_value`].
    ///
    /// A NumBig `EncodedLit` carries `dt_id = INTEGER` or `DECIMAL` for a typed
    /// row (`object_binding`). A by-value row's datatype is unknown until it is
    /// decoded, so its `EncodedLit` carries
    /// [`DatatypeDictId::NUM_BIG_BY_VALUE`], resolved here from the decoded
    /// value. Every other `dt_id` names the datatype, so a value never
    /// overrides it. Any site that turns a decoded `EncodedLit` into a typed
    /// term must resolve its datatype here; one that reads `dt_sids()`
    /// directly finds no datatype for a by-value row. A triple-term
    /// `EncodedLit` carries no `dt_id` either.
    ///
    /// [`resolve_datatype_sid_for_value`]: Self::resolve_datatype_sid_for_value
    pub fn resolve_dt_id_sid_for_value(&self, dt_id: u16, val: &FlakeValue) -> Option<Sid> {
        (dt_id == DatatypeDictId::NUM_BIG_BY_VALUE.as_u16())
            .then(|| val.overflow_numeric_datatype_sid())
            .flatten()
            .or_else(|| {
                val.is_triple_term()
                    .then(|| fluree_db_core::triple_term_datatype_sid().clone())
            })
            .or_else(|| self.dt_sids().get(dt_id as usize).cloned())
    }

    /// Look up an o_type table entry by o_type value. O(1).
    pub fn lookup_o_type(&self, o_type: u16) -> Option<&OTypeTableEntry> {
        self.o_type_index
            .get(&o_type)
            .map(|&idx| &self.o_type_table[idx])
    }

    /// Reconstruct the full IRI string from a `Sid` (strict decode).
    ///
    /// - `EMPTY (0)` / `OVERFLOW (0xFFFE)`: returns `Some(sid.name)`.
    /// - Registered code: returns `Some(prefix + name)`.
    /// - Unknown code: returns `None`.
    pub fn sid_to_iri(&self, sid: &Sid) -> Option<String> {
        // EMPTY (0) and OVERFLOW (0xFFFE) store the full IRI as sid.name
        if sid.namespace_code == 0 || sid.namespace_code == 0xFFFE {
            return Some(sid.name.to_string());
        }
        self.dicts
            .namespace_codes
            .get(&sid.namespace_code)
            .map(|prefix| format!("{}{}", prefix, sid.name))
    }

    fn reverse_lookup_subject_key(&self, ns_code: u16, suffix: &[u8]) -> io::Result<Option<u64>> {
        match &self.dicts.subject_reverse_tree {
            Some(tree) => {
                let key = crate::dict::reverse_leaf::subject_reverse_key(ns_code, suffix);
                tree.reverse_lookup(&key)
            }
            None => Ok(None),
        }
    }

    /// `missed`, when given, is a key already looked up and not found: it is
    /// not looked up again.
    fn find_full_iri_subject_fallback(
        &self,
        iri: &str,
        missed: Option<(u16, &str)>,
    ) -> io::Result<Option<(u16, u64)>> {
        for ns_code in [namespaces::EMPTY, namespaces::OVERFLOW] {
            if missed == Some((ns_code, iri))
                || !self.dicts.subject_forward_packs.contains_key(&ns_code)
            {
                continue;
            }
            if let Some(s_id) = self.reverse_lookup_subject_key(ns_code, iri.as_bytes())? {
                return Ok(Some((ns_code, s_id)));
            }
        }
        Ok(None)
    }

    /// Reverse subject lookup: find the u64 s_id for a given IRI.
    ///
    /// Uses canonical encoding when the IRI's canonical prefix is registered.
    /// If not, it only consults full-IRI subject namespaces that are actually
    /// present in the persisted dictionaries.
    pub fn find_subject_id(&self, iri: &str) -> io::Result<Option<u64>> {
        self.find_subject_id_skipping(iri, None)
    }

    /// [`Self::find_subject_id`] once [`Self::find_subject_id_by_parts`] has
    /// missed for `(ns_code, name)`, the parts of a `Sid` naming `iri`. Under
    /// canonical encoding the IRI's split is usually those parts, and a second
    /// lookup of that key would search the same leaf for it again, so it is
    /// skipped; every other key the IRI could be stored under is tried.
    pub fn find_subject_id_after_parts_miss(
        &self,
        ns_code: u16,
        name: &str,
        iri: &str,
    ) -> io::Result<Option<u64>> {
        self.find_subject_id_skipping(iri, Some((ns_code, name)))
    }

    fn find_subject_id_skipping(
        &self,
        iri: &str,
        missed: Option<(u16, &str)>,
    ) -> io::Result<Option<u64>> {
        let (canonical_prefix, canonical_suffix) = canonical_split(iri, self.ns_split_mode);
        if let Some(&ns_code) = self.dicts.namespace_reverse.get(canonical_prefix) {
            if missed != Some((ns_code, canonical_suffix)) {
                if let Some(s_id) =
                    self.reverse_lookup_subject_key(ns_code, canonical_suffix.as_bytes())?
                {
                    return Ok(Some(s_id));
                }
            }
        }
        Ok(self
            .find_full_iri_subject_fallback(iri, missed)?
            .map(|(_ns_code, s_id)| s_id))
    }

    /// Resolve the exact persisted subject SID for a full IRI, if present.
    pub fn find_subject_sid(&self, iri: &str) -> io::Result<Option<Sid>> {
        let (canonical_prefix, canonical_suffix) = canonical_split(iri, self.ns_split_mode);
        if let Some(&ns_code) = self.dicts.namespace_reverse.get(canonical_prefix) {
            if self
                .reverse_lookup_subject_key(ns_code, canonical_suffix.as_bytes())?
                .is_some()
            {
                return Ok(Some(Sid::new(ns_code, canonical_suffix)));
            }
        }
        Ok(self
            .find_full_iri_subject_fallback(iri, None)?
            .map(|(ns_code, _s_id)| Sid::new(ns_code, iri)))
    }

    /// The `Sid` of a persisted subject stored as `(ns_code, suffix)`.
    ///
    /// An OVERFLOW subject's parts are its `Sid`: a lookup by its IRI tries
    /// EMPTY first, and could name another subject holding the same IRI there
    /// (#2138) instead of the one stored here. Any other subject takes what
    /// [`Self::find_subject_sid`] gives for its IRI, else [`Self::encode_iri`].
    ///
    /// When the canonical split of the IRI is exactly the parts the subject is
    /// stored under, they are the answer: the reverse dictionary holds that
    /// key, so the lookup `find_subject_sid` would make returns them. An EMPTY
    /// subject, or a split the current rules do not produce, takes the lookup.
    pub fn subject_sid_of_parts(&self, ns_code: u16, suffix: String) -> io::Result<Sid> {
        if ns_code == namespaces::OVERFLOW {
            return Ok(Sid::new(ns_code, suffix));
        }
        if namespaces::is_full_iri(ns_code) {
            return Ok(self
                .find_subject_sid(&suffix)?
                .unwrap_or_else(|| self.encode_iri(&suffix)));
        }
        let prefix = self.dicts.namespace_codes.get(&ns_code).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("no namespace prefix for code={ns_code}"),
            )
        })?;
        let iri = format!("{prefix}{suffix}");
        let (canonical_prefix, canonical_suffix) = canonical_split(&iri, self.ns_split_mode);
        if canonical_suffix == suffix
            && self.dicts.namespace_reverse.get(canonical_prefix) == Some(&ns_code)
        {
            return Ok(Sid::new(ns_code, suffix));
        }
        Ok(self
            .find_subject_sid(&iri)?
            .unwrap_or_else(|| self.encode_iri(&iri)))
    }

    /// Translate a `Sid` to `p_id` via the predicate reverse map.
    ///
    /// Returns `None` if the namespace code is unknown or the predicate
    /// is not in the persisted dictionary.
    pub fn sid_to_p_id(&self, sid: &Sid) -> Option<u32> {
        let iri = self.sid_to_iri(sid)?;
        self.find_predicate_id(&iri)
    }

    /// Access the datatype SIDs vector.
    pub fn dt_sids(&self) -> &[Sid] {
        &self.dicts.dt_sids
    }

    /// Every NumBig arena held for `g_id`, keyed by predicate. Arenas are
    /// loaded whole at store open, so iterating them touches no storage.
    pub fn numbig_arenas(
        &self,
        g_id: GraphId,
    ) -> impl Iterator<Item = (u32, &crate::arena::numbig::NumBigArena)> + '_ {
        self.graph_indexes
            .get(&g_id)
            .into_iter()
            .flat_map(|gi| gi.numbig.iter().map(|(p_id, arena)| (*p_id, arena)))
    }

    /// Find the NumBig arena handle for an already-indexed big numeric value
    /// (overflow `xsd:integer` / typed `xsd:decimal`) under `(g_id, p_id)`.
    ///
    /// Read-only: returns `None` when the value was never indexed for this
    /// predicate — overlay translation treats that as untranslatable (raw
    /// flake / fast-path decline) rather than minting a handle.
    pub fn find_numbig_handle(
        &self,
        g_id: GraphId,
        p_id: u32,
        val: &fluree_db_core::value::FlakeValue,
    ) -> Option<u32> {
        let arena = self.graph_indexes.get(&g_id)?.numbig.get(&p_id)?;
        match val {
            fluree_db_core::value::FlakeValue::BigInt(bi) => arena.find_bigint(bi),
            fluree_db_core::value::FlakeValue::Decimal(bd) => {
                if arena.has_duplicate_handles() {
                    // Legacy pre-normalization arena: the value may exist
                    // under several handles (scale variants), and a single
                    // handle cannot represent its identity — a translated
                    // retract keyed on one handle would miss base rows under
                    // another. Decline so callers fall back to decoded-value
                    // comparison, which is handle-agnostic.
                    let handles = arena.find_bigdec_handles(bd);
                    return if handles.len() == 1 {
                        Some(handles[0])
                    } else {
                        None
                    };
                }
                arena.find_bigdec(bd)
            }
            _ => None,
        }
    }

    /// All stored decimal representations of a value under one graph/predicate.
    /// `None` means no arena is available; an empty vector is a conclusive miss
    /// in an available arena. Includes legacy scale-variant aliases. This does
    /// not look up numerically equal integers or floats: callers narrowing a
    /// scan must independently establish that only decimal rows can match.
    pub fn find_decimal_handles(
        &self,
        g_id: GraphId,
        p_id: u32,
        value: &bigdecimal::BigDecimal,
    ) -> Option<Vec<u32>> {
        Some(
            self.graph_indexes
                .get(&g_id)?
                .numbig
                .get(&p_id)?
                .find_bigdec_handles(value),
        )
    }

    /// Whether the predicate's NumBig arena contains only decimals. This says
    /// nothing about rows stored outside that arena (e.g. inline integers).
    pub fn numbig_is_decimal_only(&self, g_id: GraphId, p_id: u32) -> bool {
        self.graph_indexes
            .get(&g_id)
            .and_then(|graph| graph.numbig.get(&p_id))
            .is_some_and(crate::arena::numbig::NumBigArena::is_decimal_only)
    }

    /// Whether `(g_id, p_id)`'s object keys name values one to one, so a
    /// consumer may count or group the predicate's objects by their raw
    /// `(o_type, o_key)`. Two arenas can break that within one predicate: a
    /// vector arena, which gives every stored fact its own handle
    /// (`OType::o_key_is_predicate_identifying`), unless it holds no value
    /// twice ([`Self::vector_handles_name_values`]); and a legacy NumBig arena
    /// with scale-variant duplicates
    /// ([`Self::graph_numbig_has_duplicate_handles`]).
    ///
    /// Building a table reads the whole arena, so it stops, with the
    /// cancellation's reason as the error, once `cancellation` fires.
    pub fn objects_keyed_by_value(
        &self,
        g_id: GraphId,
        p_id: u32,
        cancellation: &fluree_db_core::QueryCancellation,
    ) -> io::Result<bool> {
        let Some(gi) = self.graph_indexes.get(&g_id) else {
            return Ok(true);
        };
        if gi
            .numbig
            .get(&p_id)
            .is_some_and(crate::arena::numbig::NumBigArena::has_duplicate_handles)
        {
            return Ok(false);
        }
        self.vector_handles_name_values(g_id, p_id, cancellation)
    }

    /// Whether `(g_id, p_id)`'s vector arena holds no value twice, so within
    /// the predicate a vector's handle names its value. True without an
    /// arena. Builds the arena's [identity table](Self::vector_identity) if
    /// it isn't built yet. This certifies the persisted arena only: a caller
    /// that also reads novelty must not rely on it unless it merges novelty
    /// by value.
    pub fn vector_handles_name_values(
        &self,
        g_id: GraphId,
        p_id: u32,
        cancellation: &fluree_db_core::QueryCancellation,
    ) -> io::Result<bool> {
        Ok(self
            .vector_identity(g_id, p_id, cancellation)?
            .is_none_or(|identity| identity.duplicate_free))
    }

    /// `(g_id, p_id)`'s vector identity table, built on first use: one pass
    /// that hashes every vector in the arena (shards read without entering
    /// the shared cache), then compares the vectors of any hash that repeats.
    /// `None` without an arena. The arena is immutable for the store's
    /// lifetime, so the table is too. It is built once: concurrent first
    /// callers wait on that build rather than each read the arena, and a
    /// build that fails leaves it to the next caller. A build stops once
    /// `cancellation` fires, with the cancellation's reason as the error,
    /// so it too leaves the table to the next caller.
    pub fn vector_identity(
        &self,
        g_id: GraphId,
        p_id: u32,
        cancellation: &fluree_db_core::QueryCancellation,
    ) -> io::Result<Option<Arc<VectorIdentity>>> {
        let Some(arena) = self
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        else {
            return Ok(None);
        };
        if let Some(built) = self.built_vector_identity(g_id, p_id) {
            return Ok(Some(built));
        }
        let cell = Arc::clone(
            self.vector_identities
                .write()
                .entry((g_id, p_id))
                .or_default(),
        );
        // A caller waiting on another's build parks outside the worker, as
        // `PackHandle::ensure_loaded` does: the build loads shards remotely,
        // and a parked worker strands its LIFO task, which those loads may
        // need. `built_vector_identity` above is the non-blocking peek.
        let identity = in_blocking_region(|| {
            cell.get_or_try_init(|| {
                #[cfg(test)]
                self.identity_builds
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                VectorIdentity::build(arena, cancellation).map(Arc::new)
            })
        })?;
        Ok(Some(Arc::clone(identity)))
    }

    /// `(g_id, p_id)`'s vector identity table if something has built it;
    /// never builds it.
    pub fn built_vector_identity(&self, g_id: GraphId, p_id: u32) -> Option<Arc<VectorIdentity>> {
        self.vector_identities
            .read()
            .get(&(g_id, p_id))
            .and_then(|cell| cell.get().cloned())
    }

    /// Whether any NumBig arena of `g_id` holds one value under several
    /// handles: a legacy pre-normalization arena, where `1.5` and `1.50` kept
    /// a handle each. Its rows are then not one key per value even within a
    /// predicate, so a consumer that relies on that declines.
    pub fn graph_numbig_has_duplicate_handles(&self, g_id: GraphId) -> bool {
        self.numbig_arenas(g_id)
            .any(|(_, arena)| arena.has_duplicate_handles())
    }

    /// Type this store's NumBig values as a root of `typing` would. For tests
    /// of the by-value typing a `main` root uses.
    #[doc(hidden)]
    pub fn set_num_big_typing_for_test(&mut self, typing: fluree_db_core::NumBigTyping) {
        self.num_big_typing = typing;
    }

    /// Install `arena` as `(g_id, p_id)`'s NumBig arena. For tests that need
    /// an arena shape no current build writes, such as a legacy arena with
    /// scale-variant duplicates.
    #[doc(hidden)]
    pub fn set_numbig_arena_for_test(
        &mut self,
        g_id: GraphId,
        p_id: u32,
        arena: crate::arena::numbig::NumBigArena,
    ) {
        let gi = self.graph_indexes.entry(g_id).or_insert_with(|| {
            Arc::new(GraphIndex {
                orders: HashMap::new(),
                order_cids: HashMap::new(),
                numbig: HashMap::new(),
                vectors: HashMap::new(),
                spatial: HashMap::new(),
                fulltext: HashMap::new(),
            })
        });
        Arc::get_mut(gi)
            .expect("set_numbig_arena_for_test on a store whose graph index is shared")
            .numbig
            .insert(p_id, arena);
    }

    /// Memoizes `prove` per `(graph, predicate)`. An inconclusive (`None`)
    /// proof is not cached, so a transient read failure is retried later.
    pub fn memoized_decimal_only_proof(
        &self,
        g_id: GraphId,
        p_id: u32,
        prove: impl FnOnce() -> Option<bool>,
    ) -> Option<bool> {
        if let Some(&proven) = self.decimal_only_proofs.read().get(&(g_id, p_id)) {
            return Some(proven);
        }
        let proven = prove()?;
        self.decimal_only_proofs
            .write()
            .insert((g_id, p_id), proven);
        Some(proven)
    }

    /// True when the index carries a triple-term dictionary.
    pub fn has_term_dict(&self) -> bool {
        self.dicts.term_dict.is_some()
    }

    /// The triple-term dictionary, if the index carries one.
    pub fn term_dict(&self) -> Option<&TermDictReader> {
        self.dicts.term_dict.as_ref()
    }

    /// The `OType::TRIPLE_TERM` handle for an encoded base edge, if interned.
    pub fn find_term_handle(
        &self,
        key: &fluree_db_core::triple_term::TermKey,
    ) -> io::Result<Option<u64>> {
        match &self.dicts.term_dict {
            Some(td) => td.find_handle(key),
            None => Ok(None),
        }
    }

    /// The encoded base edge behind a triple-term handle.
    pub fn resolve_term_key(
        &self,
        handle: u64,
    ) -> io::Result<Option<fluree_db_core::triple_term::TermKey>> {
        match &self.dicts.term_dict {
            Some(td) => td.resolve(handle),
            None => Ok(None),
        }
    }

    /// A term key's object. Every kind the main index keys graph-wide decodes
    /// as it does there; a decimal, big-integer or vector object is keyed by
    /// the string id of its canonical form instead of an arena handle.
    pub fn decode_term_object(
        &self,
        key: &fluree_db_core::triple_term::TermKey,
    ) -> io::Result<FlakeValue> {
        use fluree_db_core::triple_term::{is_lexical_term_object, parse_lexical_term_object};
        if !is_lexical_term_object(key.o_type) {
            return self.decode_value_v3(
                key.o_type.as_u16(),
                key.o_key,
                key.p_id,
                fluree_db_core::DEFAULT_GRAPH_ID,
            );
        }
        let form = self.resolve_string_value(key.o_key as u32)?;
        parse_lexical_term_object(key.o_type, &form).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "term object form {form:?} is not a {:#06x} value",
                    key.o_type.as_u16()
                ),
            )
        })
    }

    /// Materialize a triple-term handle: the base edge's subject, predicate
    /// and object as SIDs and a value, with the object's datatype and tag.
    fn decode_triple_term(&self, handle: u64) -> io::Result<FlakeValue> {
        let key = self.resolve_term_key(handle)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("triple-term handle {handle:#x} not in the term dictionary"),
            )
        })?;
        let (ns, suffix) = self.resolve_subject_parts(key.s_id)?;
        let p = self.predicate_sid(key.p_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "triple-term handle {handle:#x}: unknown predicate id {}",
                    key.p_id
                ),
            )
        })?;
        let o_type = key.o_type.as_u16();
        let o = self.decode_term_object(&key)?;
        let dt = self
            .resolve_datatype_sid_for_value(o_type, &o)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("triple-term handle {handle:#x}: no datatype for o_type {o_type:#06x}"),
                )
            })?;
        let lang = self.resolve_lang_tag(o_type).map(str::to_string);
        Ok(FlakeValue::TripleTerm(Box::new(
            fluree_db_core::TripleTermValue {
                s: Sid::new(ns, suffix),
                p,
                o,
                dt,
                lang,
            },
        )))
    }

    /// The predicates with list rows (`o_i`, an RDF-list position) in any
    /// graph, read once per store from the leaflet directories of each
    /// graph's POST tree and of the pooled GSPO, which every build merges, so
    /// it holds the pooled graphs' rows without the secondary orders' delta
    /// runs. The index is immutable, so the set holds for the store's
    /// lifetime. Only directories are read, except that a list-bearing
    /// leaflet spanning several predicates has its predicate and position
    /// columns range-read; no whole leaf is fetched. Concurrent first callers
    /// may each walk the branches.
    pub fn list_predicate_ids(&self) -> io::Result<Arc<std::collections::HashSet<u32>>> {
        use crate::format::column_block::ColumnId;
        use crate::format::leaflet::flags::HAS_O_I;
        use crate::read::column_types::{ColumnProjection, ColumnSet};

        if let Some(ids) = self.list_predicate_ids.get() {
            return Ok(Arc::clone(ids));
        }
        let mut ids = std::collections::HashSet::new();
        let mut columns = ColumnSet::EMPTY;
        columns.insert(ColumnId::PId);
        columns.insert(ColumnId::OI);
        let projection = ColumnProjection {
            output: columns,
            internal: ColumnSet::EMPTY,
        };
        let trees = self
            .graph_ids()
            .into_iter()
            .filter_map(|g_id| self.dedicated_branch(g_id, RunSortOrder::Post))
            .map(|branch| (branch, RunSortOrder::Post))
            .chain(
                self.pool_branch(RunSortOrder::Gspo)
                    .map(|branch| (branch, RunSortOrder::Gspo)),
            );
        for (branch, order) in trees {
            for leaf in &branch.leaves {
                let dir = self.open_leaf_dir(&leaf.leaf_cid)?;
                let mut handle = None;
                for (idx, entry) in dir.entries.iter().enumerate() {
                    if entry.row_count == 0 || entry.flags & HAS_O_I == 0 {
                        continue;
                    }
                    if let Some(p_id) = entry.p_const {
                        ids.insert(p_id);
                        continue;
                    }
                    let handle = match &mut handle {
                        Some(handle) => handle,
                        None => handle.insert(self.open_leaf_handle_ranged(&leaf.leaf_cid)?),
                    };
                    let batch = handle.load_columns(idx, &projection, order)?;
                    for row in 0..batch.row_count {
                        if batch.o_i.get_or(row, LIST_INDEX_NONE) != LIST_INDEX_NONE {
                            ids.insert(batch.p_id.get_or(row, 0));
                        }
                    }
                }
            }
        }
        let ids = Arc::new(ids);
        let _ = self.list_predicate_ids.set(Arc::clone(&ids));
        Ok(ids)
    }

    /// Graph `g_id`'s compactly stored lists, per predicate holding them, as
    /// of the index: read once per graph for the store's life from the PSOT
    /// leaflets of [`Self::list_predicate_ids`] flagged as holding list rows.
    /// PSOT sorts a predicate's rows by subject, so each run of a subject's
    /// members is one list. A pooled graph has no PSOT of its own and reads
    /// as having none; the fast paths that use a census decline pooled graphs.
    pub fn list_census(&self, g_id: GraphId) -> io::Result<Arc<HashMap<u32, ListCensus>>> {
        use crate::format::column_block::ColumnId;
        use crate::format::leaflet::flags::HAS_O_I;
        use crate::format::run_record::LIST_INDEX_NONE;
        use crate::read::column_types::{ColumnProjection, ColumnSet};

        if let Some(census) = self.list_census.read().get(&g_id) {
            return Ok(Arc::clone(census));
        }
        let mut census: HashMap<u32, ListCensus> = HashMap::new();
        if let Some(branch) = self.dedicated_branch(g_id, RunSortOrder::Psot) {
            let mut columns = ColumnSet::EMPTY;
            for column in [ColumnId::SId, ColumnId::PId, ColumnId::OI] {
                columns.insert(column);
            }
            let projection = ColumnProjection {
                output: columns,
                internal: ColumnSet::EMPTY,
            };
            for &p_id in self.list_predicate_ids()?.iter() {
                let mut found = ListCensus::default();
                let mut last_owner = None;
                // The lists of the subject at hand: its rows are adjacent,
                // in object order, so its lists come in any order.
                let mut owner_lists: Vec<u32> = Vec::new();
                let leaves = branch
                    .leaves
                    .iter()
                    .filter(|leaf| leaf.first_key.p_id <= p_id && p_id <= leaf.last_key.p_id);
                for leaf in leaves {
                    let dir = self.open_leaf_dir(&leaf.leaf_cid)?;
                    let mut handle = None;
                    for (idx, entry) in dir.entries.iter().enumerate() {
                        if entry.row_count == 0
                            || entry.flags & HAS_O_I == 0
                            || entry.p_const.is_some_and(|p| p != p_id)
                        {
                            continue;
                        }
                        let handle = match &mut handle {
                            Some(handle) => handle,
                            None => handle.insert(self.open_leaf_handle_ranged(&leaf.leaf_cid)?),
                        };
                        let batch = handle.load_columns(idx, &projection, RunSortOrder::Psot)?;
                        for row in 0..batch.row_count {
                            if batch.p_id.get_or(row, p_id) != p_id
                                || batch.o_i.get_or(row, LIST_INDEX_NONE) == LIST_INDEX_NONE
                            {
                                continue;
                            }
                            found.members += 1;
                            let owner = batch.s_id.get(row);
                            if last_owner != Some(owner) {
                                owner_lists.clear();
                                last_owner = Some(owner);
                            }
                            let place = batch.o_i.get_or(row, LIST_INDEX_NONE);
                            let (list, position) = ((place >> 32) as u32, place as u32 as i32);
                            if !owner_lists.contains(&list) {
                                owner_lists.push(list);
                                found.lists += 1;
                            }
                            if fluree_db_core::list_index::is_nested(list) {
                                found.inner += u64::from(
                                    fluree_db_core::list_index::Leaf::of(list, position).opens,
                                );
                            }
                        }
                    }
                }
                if found.members > 0 {
                    census.insert(p_id, found);
                }
            }
        }
        let census = Arc::new(census);
        self.list_census.write().insert(g_id, Arc::clone(&census));
        Ok(census)
    }

    /// Whether subject `s_id` has list rows in graph `g_id`'s index. Reads
    /// the directories of the SPOT leaves (GSPO for a pooled graph) holding
    /// its rows and, once per leaf for the store's life, the subject and
    /// position columns of a leaflet flagged as holding list rows. A pooled
    /// leaf's subjects span its graphs, so for a pooled graph a `true` can
    /// come from another graph's list; a `false` is exact.
    pub fn subject_holds_lists(&self, g_id: GraphId, s_id: u64) -> io::Result<bool> {
        use crate::format::run_record_v2::{cmp_v2_g_spot, RunRecordV2};

        let (branch, leaves, order) = if self.is_pooled(g_id) {
            let Some(branch) = self.pool_branch(RunSortOrder::Gspo) else {
                return Ok(false);
            };
            let key = |low: bool| RunRecordV2 {
                s_id: fluree_db_core::subject_id::SubjectId(s_id),
                o_key: if low { 0 } else { u64::MAX },
                p_id: if low { 0 } else { u32::MAX },
                t: if low { 0 } else { u32::MAX },
                o_i: if low { 0 } else { u64::MAX },
                o_type: if low { 0 } else { u16::MAX },
                g_id,
            };
            let leaves = branch.find_leaves_in_range(&key(true), &key(false), cmp_v2_g_spot);
            (branch, leaves, RunSortOrder::Gspo)
        } else {
            let Some(branch) = self.dedicated_branch(g_id, RunSortOrder::Spot) else {
                return Ok(false);
            };
            (
                branch,
                branch.find_leaves_for_subject(s_id),
                RunSortOrder::Spot,
            )
        };
        for leaf in &branch.leaves[leaves] {
            if self
                .leaf_list_subjects(leaf, order)?
                .binary_search(&s_id)
                .is_ok()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The subjects with list rows in leaf `leaf` of an `order` tree, sorted.
    fn leaf_list_subjects(
        &self,
        leaf: &crate::format::branch::LeafEntry,
        order: RunSortOrder,
    ) -> io::Result<Arc<[u64]>> {
        use crate::format::column_block::ColumnId;
        use crate::format::leaflet::flags::HAS_O_I;
        use crate::format::run_record::LIST_INDEX_NONE;
        use crate::read::column_types::{ColumnProjection, ColumnSet};

        if let Some(subjects) = self.leaf_list_subjects.read().get(&leaf.leaf_cid) {
            return Ok(Arc::clone(subjects));
        }
        let dir = self.open_leaf_dir(&leaf.leaf_cid)?;
        let mut columns = ColumnSet::EMPTY;
        columns.insert(ColumnId::SId);
        columns.insert(ColumnId::OI);
        let projection = ColumnProjection {
            output: columns,
            internal: ColumnSet::EMPTY,
        };
        let mut subjects = Vec::new();
        let mut handle = None;
        for (idx, entry) in dir.entries.iter().enumerate() {
            if entry.row_count == 0 || entry.flags & HAS_O_I == 0 {
                continue;
            }
            let handle = match &mut handle {
                Some(handle) => handle,
                None => handle.insert(self.open_leaf_handle_ranged(&leaf.leaf_cid)?),
            };
            let batch = handle.load_columns(idx, &projection, order)?;
            for row in 0..batch.row_count {
                if batch.o_i.get_or(row, LIST_INDEX_NONE) != LIST_INDEX_NONE {
                    subjects.push(batch.s_id.get(row));
                }
            }
        }
        subjects.sort_unstable();
        subjects.dedup();
        let subjects: Arc<[u64]> = subjects.into();
        self.leaf_list_subjects
            .write()
            .insert(leaf.leaf_cid.clone(), Arc::clone(&subjects));
        Ok(subjects)
    }

    /// Subject IRI → id lookups since load that searched a dictionary leaf.
    #[cfg(feature = "test-counters")]
    pub fn subject_reverse_leaf_lookups(&self) -> u64 {
        self.dicts
            .subject_reverse_tree
            .as_ref()
            .map_or(0, |tree| tree.leaf_lookups())
    }

    /// String value → id lookups since load that searched a dictionary leaf.
    #[cfg(feature = "test-counters")]
    pub fn string_reverse_leaf_lookups(&self) -> u64 {
        self.dicts
            .string_reverse_tree
            .as_ref()
            .map_or(0, |tree| tree.leaf_lookups())
    }

    pub fn find_subject_id_by_parts(&self, ns_code: u16, suffix: &str) -> io::Result<Option<u64>> {
        match &self.dicts.subject_reverse_tree {
            Some(tree) => {
                let key =
                    crate::dict::reverse_leaf::subject_reverse_key(ns_code, suffix.as_bytes());
                tree.reverse_lookup(&key)
            }
            None => Ok(None),
        }
    }

    /// [`Self::find_subject_id_by_parts`] for many subjects, reading each
    /// reverse-tree leaf once.
    pub fn find_subject_ids_by_parts(&self, parts: &[(u16, &str)]) -> io::Result<Vec<Option<u64>>> {
        match &self.dicts.subject_reverse_tree {
            Some(tree) => {
                let keys: Vec<Vec<u8>> = parts
                    .iter()
                    .map(|&(ns_code, suffix)| {
                        crate::dict::reverse_leaf::subject_reverse_key(ns_code, suffix.as_bytes())
                    })
                    .collect();
                tree.reverse_lookup_many(keys.iter().map(Vec::as_slice))
            }
            None => Ok(vec![None; parts.len()]),
        }
    }

    /// Find all subject IDs whose suffix starts with `prefix` within a namespace.
    ///
    /// Uses a range scan on the reverse subject tree: scans the key range
    /// `[ns_code || prefix, ns_code || prefix~)` where `~` (0x7E) sorts after
    /// all printable ASCII. Returns the matching `(suffix_bytes, s_id)` pairs.
    pub fn find_subjects_by_prefix(&self, ns_code: u16, prefix: &str) -> io::Result<Vec<u64>> {
        match &self.dicts.subject_reverse_tree {
            Some(tree) => {
                let start_key =
                    crate::dict::reverse_leaf::subject_reverse_key(ns_code, prefix.as_bytes());
                // End key: prefix followed by 0xFF byte (sorts after all valid UTF-8).
                let mut end_suffix = prefix.as_bytes().to_vec();
                end_suffix.push(0xFF);
                let end_key = crate::dict::reverse_leaf::subject_reverse_key(ns_code, &end_suffix);

                let entries = tree.reverse_range_scan(&start_key, &end_key)?;
                Ok(entries.into_iter().map(|(_, id)| id).collect())
            }
            None => Ok(Vec::new()),
        }
    }

    /// Reverse string lookup: value → string_id.
    pub fn find_string_id(&self, value: &str) -> io::Result<Option<u32>> {
        match &self.dicts.string_reverse_tree {
            Some(tree) => tree
                .reverse_lookup(value.as_bytes())
                .map(|opt| opt.map(|id| id as u32)),
            None => Ok(None),
        }
    }

    /// [`Self::find_string_id`] for many values, reading each reverse-tree
    /// leaf once.
    pub fn find_string_ids(&self, values: &[&str]) -> io::Result<Vec<Option<u32>>> {
        match &self.dicts.string_reverse_tree {
            Some(tree) => Ok(tree
                .reverse_lookup_many(values.iter().map(|v| v.as_bytes()))?
                .into_iter()
                .map(|opt| opt.map(|id| id as u32))
                .collect()),
            None => Ok(vec![None; values.len()]),
        }
    }

    /// How the string reverse tree keys values, if there is one.
    pub fn string_key_rules(&self) -> Option<crate::dict::key_scheme::KeyRules<'_>> {
        self.dicts
            .string_reverse_tree
            .as_ref()
            .map(|tree| tree.key_rules())
    }

    /// Find all string IDs whose value starts with `prefix`, in no
    /// particular order.
    ///
    /// Range-scans the reverse string tree over the key ranges its scheme
    /// gives for the prefix; a hashed key matching only the first part of a
    /// long prefix is checked against its value, of which a group holds at
    /// most a few (see [`KeyScheme`]).
    ///
    /// [`KeyScheme`]: crate::dict::key_scheme::KeyScheme
    pub fn find_strings_by_prefix(&self, prefix: &str) -> io::Result<Vec<u32>> {
        let Some(tree) = &self.dicts.string_reverse_tree else {
            return Ok(Vec::new());
        };
        let mut ids = Vec::new();
        for range in tree.key_rules().prefix_ranges(prefix.as_bytes()) {
            // An open range ends just past the tree's last key.
            let end = range.end.unwrap_or_else(|| {
                let mut end = tree
                    .branch()
                    .leaves
                    .last()
                    .map(|leaf| leaf.last_key.clone())
                    .unwrap_or_default();
                end.push(0);
                end
            });
            for id in tree.reverse_range_scan_ids(&range.start, &end)? {
                let Ok(id) = u32::try_from(id) else {
                    continue;
                };
                if !range.check || self.resolve_string_value(id)?.starts_with(prefix) {
                    ids.push(id);
                }
            }
        }
        Ok(ids)
    }

    /// Number of predicates in the persisted dictionary.
    pub fn predicate_count(&self) -> u32 {
        self.dicts.predicates.len()
    }

    /// Build a runtime predicate/datatype ID layer seeded from the persisted root.
    pub fn runtime_small_dicts(&self) -> RuntimeSmallDicts {
        RuntimeSmallDicts::from_seeded_sids(
            (0..self.predicate_count()).filter_map(|p_id| self.predicate_sid(p_id)),
            self.dt_sids().iter().cloned(),
        )
    }

    /// Number of strings in the persisted forward dictionary.
    pub fn string_count(&self) -> u32 {
        self.dicts.string_count
    }

    /// Number of language tags in the persisted dictionary.
    pub fn language_tag_count(&self) -> u16 {
        self.dicts.language_tags.len()
    }

    /// Look up a predicate Sid by p_id, returning the full IRI as a Sid.
    pub fn predicate_sid(&self, p_id: u32) -> Option<Sid> {
        let iri = self.dicts.predicates.resolve(p_id)?;
        Some(self.encode_iri(iri))
    }

    /// Look up a datatype ID by its Sid. Returns `None` if not found.
    pub fn find_dt_id(&self, dt_sid: &Sid) -> Option<u16> {
        self.dicts
            .dt_sids
            .iter()
            .position(|s| s == dt_sid)
            .map(|i| i as u16)
    }

    /// Find the 1-based lang_id for a language tag string. Returns None if not found.
    pub fn resolve_lang_id(&self, tag: &str) -> Option<u16> {
        self.dicts.language_tags.find(tag)
    }

    /// Look up the BCP-47 tag string for a 1-based `lang_id`. Returns
    /// `None` for `lang_id == 0` (sentinel "no literal lang tag") and
    /// for IDs beyond the persisted dictionary.
    pub fn resolve_language_tag(&self, lang_id: u16) -> Option<String> {
        self.dicts
            .language_tags
            .resolve(lang_id)
            .map(std::string::ToString::to_string)
    }

    /// Augment namespace codes with entries from novelty commits.
    ///
    /// Validates namespace bimap uniqueness: a delta entry is rejected
    /// if the code already maps to a different prefix or the prefix already
    /// maps to a different code.
    ///
    /// # Panics
    ///
    /// Returns `Err` on a namespace bimap conflict so the caller
    /// can reject the invalid state rather than crashing the process.
    pub fn augment_namespace_codes(
        &mut self,
        codes: &std::collections::HashMap<u16, String>,
    ) -> io::Result<()> {
        // Validate and collect genuinely new entries using bidirectional checks
        // against both forward (namespace_codes) and reverse (namespace_reverse) maps.
        let mut new_entries: Vec<(u16, String)> = Vec::new();
        for (&code, prefix) in codes {
            // code → prefix direction
            if let Some(existing) = self.dicts.namespace_codes.get(&code) {
                if existing != prefix {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "namespace conflict: code {code} maps to {existing:?} but augment has {prefix:?}"
                        ),
                    ));
                }
                continue; // already present and matching
            }
            // prefix → code direction
            if let Some(&existing_code) = self.dicts.namespace_reverse.get(prefix.as_str()) {
                if existing_code != code {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "namespace conflict: prefix {prefix:?} has code {existing_code} but augment has code {code}"
                        ),
                    ));
                }
                continue; // already present and matching
            }
            new_entries.push((code, prefix.clone()));
        }

        // Apply validated new entries to all three structures. The tables may
        // be shared with the previous store; `make_mut` unshares only when
        // there is something to add.
        if !new_entries.is_empty() {
            // A store shares its dictionaries only with the stores derived
            // from it once it was loaded, and loading is where it is augmented.
            let dicts = Arc::get_mut(&mut self.dicts).ok_or_else(|| {
                io::Error::other("cannot augment the namespaces of a derived index store")
            })?;
            let codes = Arc::make_mut(&mut dicts.namespace_codes);
            let trie = Arc::make_mut(&mut dicts.prefix_trie);
            let reverse = Arc::make_mut(&mut dicts.namespace_reverse);
            for (code, prefix) in new_entries {
                codes.insert(code, prefix.clone());
                if !prefix.is_empty() {
                    trie.insert(&prefix, code);
                }
                reverse.insert(prefix, code);
            }
        }
        Ok(())
    }

    /// Access the namespace codes table.
    pub fn namespace_codes(&self) -> &HashMap<u16, String> {
        &self.dicts.namespace_codes
    }

    /// Access the o_type table.
    pub fn o_type_table(&self) -> &[OTypeTableEntry] {
        &self.o_type_table
    }

    /// Spatial provider map for query context configuration.
    pub fn spatial_provider_map(
        &self,
    ) -> HashMap<String, Arc<dyn crate::wasm_compat::SpatialIndexProvider>> {
        let mut map = HashMap::new();
        for (g_id, gi) in &self.graph_indexes {
            for (p_id, provider) in &gi.spatial {
                let key = format!("{g_id}:{p_id}");
                map.insert(key, Arc::clone(provider));
            }
        }
        map
    }

    /// Fulltext provider map for query context configuration.
    ///
    /// Returns a map keyed by `(g_id, p_id, lang_id)` triple, matching the
    /// `ContextConfig::fulltext_providers` expected type. Each arena is a
    /// language-specific BoW bucket — `@fulltext`-datatype and configured
    /// English content share the same bucket under `"en"`'s dict-assigned
    /// lang_id.
    pub fn fulltext_provider_map(
        &self,
    ) -> HashMap<(GraphId, u32, u16), Arc<crate::arena::fulltext::FulltextArena>> {
        let mut map = HashMap::new();
        for (g_id, gi) in &self.graph_indexes {
            for (&(p_id, lang_id), arena) in &gi.fulltext {
                map.insert((*g_id, p_id, lang_id), Arc::clone(arena));
            }
        }
        map
    }

    /// Returns the IRI prefix for a namespace code.
    pub fn namespace_prefix(&self, ns_code: u16) -> io::Result<String> {
        self.dicts
            .namespace_codes
            .get(&ns_code)
            .cloned()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no namespace prefix for code={ns_code}"),
                )
            })
    }

    /// Number of graphs in the index: `graph_ids().len()` without the walk.
    pub fn graph_count(&self) -> usize {
        self.graph_indexes.len() + self.pool.as_ref().map_or(0, |p| p.unindexed)
    }

    /// Returns all graph IDs present in the index.
    pub fn graph_ids(&self) -> Vec<GraphId> {
        let mut ids: Vec<GraphId> = self.graph_indexes.keys().copied().collect();
        ids.extend(
            self.pooled_graph_ids()
                .iter()
                .filter(|g| !self.graph_indexes.contains_key(g)),
        );
        ids
    }

    /// Lookup graph IRI → `GraphId`. Returns `None` if the IRI is not known.
    pub fn assigned_graph_id(&self, iri: &str) -> Option<GraphId> {
        self.dicts.graphs_reverse.get(iri).copied()
    }

    /// Lookup `GraphId` → graph IRI. Returns `None` if the ID is not known.
    pub fn graph_iri_for_id(&self, g_id: GraphId) -> Option<&str> {
        // graphs_reverse maps IRI→g_id. We need the reverse.
        self.dicts
            .graphs_reverse
            .iter()
            .find(|(_, &id)| id == g_id)
            .map(|(iri, _)| iri.as_str())
    }

    /// Returns an iterator over `(g_id, iri)` pairs for all named graphs.
    pub fn graph_entries(&self) -> Vec<(GraphId, &str)> {
        self.dicts
            .graphs_reverse
            .iter()
            .map(|(iri, &g_id)| (g_id, iri.as_str()))
            .collect()
    }

    /// Write the raw UTF-8 bytes of a string value into the provided buffer.
    ///
    /// Resolves the string ID from the forward dictionary and appends the
    /// bytes to `out`. Returns an error if the string ID is not found.
    pub fn write_string_value_bytes(&self, str_id: u32, out: &mut Vec<u8>) -> io::Result<()> {
        let s = self.resolve_string_value(str_id)?;
        out.extend_from_slice(s.as_bytes());
        Ok(())
    }

    /// Preload dictionary tree leaves into the leaflet cache.
    ///
    /// This is a warm-up optimization: the first query after loading an index
    /// would otherwise pay cold-start I/O to read dict tree leaves from CAS.
    /// Calling this eagerly populates the cache. Returns the number of leaves loaded.
    ///
    /// Returns `Ok(0)` if there is no leaflet cache or no reverse trees to preload.
    pub fn preload_dict_leaves(&self) -> io::Result<usize> {
        // TODO(V3 migration): implement cache warming for dict tree leaves.
        // The V3 format uses lazy ForwardPack readers for forward dicts
        // and CoW trees for reverse dicts. Reverse-tree leaf preloading can be
        // added when cold-start latency is observed in production.
        //
        // Forward-dict page warming is implemented separately in
        // [`Self::prewarm_forward_dicts`], which the server's background warmer
        // calls at startup.
        Ok(0)
    }

    /// Pre-warm forward-dictionary pages (string, subject, then triple-term
    /// packs) into the OS page cache, up to `budget_bytes` total across all
    /// packs. Returns the number of bytes touched.
    ///
    /// The index root and reverse-dict tree readers are already resident after
    /// [`load_from_root_v6`](Self::load_from_root_v6); this targets the forward
    /// packs, which are opened lazily and otherwise load on the first query
    /// that resolves an IRI/string ID. String packs are warmed first (broadest
    /// query impact), then per-namespace subject packs, then triple-term packs.
    /// Warming stops once the budget is exhausted.
    ///
    /// Blocking (page faults / sequential reads) — call from a blocking context
    /// such as `tokio::task::spawn_blocking`, never on the hot async path.
    pub fn prewarm_forward_dicts(&self, budget_bytes: u64) -> u64 {
        let mut warmed = self.dicts.string_forward_packs.prewarm(budget_bytes);
        for reader in self.dicts.subject_forward_packs.values() {
            if warmed >= budget_bytes {
                break;
            }
            warmed += reader.prewarm(budget_bytes - warmed);
        }
        if let Some(terms) = &self.dicts.term_dict {
            if warmed < budget_bytes {
                warmed += terms.prewarm(budget_bytes - warmed);
            }
        }
        warmed
    }

    /// Create a `BinaryGraphView` for a specific graph (no novelty).
    pub fn graph(self: &Arc<Self>, g_id: GraphId) -> BinaryGraphView {
        BinaryGraphView::new(Arc::clone(self), g_id)
    }

    /// Create a novelty-aware `BinaryGraphView` for a specific graph.
    pub fn graph_with_novelty(
        self: &Arc<Self>,
        g_id: GraphId,
        dict_novelty: Option<Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    ) -> BinaryGraphView {
        BinaryGraphView::with_novelty(Arc::clone(self), g_id, dict_novelty)
    }

    /// Find the 1-based lang_id for a language tag string. Returns `None` if not found.
    ///
    /// Delegates to [`resolve_lang_id`](Self::resolve_lang_id).
    pub fn find_lang_id(&self, tag: &str) -> Option<u16> {
        self.resolve_lang_id(tag)
    }

    /// Decode metadata from `lang_id` and `i_val` fields into `FlakeMeta`.
    ///
    /// `lang_id` is 1-based (0 means "no language tag"). `i_val` of `i32::MIN`
    /// means "no list index". Returns `None` if neither language nor index is set.
    pub fn decode_meta(&self, lang_id: u16, i_val: u64) -> Option<FlakeMeta> {
        // language_tags is 0-based; lang_id is 1-based
        let lang = (lang_id != 0)
            .then(|| self.language_tags.get((lang_id as usize).wrapping_sub(1)))
            .flatten();
        FlakeMeta::from_packed(lang.map(String::as_str), i_val)
    }

    /// Decode a value from `(o_type, o_key)` without graph/predicate context.
    ///
    /// This is a convenience wrapper around [`decode_value_v3`](Self::decode_value_v3)
    /// that uses default graph (0) and predicate (0). Arena-backed types
    /// (NumBig, Vector) will fail if they require per-graph/per-predicate arenas,
    /// but dict-backed types (String, IRI, numeric, temporal, etc.) work correctly.
    pub fn decode_value_no_graph(&self, o_type: u16, o_key: u64) -> io::Result<FlakeValue> {
        self.decode_value_v3(o_type, o_key, 0, 0)
    }

    /// Decode a value from `(o_kind, dt_id, lang_id)` fields.
    ///
    /// Converts the triple to `OType` using `OTypeRegistry::builtin_only()`
    /// and delegates to [`decode_value_v3`](Self::decode_value_v3).
    ///
    /// Used by `Binding::EncodedLit` which stores `(o_kind, dt_id, lang_id)`.
    /// The V3 `o_type` a late-materialized `(o_kind, dt_id, lang_id)` triple
    /// resolves to — the same resolution `decode_value_from_kind` performs,
    /// exposed so callers can recover the literal's datatype / language tag
    /// (`resolve_datatype_sid`, `resolve_lang_tag`) without decoding.
    pub fn o_type_from_kind(&self, o_kind: u8, dt_id: u16, lang_id: u16) -> u16 {
        OTypeRegistry::builtin_only()
            .resolve(
                ObjKind::from_u8(o_kind),
                DatatypeDictId::from_u16(dt_id),
                lang_id,
            )
            .as_u16()
    }

    pub fn decode_value_from_kind(
        &self,
        o_kind: u8,
        o_key: u64,
        p_id: u32,
        dt_id: u16,
        lang_id: u16,
        g_id: GraphId,
    ) -> io::Result<FlakeValue> {
        let obj_kind = ObjKind::from_u8(o_kind);
        let registry = OTypeRegistry::builtin_only();
        let o_type = registry.resolve(obj_kind, DatatypeDictId::from_u16(dt_id), lang_id);

        // Handle legacy data where integral doubles were stored as NUM_INT but
        // the property's datatype is float/double. The OType resolves to F64
        // decode, but the key was encoded with encode_i64. Decode as integer
        // and convert to f64 to avoid bit-reinterpretation corruption. (fluree/db-r#142)
        if obj_kind == ObjKind::NUM_INT && o_type.decode_kind() == DecodeKind::F64 {
            let int_val = ObjKey::from_u64(o_key).decode_i64();
            return Ok(FlakeValue::Double(int_val as f64));
        }

        self.decode_value_v3(o_type.as_u16(), o_key, p_id, g_id)
    }
}

#[inline]
fn compare_prefix_suffix_bytes(
    a_prefix: &[u8],
    a_suffix: &[u8],
    b_prefix: &[u8],
    b_suffix: &[u8],
) -> Ordering {
    let a_total = a_prefix.len() + a_suffix.len();
    let b_total = b_prefix.len() + b_suffix.len();
    let n = a_total.min(b_total);

    for i in 0..n {
        let ab = if i < a_prefix.len() {
            a_prefix[i]
        } else {
            a_suffix[i - a_prefix.len()]
        };
        let bb = if i < b_prefix.len() {
            b_prefix[i]
        } else {
            b_suffix[i - b_prefix.len()]
        };
        if ab != bb {
            return ab.cmp(&bb);
        }
    }
    a_total.cmp(&b_total)
}

// ============================================================================
// NsLookup implementation
// ============================================================================

impl NsLookup for BinaryIndexStore {
    fn code_for_prefix(&self, prefix: &str) -> Option<u16> {
        self.dicts.namespace_reverse.get(prefix).copied()
    }

    fn prefix_for_code(&self, code: u16) -> Option<&str> {
        self.dicts
            .namespace_codes
            .get(&code)
            .map(std::string::String::as_str)
    }
}

// ============================================================================
// BinaryGraphView — graph-scoped wrapper
// ============================================================================

/// A vector arena's identity table, built at most once
/// ([`BinaryIndexStore::vector_identity`]).
type IdentityCell = Arc<once_cell::sync::OnceCell<Arc<VectorIdentity>>>;

/// One vector arena's identity table: per handle, the hash of its value
/// ([`fluree_db_core::value::vector_value_hash_f32`], the same function a
/// decoded vector's key hashes with) and its canonical handle, the lowest
/// handle holding an equal vector. 12 bytes per handle; it holds no shards.
pub struct VectorIdentity {
    hashes: Box<[u64]>,
    canonical: Box<[u32]>,
    duplicate_free: bool,
}

impl VectorIdentity {
    fn build(
        arena: &crate::arena::vector::LazyVectorArena,
        cancellation: &fluree_db_core::QueryCancellation,
    ) -> io::Result<Self> {
        /// Vectors between two looks at `cancellation`.
        const CANCEL_CHECK_EVERY: u32 = 1024;
        // It reads every shard: on a residency host, ask for all the missing
        // ones at once rather than fail on each in turn.
        arena.register_missing_shards();
        let len = arena.len() as usize;
        let mut hashes = vec![0u64; len];
        let mut canonical: Vec<u32> = (0..len as u32).collect();
        let mut by_hash: Vec<(u64, u32)> = Vec::with_capacity(len);
        let mut cancelled = None;
        arena.scan_all(|handle, components| {
            if handle % CANCEL_CHECK_EVERY == 0 {
                if let Some(reason) = cancellation.reason() {
                    cancelled = Some(reason);
                    return std::ops::ControlFlow::Break(());
                }
            }
            let hash = fluree_db_core::value::vector_value_hash_f32(components);
            if let Some(slot) = hashes.get_mut(handle as usize) {
                *slot = hash;
                by_hash.push((hash, handle));
            }
            std::ops::ControlFlow::Continue(())
        })?;
        if let Some(reason) = cancelled {
            return Err(io::Error::other(reason));
        }
        by_hash.sort_unstable();
        let mut duplicate_free = true;
        for run in by_hash.chunk_by(|a, b| a.0 == b.0) {
            if run.len() < 2 {
                continue;
            }
            if let Some(reason) = cancellation.reason() {
                return Err(io::Error::other(reason));
            }
            // Handles ascend within a run, so the first equal vector met is
            // the canonical one.
            let mut seen: Vec<(u32, crate::arena::vector::VectorSlice)> = Vec::new();
            for &(_, handle) in run {
                let Some(slice) = arena.lookup_vector(handle)? else {
                    continue;
                };
                match seen
                    .iter()
                    .find(|(_, s)| fluree_db_core::value::vector_eq_f32(s.as_f32(), slice.as_f32()))
                {
                    Some(&(canon, _)) => {
                        canonical[handle as usize] = canon;
                        duplicate_free = false;
                    }
                    None => seen.push((handle, slice)),
                }
            }
        }
        Ok(Self {
            hashes: hashes.into_boxed_slice(),
            canonical: canonical.into_boxed_slice(),
            duplicate_free,
        })
    }

    /// The value hash and canonical handle of `handle`; `None` out of range.
    pub fn of(&self, handle: u32) -> Option<(u64, u32)> {
        Some((
            *self.hashes.get(handle as usize)?,
            *self.canonical.get(handle as usize)?,
        ))
    }

    /// How many handles the table covers: the arena's.
    pub fn len(&self) -> usize {
        self.hashes.len()
    }

    /// Whether the arena holds no handle.
    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Whether no value is held twice: every handle is its own canonical one.
    pub fn duplicate_free(&self) -> bool {
        self.duplicate_free
    }

    /// The table's heap bytes.
    pub fn heap_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.hashes) + std::mem::size_of_val(&*self.canonical)
    }
}

/// The first read failure met while building or comparing a hash-table key.
/// `PartialEq` can't return an error, and counting the pair unequal (or
/// keying a value by its arena handle) would answer wrong, so the failure is
/// recorded here and the operator that owns the table fails the query on its
/// next check. One slot per
/// query: every view the query keys through carries it
/// ([`BinaryGraphView::with_key_read_errors`]), and so does every key read
/// from those views. The first error is kept as is, so a residency miss
/// stays a typed `NeedFetch`.
#[derive(Debug, Default)]
pub struct KeyReadErrors(std::sync::OnceLock<io::Error>);

impl KeyReadErrors {
    /// Record `err`, unless an earlier failure is already recorded.
    pub fn record(&self, err: io::Error) {
        let _ = self.0.set(err);
    }

    /// The first failure recorded, if any.
    pub fn first(&self) -> Option<&io::Error> {
        self.0.get()
    }
}

/// A stored vector as a key: the arena's identity (store, graph, predicate)
/// and handle, its value hash, and how its value is reached ([`ArenaVectorForm`]).
#[derive(Clone, Debug)]
pub struct ArenaVector {
    pub hash: u64,
    pub store_id: u64,
    pub g_id: GraphId,
    pub p_id: u32,
    pub handle: u32,
    pub form: ArenaVectorForm,
}

/// How an [`ArenaVector`] reaches its value.
#[derive(Clone)]
pub enum ArenaVectorForm {
    /// Read without the arena's identity table: a zero-copy slice of its
    /// shard, hashed in place.
    Slice(crate::arena::vector::VectorSlice),
    /// Resolved by the arena's identity table, which gave the hash and the
    /// canonical handle, the lowest handle holding an equal vector. It holds
    /// no shard. Two keys of one arena compare by canonical handle; only a
    /// comparison with another arena's key or a decoded vector, on a hash
    /// match, reads the components ([`ArenaVector::components`]), through the
    /// [`ShardPins`] its graph's keys share.
    Canonical {
        canonical: u32,
        pins: Arc<ShardPins>,
        /// Where a comparison that can't return its read failure records
        /// it: the query's slot, from the view that read the key.
        read_errors: Arc<KeyReadErrors>,
    },
}

/// The shards that comparisons of one query's table-resolved vector keys of
/// a graph have read, shared by those keys. A comparison that reads a
/// vector's components pins its shard here, so later comparisons in that
/// shard reuse it rather than reload it after the shared cache evicts it (a
/// scan in subject order reads handles out of order). The query holds it
/// ([`QueryShardPins`]), so its shards drop when the query and its keys do,
/// whatever other queries still hold. Each shard is pinned at most once, and
/// only shards a comparison needed, so a `DISTINCT` or `GROUP BY` over one
/// tabled predicate pins none.
pub struct ShardPins {
    store: Arc<BinaryIndexStore>,
    g_id: GraphId,
    shards: std::sync::Mutex<
        rustc_hash::FxHashMap<(u32, usize), Arc<crate::arena::vector::VectorShard>>,
    >,
}

impl ShardPins {
    fn new(store: Arc<BinaryIndexStore>, g_id: GraphId) -> Self {
        Self {
            store,
            g_id,
            shards: std::sync::Mutex::default(),
        }
    }

    fn lock(
        &self,
    ) -> std::sync::MutexGuard<
        '_,
        rustc_hash::FxHashMap<(u32, usize), Arc<crate::arena::vector::VectorShard>>,
    > {
        self.shards
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `handle` of `p_id`'s arena, pinning its shard; `None` for a handle
    /// the arena doesn't hold.
    fn slice(
        &self,
        p_id: u32,
        handle: u32,
    ) -> io::Result<Option<crate::arena::vector::VectorSlice>> {
        let Some(arena) = self
            .store
            .graph_indexes
            .get(&self.g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        else {
            return Ok(None);
        };
        let Some((shard_idx, offset)) = arena.shard_of(handle) else {
            return Ok(None);
        };
        let held = self.lock().get(&(p_id, shard_idx)).cloned();
        let shard = match held {
            Some(shard) => shard,
            None => {
                // The load can read from disk; don't hold the lock meanwhile.
                let shard = arena.shard(shard_idx)?;
                Arc::clone(self.lock().entry((p_id, shard_idx)).or_insert(shard))
            }
        };
        Ok(crate::arena::vector::VectorSlice::new(shard, offset))
    }
}

/// One query's [`ShardPins`], per store and graph. One per query: every view
/// the query keys through carries it ([`TermView::with_shard_pins`]), since
/// an operator may key each batch through a fresh view and its keys from
/// every batch compare against each other. A view the query doesn't attach
/// one to has its own.
#[derive(Default)]
pub struct QueryShardPins(
    parking_lot::Mutex<rustc_hash::FxHashMap<(u64, GraphId), Arc<ShardPins>>>,
);

impl QueryShardPins {
    /// The query's pins for `store`'s graph `g_id`.
    fn of_graph(&self, store: &Arc<BinaryIndexStore>, g_id: GraphId) -> Arc<ShardPins> {
        Arc::clone(
            self.0
                .lock()
                .entry((store.store_id(), g_id))
                .or_insert_with(|| Arc::new(ShardPins::new(Arc::clone(store), g_id))),
        )
    }
}

impl std::fmt::Debug for ArenaVectorForm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Slice(slice) => f.debug_tuple("Slice").field(slice).finish(),
            Self::Canonical { canonical, .. } => f
                .debug_struct("Canonical")
                .field("canonical", canonical)
                .finish_non_exhaustive(),
        }
    }
}

impl ArenaVector {
    /// Its canonical handle, when the identity table resolved it.
    pub fn canonical(&self) -> Option<u32> {
        match &self.form {
            ArenaVectorForm::Slice(_) => None,
            ArenaVectorForm::Canonical { canonical, .. } => Some(*canonical),
        }
    }

    /// Whether `self` and `other` are keys of one arena.
    pub fn same_arena(&self, other: &Self) -> bool {
        self.store_id == other.store_id && self.g_id == other.g_id && self.p_id == other.p_id
    }

    /// Its components: the slice it holds, or its arena's, read through its
    /// graph's [`ShardPins`]. `None` if the arena doesn't hold the handle,
    /// which an arena that built a table for it always does.
    pub fn components(&self) -> io::Result<Option<crate::arena::vector::VectorSlice>> {
        match &self.form {
            ArenaVectorForm::Slice(slice) => Ok(Some(slice.clone())),
            ArenaVectorForm::Canonical { pins, .. } => pins.slice(self.p_id, self.handle),
        }
    }

    /// Whether `self` and `other` hold equal vectors (bitwise-equal
    /// components). Keys of one arena that the identity table resolved
    /// compare by canonical handle and read nothing; any other pair compares
    /// components on a hash match, reading them for a key that holds none.
    pub fn same_value(&self, other: &Self) -> io::Result<bool> {
        if self.hash != other.hash {
            return Ok(false);
        }
        if self.same_arena(other) {
            if self.handle == other.handle {
                return Ok(true);
            }
            if let (Some(x), Some(y)) = (self.canonical(), other.canonical()) {
                return Ok(x == y);
            }
        }
        if let (ArenaVectorForm::Slice(x), ArenaVectorForm::Slice(y)) = (&self.form, &other.form) {
            if x.same_slot(y) {
                return Ok(true);
            }
        }
        let (Some(x), Some(y)) = (self.components()?, other.components()?) else {
            return Ok(false);
        };
        Ok(fluree_db_core::value::vector_eq_f32(x.as_f32(), y.as_f32()))
    }

    /// Whether `self` holds the decoded vector `wide`
    /// ([`fluree_db_core::value::vector_eq_f32_f64`]), on a hash match.
    pub fn same_value_as_decoded(&self, wide_hash: u64, wide: &[f64]) -> io::Result<bool> {
        if self.hash != wide_hash {
            return Ok(false);
        }
        Ok(self
            .components()?
            .is_some_and(|slice| fluree_db_core::value::vector_eq_f32_f64(slice.as_f32(), wide)))
    }

    /// The query's read-failure slot this key records into: a key resolved
    /// by the identity table carries one, since only it reads to compare. A
    /// slice key holds its components and never fails a comparison.
    pub fn read_errors(&self) -> Option<&KeyReadErrors> {
        match &self.form {
            ArenaVectorForm::Slice(_) => None,
            ArenaVectorForm::Canonical { read_errors, .. } => Some(read_errors),
        }
    }
}

/// A store's decoder for terms that are the same in every graph: subjects,
/// predicates, string-dictionary values and inline literals, read through the
/// store's dictionaries and, when `dict_novelty` is present, its novelty
/// dictionaries.
///
/// It has no graph. An arena-backed literal (a big number or a vector) is a
/// handle into one graph's arena, so decoding one takes that graph
/// explicitly ([`Self::decode_value_from_kind`]): the literal's own, never
/// the view's.
///
/// When `dict_novelty` is present, all decode methods automatically perform
/// watermark-based routing: IDs at or below the watermark delegate to the
/// persisted store; IDs above the watermark resolve from `DictNovelty`.
/// This makes every caller novelty-safe by default.
///
/// When `dict_novelty` is `None`, all methods delegate straight to the store
/// with zero overhead (single well-predicted branch).
pub struct TermView {
    store: Arc<BinaryIndexStore>,
    dict_novelty: Option<Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    namespace_codes_fallback: Option<Arc<HashMap<u16, String>>>,
    /// Optional fuel tracker. When set, each forward-pack dict touch (a call
    /// into the persisted dictionary that wasn't satisfied by in-memory
    /// novelty) charges 1 fuel = 1000 micro-fuel.
    tracker: Option<fluree_db_core::Tracker>,
    /// Subjects already resolved through this view. A wide result decodes
    /// every subject cell through the dictionaries, and the distinct
    /// subjects are far fewer than the cells; an id names the same node for
    /// the life of the store and novelty window the view holds.
    subject_sids: SubjectMemo<Sid>,
    subject_iris: SubjectMemo<Arc<str>>,
    /// The vector shard this view's keys read last, and that arena's
    /// identity table if it was built. See [`Self::arena_vector`].
    vector_cursor: VectorCursor,
    /// Where keys read from this view record a read failure they can't
    /// return. Its own unless the query attaches its slot
    /// ([`Self::with_key_read_errors`]).
    key_read_errors: Arc<KeyReadErrors>,
    /// Where comparisons of keys read from this view pin the shards they
    /// read. Its own unless the query attaches its pins
    /// ([`Self::with_shard_pins`]).
    shard_pins: Arc<QueryShardPins>,
}

/// A vector arena of a store: its graph and predicate. A [`TermView`] has no
/// graph, and a union of graphs keys vectors of several through one view, so
/// everything its cursor holds is per arena.
type ArenaId = (GraphId, u32);

/// Where a view's vector keys read: the shard read last, by
/// `(arena, shard index)` (a scan reads handles mostly in runs, so a key
/// usually skips the shared cache's probe), and the identity table of the
/// arena read last. One shard only, so the view never holds more of an
/// arena than the cache's eviction allows; a key's own slice keeps its shard
/// for as long as the key lives, and keys share one copy of each shard.
#[derive(Default)]
struct VectorCursor(std::sync::Mutex<VectorCursorInner>);

#[derive(Default)]
struct VectorCursorInner {
    shard: Option<(ArenaId, usize, Arc<crate::arena::vector::VectorShard>)>,
    identity: Option<(ArenaId, Option<Arc<VectorIdentity>>)>,
    /// Every shard this view has handed to a key, weakly: while some key
    /// still holds a shard, a later key reuses that copy rather than load
    /// another once the shared cache has evicted it, so keys never hold more
    /// than one copy of the arena. Holds nothing alive itself.
    handed_out:
        rustc_hash::FxHashMap<(ArenaId, usize), std::sync::Weak<crate::arena::vector::VectorShard>>,
    /// The query's [`ShardPins`] for the graph keyed last, so a key skips
    /// the query's lock.
    pins: Option<(GraphId, Arc<ShardPins>)>,
}

impl VectorCursor {
    fn lock(&self) -> std::sync::MutexGuard<'_, VectorCursorInner> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A [`TermView`] bound to one graph, for a reader of that graph's index:
/// it decodes the graph's own rows by `o_type` ([`Self::decode_value`]) and
/// names its graph ([`Self::g_id`]). Everything else it decodes as its
/// [`TermView`] does.
pub struct BinaryGraphView {
    terms: TermView,
    g_id: GraphId,
}

impl std::ops::Deref for BinaryGraphView {
    type Target = TermView;

    fn deref(&self) -> &TermView {
        &self.terms
    }
}

/// Per-view id-to-name memo, bounded by clearing rather than evicting.
struct SubjectMemo<V>(std::sync::Mutex<rustc_hash::FxHashMap<u64, V>>);

impl<V: Clone> SubjectMemo<V> {
    const MAX_ENTRIES: usize = 1 << 18;

    fn new() -> Self {
        Self(std::sync::Mutex::new(rustc_hash::FxHashMap::default()))
    }

    fn get(&self, s_id: u64) -> Option<V> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&s_id)
            .cloned()
    }

    fn put(&self, s_id: u64, value: V) {
        let mut memo = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if memo.len() >= Self::MAX_ENTRIES {
            memo.clear();
        }
        memo.insert(s_id, value);
    }
}

impl BinaryGraphView {
    pub fn new(store: Arc<BinaryIndexStore>, g_id: GraphId) -> Self {
        Self::with_novelty(store, g_id, None)
    }

    /// Create a novelty-aware graph view.
    ///
    /// When `dict_novelty` is `Some`, decode methods use watermark routing
    /// so that novel string/subject IDs (above the persisted watermark) are
    /// resolved from `DictNovelty` instead of failing with "not found in
    /// forward packs".
    pub fn with_novelty(
        store: Arc<BinaryIndexStore>,
        g_id: GraphId,
        dict_novelty: Option<Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    ) -> Self {
        Self {
            terms: TermView::new(store, dict_novelty),
            g_id,
        }
    }

    /// Attach a fuel tracker ([`TermView::with_tracker`]).
    pub fn with_tracker(mut self, tracker: fluree_db_core::Tracker) -> Self {
        self.terms = self.terms.with_tracker(tracker);
        self
    }

    /// [`TermView::with_namespace_codes_fallback`].
    pub fn with_namespace_codes_fallback(
        mut self,
        namespace_codes_fallback: Option<Arc<HashMap<u16, String>>>,
    ) -> Self {
        self.terms = self
            .terms
            .with_namespace_codes_fallback(namespace_codes_fallback);
        self
    }

    /// [`TermView::with_key_read_errors`].
    pub fn with_key_read_errors(mut self, slot: Arc<KeyReadErrors>) -> Self {
        self.terms = self.terms.with_key_read_errors(slot);
        self
    }

    /// [`TermView::with_shard_pins`].
    pub fn with_shard_pins(mut self, pins: Arc<QueryShardPins>) -> Self {
        self.terms = self.terms.with_shard_pins(pins);
        self
    }

    pub fn g_id(&self) -> GraphId {
        self.g_id
    }

    /// The view's terms, without its graph.
    pub fn terms(&self) -> &TermView {
        &self.terms
    }

    /// [`Self::terms`], by value.
    pub fn into_terms(self) -> TermView {
        self.terms
    }

    /// Decode a value of this graph's rows from `(o_type, o_key)`, an arena
    /// handle through this graph's arena. Novelty-aware when `dict_novelty`
    /// is set: dict-backed types (IriRef, StringDict, JsonArena) route through
    /// watermark checks; all other types delegate directly to the store.
    pub fn decode_value(&self, o_type: u16, o_key: u64, p_id: u32) -> io::Result<FlakeValue> {
        self.terms.decode_value_in(o_type, o_key, p_id, self.g_id)
    }
}

impl TermView {
    /// A decoder over `store`'s dictionaries and, when present, `dict_novelty`.
    pub fn new(
        store: Arc<BinaryIndexStore>,
        dict_novelty: Option<Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    ) -> Self {
        Self {
            store,
            dict_novelty,
            namespace_codes_fallback: None,
            tracker: None,
            subject_sids: SubjectMemo::new(),
            subject_iris: SubjectMemo::new(),
            vector_cursor: VectorCursor::default(),
            key_read_errors: Arc::default(),
            shard_pins: Arc::default(),
        }
    }

    /// Record the read failures of keys read from this view in `slot`, the
    /// query's, so the operators that key through it can fail the query.
    pub fn with_key_read_errors(mut self, slot: Arc<KeyReadErrors>) -> Self {
        self.key_read_errors = slot;
        self
    }

    /// Where keys read from this view record a read failure they can't
    /// return; a caller that builds keys records its own failures here too.
    pub fn key_read_errors(&self) -> &KeyReadErrors {
        &self.key_read_errors
    }

    /// Pin the shards that comparisons of keys read from this view read in
    /// `pins`, the query's, so they drop with the query.
    pub fn with_shard_pins(mut self, pins: Arc<QueryShardPins>) -> Self {
        self.shard_pins = pins;
        self.vector_cursor.lock().pins = None;
        self
    }

    /// Attach a fuel tracker. When set, each forward-pack dict touch (a call
    /// into the persisted dict that didn't short-circuit through novelty)
    /// charges one dict touch (`schedule::DICT_TOUCH_MICRO_FUEL`).
    pub fn with_tracker(mut self, tracker: fluree_db_core::Tracker) -> Self {
        if tracker.is_enabled() {
            self.tracker = Some(tracker);
        }
        self
    }

    #[inline]
    fn charge_dict_touch(&self) -> io::Result<()> {
        if let Some(t) = &self.tracker {
            t.consume_fuel(fluree_db_core::tracking::schedule::DICT_TOUCH_MICRO_FUEL)
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Provide snapshot-derived namespace codes for novelty subject decoding when
    /// the attached store predates a namespace-adding commit.
    pub fn with_namespace_codes_fallback(
        mut self,
        namespace_codes_fallback: Option<Arc<HashMap<u16, String>>>,
    ) -> Self {
        self.namespace_codes_fallback = namespace_codes_fallback;
        self
    }

    pub fn namespace_codes_fallback(&self) -> Option<Arc<HashMap<u16, String>>> {
        self.namespace_codes_fallback.clone()
    }

    /// A provisional triple-term handle's term, from dictionary novelty;
    /// `None` for an indexed handle.
    fn novelty_term(
        dn: &fluree_db_core::dict_novelty::DictNovelty,
        handle: u64,
    ) -> Option<io::Result<FlakeValue>> {
        let index = fluree_db_core::triple_term::novelty_term_index(handle)?;
        Some(
            dn.terms
                .resolve(index)
                .map(|term| FlakeValue::TripleTerm(Box::new(term.clone())))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("provisional triple-term handle {handle:#x} not in novelty"),
                    )
                }),
        )
    }

    /// [`BinaryGraphView::decode_value`] for graph `g_id`'s rows.
    fn decode_value_in(
        &self,
        o_type: u16,
        o_key: u64,
        p_id: u32,
        g_id: GraphId,
    ) -> io::Result<FlakeValue> {
        let ot = OType::from_u16(o_type);
        let kind = ot.decode_kind();
        if let Some(ref dn) = self.dict_novelty {
            if dn.is_initialized() {
                match kind {
                    DecodeKind::IriRef => {
                        if let Some(sid) = self.resolve_novel_subject_sid(dn, o_key) {
                            return Ok(FlakeValue::Ref(sid));
                        }
                    }
                    DecodeKind::StringDict => {
                        if let Some(s) = self.resolve_novel_string(dn, o_key as u32) {
                            return Ok(FlakeValue::String(s));
                        }
                    }
                    DecodeKind::JsonArena => {
                        if let Some(s) = self.resolve_novel_string(dn, o_key as u32) {
                            return Ok(FlakeValue::Json(s));
                        }
                    }
                    DecodeKind::TripleTermDict => {
                        if let Some(term) = Self::novelty_term(dn, o_key) {
                            return term;
                        }
                    }
                    DecodeKind::Duration => {
                        // Generic durations are string-dict-backed; an overlay
                        // row can carry a novelty string id (the canonical
                        // lexical interned by an unrelated novelty string),
                        // which the store's base-only resolve cannot see.
                        if let Some(s) = self.resolve_novel_string(dn, o_key as u32) {
                            return Ok(match fluree_db_core::temporal::Duration::parse(&s) {
                                Ok(d) => FlakeValue::Duration(Box::new(d)),
                                Err(_) => FlakeValue::String(s),
                            });
                        }
                    }
                    _ => {} // Non-dict types: straight to store
                }
            }
        }
        // Charge a dict touch only when the value is dict-backed (not inline-
        // encoded) and we didn't already satisfy it from novelty above.
        if matches!(
            kind,
            DecodeKind::IriRef
                | DecodeKind::StringDict
                | DecodeKind::JsonArena
                | DecodeKind::Duration
        ) {
            self.charge_dict_touch()?;
        }
        self.store.decode_value_v3(o_type, o_key, p_id, g_id)
    }

    /// Decode a value from `(o_kind, dt_id, lang_id)` fields. Novelty-aware.
    ///
    /// `arena_g_id` is the graph whose arena an arena-backed literal (a big
    /// number or a vector) indexes: the literal's own, as it was bound. Every
    /// other kind ignores it and carries [`NO_ARENA_GRAPH`]; an arena-backed
    /// literal that carries it has no graph to be read through, and is an
    /// error rather than a value read from some graph's arena.
    ///
    /// See [`BinaryIndexStore::decode_value_from_kind`] for the persisted path.
    pub fn decode_value_from_kind(
        &self,
        o_kind: u8,
        o_key: u64,
        p_id: u32,
        dt_id: u16,
        lang_id: u16,
        arena_g_id: GraphId,
    ) -> io::Result<FlakeValue> {
        if arena_g_id == NO_ARENA_GRAPH
            && (o_kind == ObjKind::NUM_BIG.as_u8() || o_kind == ObjKind::VECTOR_ID.as_u8())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("an arena-backed literal (kind {o_kind:#x}, handle {o_key}) has no graph"),
            ));
        }
        let novelty_initialized = self
            .dict_novelty
            .as_ref()
            .is_some_and(|dn| dn.is_initialized());
        if let Some(ref dn) = self.dict_novelty {
            if dn.is_initialized() {
                // Route dict-backed ObjKinds through watermark checks.
                if o_kind == ObjKind::REF_ID.as_u8() {
                    if let Some(sid) = self.resolve_novel_subject_sid(dn, o_key) {
                        return Ok(FlakeValue::Ref(sid));
                    }
                } else if o_kind == ObjKind::LEX_ID.as_u8() {
                    if let Some(s) = self.resolve_novel_string(dn, o_key as u32) {
                        return Ok(FlakeValue::String(s));
                    }
                } else if o_kind == ObjKind::JSON_ID.as_u8() {
                    if let Some(s) = self.resolve_novel_string(dn, o_key as u32) {
                        return Ok(FlakeValue::Json(s));
                    }
                } else if o_kind == ObjKind::TRIPLE_TERM.as_u8() {
                    if let Some(term) = Self::novelty_term(dn, o_key) {
                        return term;
                    }
                }
            }
        }
        // Charge a dict touch for dict-backed ObjKinds when novelty didn't satisfy.
        if o_kind == ObjKind::REF_ID.as_u8()
            || o_kind == ObjKind::LEX_ID.as_u8()
            || o_kind == ObjKind::JSON_ID.as_u8()
        {
            self.charge_dict_touch()?;
        }
        let result = self
            .store
            .decode_value_from_kind(o_kind, o_key, p_id, dt_id, lang_id, arena_g_id);
        if let Err(err) = &result {
            tracing::debug!(
                arena_g_id,
                o_kind,
                o_key,
                p_id,
                dt_id,
                lang_id,
                has_dict_novelty = self.dict_novelty.is_some(),
                novelty_initialized,
                error = %err,
                "TermView decode_value_from_kind failed"
            );
        }
        result
    }

    /// Resolve a subject ID to its full IRI string. Novelty-aware.
    pub fn resolve_subject_iri(&self, s_id: u64) -> io::Result<String> {
        if let Some(iri) = self.subject_iris.get(s_id) {
            return Ok(iri.to_string());
        }
        let iri = self.resolve_subject_iri_uncached(s_id)?;
        self.subject_iris.put(s_id, Arc::from(iri.as_str()));
        Ok(iri)
    }

    fn resolve_subject_iri_uncached(&self, s_id: u64) -> io::Result<String> {
        if let Some(ref dn) = self.dict_novelty {
            if dn.is_initialized() {
                if let Some(result) = self.resolve_novel_subject_iri(dn, s_id) {
                    if let Err(err) = &result {
                        tracing::debug!(
                            s_id,
                            error = %err,
                            "TermView novelty subject lookup failed"
                        );
                    }
                    return result;
                }
            }
        }
        // Persisted-store path: this is a forward-pack touch. Charge fuel.
        self.charge_dict_touch()?;
        let result = self.store.resolve_subject_iri(s_id).or_else(|store_err| {
            let Some(dn) = self.dict_novelty.as_ref() else {
                return Err(store_err);
            };
            match dn.subjects.resolve_subject(s_id) {
                Some((ns_code, suffix)) => self.subject_iri_from_parts(ns_code, suffix),
                None => Err(store_err),
            }
        });
        if let Err(err) = &result {
            tracing::debug!(
                s_id,
                has_dict_novelty = self.dict_novelty.is_some(),
                error = %err,
                "TermView persisted subject lookup failed"
            );
        }
        result
    }

    /// Resolve a subject ID to a `Sid`. Novelty-aware.
    ///
    /// More efficient than `resolve_subject_iri` + `encode_iri` because the
    /// novelty path returns `Sid::new(ns_code, suffix)` directly without
    /// building the full IRI string or doing a prefix trie lookup.
    pub fn resolve_subject_sid(&self, s_id: u64) -> io::Result<Sid> {
        if let Some(sid) = self.subject_sids.get(s_id) {
            return Ok(sid);
        }
        let sid = self.resolve_subject_sid_uncached(s_id)?;
        self.subject_sids.put(s_id, sid.clone());
        Ok(sid)
    }

    fn resolve_subject_sid_uncached(&self, s_id: u64) -> io::Result<Sid> {
        if let Some(ref dn) = self.dict_novelty {
            if dn.is_initialized() {
                if let Some(sid) = self.resolve_novel_subject_sid(dn, s_id) {
                    return Ok(sid);
                }
            }
        }
        // Persisted forward-pack lookup; charge before the I/O.
        self.charge_dict_touch()?;
        let (ns_code, suffix) = self.store.resolve_subject_parts(s_id)?;
        self.store.subject_sid_of_parts(ns_code, suffix)
    }

    pub fn store(&self) -> &BinaryIndexStore {
        &self.store
    }

    /// `handle` of graph `g_id`'s vector arena for `p_id`, as a key: the
    /// arena the literal was read from, which it carries (`arena_g_id`), never
    /// a graph the view assumes. When the arena's identity table is built, the
    /// key is the table's hash and canonical handle, and no shard is read.
    /// Otherwise it is a zero-copy slice of its shard, hashed in place with
    /// the same function. This never builds the table: a small query would
    /// pay for the whole arena. `None` for a handle the arena does not hold,
    /// such as a novelty handle. A literal that carries no graph
    /// ([`NO_ARENA_GRAPH`]) is an error, as in [`Self::decode_value_from_kind`].
    pub fn arena_vector(
        &self,
        g_id: GraphId,
        p_id: u32,
        handle: u32,
    ) -> io::Result<Option<ArenaVector>> {
        if g_id == NO_ARENA_GRAPH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("a vector literal (handle {handle} of p_id {p_id}) has no graph"),
            ));
        }
        let arena_id = (g_id, p_id);
        let mut cursor = self.vector_cursor.lock();
        if !matches!(&cursor.identity, Some((id, _)) if *id == arena_id) {
            cursor.identity = Some((arena_id, self.store.built_vector_identity(g_id, p_id)));
        }
        // With the identity table built, the key is its hash and canonical
        // handle: no shard is read or held, and the arena isn't looked up.
        if let Some((hash, canonical)) = cursor
            .identity
            .as_ref()
            .and_then(|(_, identity)| identity.as_ref()?.of(handle))
        {
            let pins = match cursor.pins.as_ref().filter(|(g, _)| *g == g_id) {
                Some((_, pins)) => Arc::clone(pins),
                None => {
                    let pins = self.shard_pins.of_graph(&self.store, g_id);
                    cursor.pins = Some((g_id, Arc::clone(&pins)));
                    pins
                }
            };
            drop(cursor);
            return Ok(Some(ArenaVector {
                hash,
                store_id: self.store.store_id(),
                g_id,
                p_id,
                handle,
                form: ArenaVectorForm::Canonical {
                    canonical,
                    pins,
                    read_errors: Arc::clone(&self.key_read_errors),
                },
            }));
        }
        let Some(arena) = self
            .store
            .graph_indexes
            .get(&g_id)
            .and_then(|gi| gi.vectors.get(&p_id))
        else {
            return Ok(None);
        };
        let Some((shard_idx, offset)) = arena.shard_of(handle) else {
            return Ok(None);
        };
        let held = cursor
            .shard
            .as_ref()
            .filter(|(id, i, _)| *id == arena_id && *i == shard_idx)
            .map(|(_, _, shard)| Arc::clone(shard));
        let held = held.or_else(|| {
            cursor
                .handed_out
                .get(&(arena_id, shard_idx))
                .and_then(std::sync::Weak::upgrade)
        });
        let shard = match held {
            Some(shard) => shard,
            None => {
                // The load can read from disk; don't hold the cursor meanwhile.
                drop(cursor);
                let shard = arena.shard(shard_idx)?;
                cursor = self.vector_cursor.lock();
                cursor
                    .handed_out
                    .insert((arena_id, shard_idx), Arc::downgrade(&shard));
                shard
            }
        };
        if !matches!(&cursor.shard, Some((id, i, _)) if *id == arena_id && *i == shard_idx) {
            cursor.shard = Some((arena_id, shard_idx, Arc::clone(&shard)));
        }
        drop(cursor);
        let Some(slice) = crate::arena::vector::VectorSlice::new(shard, offset) else {
            return Ok(None);
        };
        Ok(Some(ArenaVector {
            hash: fluree_db_core::value::vector_value_hash_f32(slice.as_f32()),
            store_id: self.store.store_id(),
            g_id,
            p_id,
            handle,
            form: ArenaVectorForm::Slice(slice),
        }))
    }

    pub fn clone_store(&self) -> Arc<BinaryIndexStore> {
        Arc::clone(&self.store)
    }

    /// Check whether this view has DictNovelty attached.
    pub fn has_dict_novelty(&self) -> bool {
        self.dict_novelty.is_some()
    }

    /// The novelty dictionary this view resolves novel ids through.
    pub fn dict_novelty(&self) -> Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>> {
        self.dict_novelty.as_ref()
    }

    /// Whether `s_id` was assigned by the store's own dictionary, not by
    /// novelty: at or below its namespace's persisted watermark.
    pub fn is_persisted_subject_id(&self, s_id: u64) -> bool {
        use fluree_db_core::subject_id::SubjectId;
        let Some(dn) = self.dict_novelty.as_ref() else {
            return true;
        };
        let sid64 = SubjectId::from_u64(s_id);
        sid64.local_id() <= dn.subjects.watermark_for_ns(sid64.ns_code())
    }

    // ── Internal watermark helpers ──────────────────────────────────────

    /// If `s_id` is above the watermark for its namespace, resolve from
    /// DictNovelty to a `Sid` directly (no IRI string allocation, no prefix
    /// trie lookup). Returns `None` if the ID is persisted (below watermark).
    #[inline]
    fn resolve_novel_subject_sid(
        &self,
        dn: &fluree_db_core::dict_novelty::DictNovelty,
        s_id: u64,
    ) -> Option<Sid> {
        use fluree_db_core::subject_id::SubjectId;
        let sid64 = SubjectId::from_u64(s_id);
        let wm = dn.subjects.watermark_for_ns(sid64.ns_code());
        if sid64.local_id() <= wm {
            return None; // Persisted — let the store handle it
        }
        // Novel — resolve (ns_code, suffix) directly to Sid.
        // This avoids format!("{prefix}{suffix}") + encode_iri() trie lookup.
        dn.subjects
            .resolve_subject(s_id)
            .map(|(ns_code, suffix)| Sid::new(ns_code, suffix))
    }

    /// If `s_id` is above the watermark, resolve from DictNovelty to a full
    /// IRI string. Returns `None` if the ID is persisted (below watermark).
    ///
    /// Use `resolve_novel_subject_sid` when you need a `Sid` (avoids the
    /// prefix concatenation).
    #[inline]
    fn resolve_novel_subject_iri(
        &self,
        dn: &fluree_db_core::dict_novelty::DictNovelty,
        s_id: u64,
    ) -> Option<io::Result<String>> {
        use fluree_db_core::subject_id::SubjectId;
        let sid64 = SubjectId::from_u64(s_id);
        let wm = dn.subjects.watermark_for_ns(sid64.ns_code());
        if sid64.local_id() <= wm {
            return None; // Persisted — let the store handle it
        }
        // Not in DictNovelty either — fall through to the store.
        dn.subjects
            .resolve_subject(s_id)
            .map(|(ns_code, suffix)| self.subject_iri_from_parts(ns_code, suffix))
    }

    /// Match persisted subject decoding: EMPTY and OVERFLOW names already
    /// contain the full IRI and need no namespace-table entry.
    pub fn subject_iri_from_parts(&self, ns_code: u16, suffix: &str) -> io::Result<String> {
        if namespaces::is_full_iri(ns_code) {
            return Ok(suffix.to_owned());
        }
        self.namespace_prefix(ns_code)
            .map(|prefix| format!("{prefix}{suffix}"))
    }

    pub fn namespace_prefix(&self, ns_code: u16) -> io::Result<String> {
        match self.store.namespace_prefix(ns_code) {
            Ok(prefix) => Ok(prefix),
            Err(err) => self
                .namespace_codes_fallback
                .as_ref()
                .and_then(|codes| codes.get(&ns_code).cloned())
                .ok_or(err),
        }
    }

    /// If `str_id` is above the string watermark, resolve from DictNovelty.
    /// Returns `None` if the ID is persisted (below watermark).
    #[inline]
    fn resolve_novel_string(
        &self,
        dn: &fluree_db_core::dict_novelty::DictNovelty,
        str_id: u32,
    ) -> Option<String> {
        if str_id <= dn.strings.watermark() {
            return None; // Persisted — let the store handle it
        }
        dn.strings
            .resolve_string(str_id)
            .map(std::string::ToString::to_string)
    }
}

// ============================================================================
// Dict loading (reuses V5 infrastructure)
// ============================================================================

/// Build the dictionary set from an IndexRoot.
///
/// This mirrors the dict-loading portion of `BinaryIndexStore::load_from_root_v5`
/// but takes fields from `IndexRoot`. The dict infrastructure is identical
/// (same `DictRefs`, same pack/tree formats).
async fn build_dictionary_set(
    cs: Arc<dyn ContentStore>,
    root: &IndexRoot,
    leaflet_cache: Option<&Arc<LeafletCache>>,
    prev: Option<&DictionarySet>,
    written: Option<&WrittenObjects>,
) -> io::Result<DictionarySet> {
    let started = Instant::now();
    // Predicates (inline in root).
    let (predicates, predicate_reverse) = {
        let mut dict = PredicateDict::new();
        let mut rev = HashMap::with_capacity(root.predicate_sids.len());
        for (p_id, (ns_code, suffix)) in root.predicate_sids.iter().enumerate() {
            let prefix = root.namespace_codes.get(ns_code).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("predicate[{p_id}]: unknown ns_code {ns_code}"),
                )
            })?;
            let iri = format!("{prefix}{suffix}");
            dict.get_or_insert(&iri);
            rev.insert(iri, p_id as u32);
        }
        (dict, rev)
    };

    // Subject forward packs.
    let phase = Instant::now();
    let mut subject_forward_packs = std::collections::BTreeMap::new();
    for (ns_code, ns_refs) in &root.dict_refs.forward_packs.subject_fwd_ns_packs {
        let reader = ForwardPackReader::from_pack_refs_reusing(
            Arc::clone(&cs),
            ns_refs,
            KIND_SUBJECT_FWD,
            *ns_code,
            prev.and_then(|p| p.subject_forward_packs.get(ns_code)),
        )
        .await?
        .with_page_cache(leaflet_cache.cloned());
        subject_forward_packs.insert(*ns_code, reader);
    }
    let subject_forward_us = phase.elapsed().as_micros() as u64;

    // Subject reverse tree.
    let phase = Instant::now();
    let subject_reverse_tree = Some(
        DictTreeReader::from_refs_reusing(
            &cs,
            &root.dict_refs.subject_reverse,
            leaflet_cache,
            prev.and_then(|p| p.subject_reverse_tree.as_ref()),
            written,
        )
        .await?,
    );
    let subject_reverse_us = phase.elapsed().as_micros() as u64;

    // String forward packs.
    let phase = Instant::now();
    let string_forward_packs = ForwardPackReader::from_pack_refs_reusing(
        Arc::clone(&cs),
        &root.dict_refs.forward_packs.string_fwd_packs,
        KIND_STRING_FWD,
        0,
        prev.map(|p| &p.string_forward_packs),
    )
    .await?
    .with_page_cache(leaflet_cache.cloned());
    let string_forward_us = phase.elapsed().as_micros() as u64;

    // String reverse tree.
    let phase = Instant::now();
    let string_reverse_tree = Some(
        DictTreeReader::from_refs_reusing(
            &cs,
            &root.dict_refs.string_reverse,
            leaflet_cache,
            prev.and_then(|p| p.string_reverse_tree.as_ref()),
            written,
        )
        .await?,
    );
    let string_reverse_us = phase.elapsed().as_micros() as u64;
    let phase = Instant::now();

    // Triple-term dictionary (optional section).
    let term_dict = match &root.term_dict {
        Some(refs) => Some(
            TermDictReader::from_refs_reusing(
                Arc::clone(&cs),
                refs,
                leaflet_cache,
                prev.and_then(|p| p.term_dict.as_ref()),
                written,
            )
            .await?,
        ),
        None => None,
    };

    // Namespace codes: shared with the previous store when it already holds
    // every entry of the root's table. Codes are never reassigned within a
    // ledger, and the previous store's extras (codes the snapshot augmented
    // it with after its root) are exactly what `augment_namespace_codes`
    // would add back after this load, so the shared table ends up identical
    // to a rebuilt one. A publish rarely adds a namespace, so this is the
    // common case.
    let carried = prev.filter(|p| {
        root.namespace_codes
            .iter()
            .all(|(code, prefix)| p.namespace_codes.get(code) == Some(prefix))
    });
    let (namespace_codes, namespace_reverse, prefix_trie) = match carried {
        Some(p) => (
            Arc::clone(&p.namespace_codes),
            Arc::clone(&p.namespace_reverse),
            Arc::clone(&p.prefix_trie),
        ),
        None => {
            let namespace_codes: HashMap<u16, String> = root
                .namespace_codes
                .iter()
                .map(|(&k, v)| (k, v.clone()))
                .collect();
            let namespace_reverse: HashMap<String, u16> = namespace_codes
                .iter()
                .map(|(&code, prefix)| (prefix.clone(), code))
                .collect();
            let prefix_trie = PrefixTrie::from_namespace_codes(&namespace_codes);
            (
                Arc::new(namespace_codes),
                Arc::new(namespace_reverse),
                Arc::new(prefix_trie),
            )
        }
    };

    // Language tags.
    let mut language_tags = LanguageTagDict::new();
    for tag in &root.language_tags {
        language_tags.get_or_insert(Some(tag));
    }

    // Datatype SIDs.
    if root.datatype_iris.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "index root missing datatype_iris",
        ));
    }
    let dt_sids: Vec<Sid> = root
        .datatype_iris
        .iter()
        .map(|iri| {
            encode_registered(
                iri,
                root.ns_split_mode,
                |prefix| namespace_reverse.get(prefix).copied(),
                || table_full(&namespace_codes),
            )
        })
        .collect();

    // Graph IRIs → GraphId (1-based).
    //
    // `IndexRoot.graph_iris` is stored 0-based in the root (vector index),
    // but all query/index code treats `GraphId` as 1-based:
    // - g_id=0 is the default graph (not present in `graph_iris`)
    // - g_id=1 is `#txn-meta`
    // - g_id=2 is `#config`
    // - g_id>=3 are user named graphs
    let graphs_reverse: HashMap<String, GraphId> = root
        .graph_iris
        .iter()
        .enumerate()
        .map(|(idx, iri)| (iri.to_string(), (idx as GraphId) + 1))
        .collect();

    // Subject count from watermarks.
    let subject_count = root.subject_watermarks.iter().sum::<u64>() as u32;

    tracing::debug!(
        target: "fluree::open",
        subject_packs = subject_forward_packs.values().map(ForwardPackReader::pack_count).sum::<usize>(),
        string_packs = string_forward_packs.pack_count(),
        subject_forward_us,
        subject_reverse_us,
        string_forward_us,
        string_reverse_us,
        tables_us = phase.elapsed().as_micros() as u64,
        total_us = started.elapsed().as_micros() as u64,
        "dictionary load phases"
    );

    Ok(DictionarySet {
        predicates,
        predicate_reverse,
        graphs_reverse,
        subject_forward_packs,
        subject_reverse_tree,
        string_forward_packs,
        string_reverse_tree,
        term_dict,
        subject_count,
        string_count: root.string_watermark,
        namespace_codes,
        namespace_reverse,
        prefix_trie,
        language_tags,
        dt_sids,
    })
}

// ============================================================================
// Arena loading (reuses V5 infrastructure)
// ============================================================================

/// Per-graph arenas (before injection into GraphIndex).
struct LoadedArenas {
    numbig: HashMap<u32, crate::arena::numbig::NumBigArena>,
    vectors: HashMap<u32, crate::arena::vector::LazyVectorArena>,
    spatial: HashMap<u32, Arc<dyn crate::wasm_compat::SpatialIndexProvider>>,
    /// Keyed by `(p_id, lang_id)` — one bucket per language on each property.
    fulltext: HashMap<(u32, u16), Arc<crate::arena::fulltext::FulltextArena>>,
}

/// Load per-graph specialty arenas from GraphArenaRefs.
async fn load_per_graph_arenas(
    cs: Arc<dyn ContentStore>,
    graph_arenas: &[crate::format::wire_helpers::GraphArenaRefs],
    leaflet_cache: Option<&Arc<LeafletCache>>,
) -> io::Result<HashMap<GraphId, LoadedArenas>> {
    let mut result = HashMap::new();

    for ga in graph_arenas {
        let mut numbig = HashMap::new();
        for nb in &ga.numbig {
            let phase = Instant::now();
            let fetched: Vec<_> = {
                use futures::stream::{StreamExt, TryStreamExt};
                let fetches: Vec<_> = nb
                    .chunks
                    .iter()
                    .map(|chunk| {
                        let cs = Arc::clone(&cs);
                        let cid = chunk.cid.clone();
                        async move { cs.get(&cid).await }
                    })
                    .collect();
                futures::stream::iter(fetches)
                    .buffered(crate::arena::numbig::NUMBIG_CHUNK_FETCH_WIDTH)
                    .try_collect()
                    .await
                    .map_err(storage_io_error)?
            };
            let mut chunks = Vec::with_capacity(nb.chunks.len());
            for (chunk, bytes) in nb.chunks.iter().zip(fetched) {
                let held = crate::arena::numbig::numbig_entry_count(&bytes)?;
                if chunk.entries != 0 && held != chunk.entries {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "NumBig chunk {} of g_id={}, p_id={} holds {held} entries, \
                             its root names {}",
                            chunk.cid, ga.g_id, nb.p_id, chunk.entries
                        ),
                    ));
                }
                chunks.push(bytes);
            }
            let read_us = phase.elapsed().as_micros() as u64;
            let phase = Instant::now();
            let arena = crate::arena::numbig::read_numbig_arena_from_chunks(
                chunks.iter().map(|bytes| &bytes[..]),
            )?;
            tracing::debug!(
                target: "fluree::open",
                g_id = ga.g_id,
                p_id = nb.p_id,
                chunks = chunks.len(),
                bytes = chunks.iter().map(|b| b.len()).sum::<usize>(),
                read_us,
                decode_us = phase.elapsed().as_micros() as u64,
                "NumBig arena loaded"
            );
            numbig.insert(nb.p_id, arena);
        }

        let mut vectors = HashMap::new();
        for entry in &ga.vectors {
            let manifest_bytes = cs.get(&entry.manifest).await.map_err(storage_io_error)?;
            let manifest = crate::arena::vector::read_vector_manifest(&manifest_bytes)?;

            let shard_sources: Vec<_> = entry
                .shards
                .iter()
                .map(|shard_cid| crate::arena::vector::ShardSource::new(shard_cid.clone()))
                .collect();

            // LazyVectorArena needs a LeafletCache for shard caching and
            // an optional ContentStore for remote shard fetching.
            let shard_cache = leaflet_cache
                .cloned()
                .unwrap_or_else(|| Arc::new(LeafletCache::with_max_mb(64)));
            let arena = crate::arena::vector::LazyVectorArena::new(
                manifest,
                shard_sources,
                shard_cache,
                Some(Arc::clone(&cs)),
            );
            vectors.insert(entry.p_id, arena);
        }

        // Spatial and fulltext arenas.
        #[allow(unused_mut)]
        let mut spatial = HashMap::new();
        // Spatial search is unsupported on wasm32 (s2 geometry stack is
        // native-only); the provider map stays empty. SEAM(wasm).
        #[cfg(not(target_arch = "wasm32"))]
        for sp_ref in &ga.spatial {
            let root_bytes = cs.get(&sp_ref.root_cid).await.map_err(storage_io_error)?;
            let spatial_root: fluree_db_spatial::SpatialIndexRoot =
                serde_json::from_slice(&root_bytes).map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("spatial root: {e}"))
                })?;

            // Pre-fetch all spatial blobs, keyed by digest_hex.
            let mut blob_cache: HashMap<String, Vec<u8>> = HashMap::new();
            for cid in [&sp_ref.manifest, &sp_ref.arena]
                .into_iter()
                .chain(sp_ref.leaflets.iter())
            {
                let bytes = cs.get(cid).await.map_err(storage_io_error)?;
                blob_cache.insert(cid.address_digest(), bytes.into_vec());
            }
            let blob_cache = Arc::new(blob_cache);

            let snapshot =
                fluree_db_spatial::SpatialIndexSnapshot::load_from_cas(spatial_root, move |hash| {
                    blob_cache.get(hash).cloned().ok_or_else(|| {
                        fluree_db_spatial::SpatialError::ChunkNotFound(hash.to_string())
                    })
                })
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("spatial snapshot load: {e}"),
                    )
                })?;
            let provider: Arc<dyn crate::wasm_compat::SpatialIndexProvider> =
                Arc::new(fluree_db_spatial::EmbeddedSpatialProvider::new(snapshot));
            spatial.insert(sp_ref.p_id, provider);
        }

        let mut fulltext = HashMap::new();
        for ft_ref in &ga.fulltext {
            let bytes = cs.get(&ft_ref.arena_cid).await.map_err(storage_io_error)?;
            let arena = crate::arena::fulltext::FulltextArena::decode(&bytes)?;
            fulltext.insert((ft_ref.p_id, ft_ref.lang_id), Arc::new(arena));
        }

        result.insert(
            ga.g_id,
            LoadedArenas {
                numbig,
                vectors,
                spatial,
                fulltext,
            },
        );
    }

    Ok(result)
}

// ============================================================================
// ContentStoreRangeFetcher
// ============================================================================

/// Sync-safe range fetcher backed by a `ContentStore`.
///
/// Bridges async `ContentStore::get_range()` to the synchronous cursor world
/// using the same thread-spawn + `Handle::block_on()` pattern proven in
/// `BinaryIndexStore::get_leaf_bytes_sync()`.
struct ContentStoreRangeFetcher {
    cs: Arc<dyn ContentStore>,
}

impl ContentStoreRangeFetcher {
    fn new(cs: Arc<dyn ContentStore>) -> Self {
        Self { cs }
    }
}

impl super::leaf_access::RangeReadFetcher for ContentStoreRangeFetcher {
    fn fetch_range(&self, id: &ContentId, range: std::ops::Range<u64>) -> io::Result<Vec<u8>> {
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        if self.cs.miss_register().is_some() {
            return self.fetch_range_resident(id, range);
        }
        self.fetch_range_native(id, range)
    }
}

impl ContentStoreRangeFetcher {
    /// Residency mode: whole blobs live in the residency tier; serve the
    /// range as a subslice copy with the same EOF-truncation semantics as
    /// the native positional read. A miss surfaces as `NeedFetch` for the
    /// whole blob (recorded in the miss register).
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn fetch_range_resident(
        &self,
        id: &ContentId,
        range: std::ops::Range<u64>,
    ) -> io::Result<Vec<u8>> {
        let bytes = super::need_fetch::resident_or_need_fetch(
            self.cs.as_ref(),
            id,
            super::need_fetch::FetchKind::IndexLeaf,
        )?;
        let len = bytes.len() as u64;
        let start = range.start.min(len) as usize;
        let end = range.end.min(len) as usize;
        Ok(bytes[start..end].to_vec())
    }

    /// Only leaves the store does not serve locally reach this fetcher:
    /// local ones are opened whole, or have their directory decoded in
    /// place. A remote store's disk cache serves the range from its copy.
    fn fetch_range_native(
        &self,
        id: &ContentId,
        range: std::ops::Range<u64>,
    ) -> io::Result<Vec<u8>> {
        let cs = Arc::clone(&self.cs);
        let cid = id.clone();
        let timeout = cas_sync_timeout();
        run_sync_on_runtime(async move {
            let fut = cs.get_range(&cid, range.clone());
            if let Some(dur) = timeout {
                tokio::time::timeout(dur, fut)
                    .await
                    .map_err(|_| {
                        io::Error::other(format!(
                            "CAS range fetch timed out after {}ms (cid={}, range={:?})",
                            dur.as_millis(),
                            cid,
                            range
                        ))
                    })?
                    .map_err(|e| io::Error::other(format!("CAS range fetch failed: {e}")))
            } else {
                fut.await
                    .map_err(|e| io::Error::other(format!("CAS range fetch failed: {e}")))
            }
        })
    }
}

/// Range reads of a leaf from a local source: synchronous, so never over
/// the sync→async bridge. The leaf's history sidecar is read from its own
/// source, opened once per handle, or from what the store serves for it.
struct LocalSourceFetcher {
    leaf_cid: ContentId,
    source: Arc<dyn fluree_db_core::RangeSource>,
    cs: Arc<dyn ContentStore>,
    #[allow(clippy::type_complexity)]
    sidecar: std::sync::OnceLock<(ContentId, Option<Arc<dyn fluree_db_core::RangeSource>>)>,
}

impl LocalSourceFetcher {
    fn new(
        leaf_cid: ContentId,
        source: Arc<dyn fluree_db_core::RangeSource>,
        cs: Arc<dyn ContentStore>,
    ) -> Self {
        Self {
            leaf_cid,
            source,
            cs,
            sidecar: std::sync::OnceLock::new(),
        }
    }
}

impl super::leaf_access::RangeReadFetcher for LocalSourceFetcher {
    fn fetch_range(&self, id: &ContentId, range: std::ops::Range<u64>) -> io::Result<Vec<u8>> {
        if *id == self.leaf_cid {
            return self.source.read_range(range).map_err(storage_io_error);
        }
        let sidecar = match self.sidecar.get() {
            Some((sidecar_id, source)) if sidecar_id == id => source.clone(),
            _ => {
                let opened = self.cs.get_local_ranged(id).map_err(storage_io_error)?;
                let _ = self.sidecar.set((id.clone(), opened.clone()));
                opened
            }
        };
        if let Some(source) = sidecar {
            return source.read_range(range).map_err(storage_io_error);
        }
        if let Some(bytes) = self.cs.get_local(id).map_err(storage_io_error)? {
            let len = bytes.len() as u64;
            let start = range.start.min(len) as usize;
            let end = range.end.min(len).max(range.start.min(len)) as usize;
            return Ok(bytes[start..end].to_vec());
        }
        ContentStoreRangeFetcher::new(Arc::clone(&self.cs)).fetch_range(id, range)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The gate on a single-flight load that cannot finish until another
    /// task runs: the leader's load [`passes`](Self::pass) it, and the
    /// helper of [`lead_and_wait_beside_a_lifo_task`] opens it.
    #[derive(Debug, Default)]
    pub(crate) struct Gate {
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl Gate {
        /// Report that the load started, then wait to be let through.
        pub(crate) async fn pass(&self) {
            self.started.notify_one();
            self.release.notified().await;
        }
    }

    /// A remote content store whose every `get` passes `gate` first. It holds
    /// nothing locally, so each read is a remote fetch.
    #[derive(Debug, Default)]
    pub(crate) struct GatedStore {
        pub(crate) inner: fluree_db_core::MemoryContentStore,
        pub(crate) gate: Arc<Gate>,
    }

    #[async_trait::async_trait]
    impl fluree_db_core::ContentStore for GatedStore {
        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }
        async fn get(&self, id: &ContentId) -> fluree_db_core::Result<ContentBytes> {
            self.gate.pass().await;
            self.inner.get(id).await
        }
        async fn put(
            &self,
            kind: fluree_db_core::ContentKind,
            bytes: &[u8],
        ) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }
        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }
        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }
        fn get_local(&self, _id: &ContentId) -> fluree_db_core::Result<Option<ContentBytes>> {
            Ok(None)
        }
    }

    /// Regression harness for a waiter on a single-flight load stranding
    /// its worker's LIFO task. `lead` and `wait` are first calls on one cold
    /// cell whose load passes `gate`. On a 2-worker runtime, `lead` starts
    /// the load; then `wait` wakes the helper that opens `gate`, landing it
    /// in its own worker's LIFO slot, and blocks on the same cell before
    /// yielding. A waiter that parks its worker outright leaves the helper
    /// unstealable: the load never finishes, both calls hang, and the other
    /// worker sits idle. Returns both calls' results; a watchdog turns a
    /// hang into a failure.
    pub(crate) fn lead_and_wait_beside_a_lifo_task<T: Send + 'static>(
        gate: Arc<Gate>,
        lead: impl FnOnce() -> T + Send + 'static,
        wait: impl FnOnce() -> T + Send + 'static,
    ) -> (T, T) {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let found = rt.block_on(async move {
                let (wake, mut woken) = tokio::sync::mpsc::unbounded_channel::<()>();
                let helper = {
                    let gate = Arc::clone(&gate);
                    tokio::spawn(async move {
                        woken.recv().await;
                        gate.release.notify_one();
                    })
                };
                // Let the helper reach its `recv` first, so the wake below
                // is what schedules it.
                tokio::task::yield_now().await;
                let leader = tokio::spawn(async move { lead() });
                gate.started.notified().await;
                let waiter = tokio::spawn(async move {
                    wake.send(()).unwrap();
                    wait()
                });
                let (a, b, _) = tokio::join!(leader, waiter, helper);
                (a.unwrap(), b.unwrap())
            });
            let _ = tx.send(found);
        });
        rx.recv_timeout(std::time::Duration::from_secs(10))
            .unwrap_or_else(|_| {
                panic!(
                    "a waiter on a single-flight load stranded its worker's LIFO task, \
                     and the leader's load never finished (regression)"
                )
            })
    }

    /// A caller waiting on another's decode of the value tables leaves the
    /// task in its worker's LIFO slot free to run, when the decode's
    /// dictionary reads need it (see [`lead_and_wait_beside_a_lifo_task`]).
    #[test]
    fn a_waiter_on_the_value_table_decode_does_not_strand_its_workers_lifo_task() {
        use fluree_db_core::ContentKind;
        let store = Arc::new(BinaryIndexStore::empty());
        let root = ContentId::new(ContentKind::IndexRoot, b"root-a");
        let gate = Arc::new(Gate::default());
        let leader = {
            let (store, root, gate) = (Arc::clone(&store), root.clone(), Arc::clone(&gate));
            move || {
                store.decoded_value_counts(&root, || {
                    run_sync_on_runtime(async move {
                        gate.pass().await;
                        Ok(())
                    })
                    .ok()
                    .map(|()| Arc::new(ValueCountsByPredicate::new()))
                })
            }
        };
        let waiter = {
            let store = Arc::clone(&store);
            move || store.decoded_value_counts(&root, || panic!("decoded twice"))
        };
        let (a, b) = lead_and_wait_beside_a_lifo_task(gate, leader, waiter);
        assert!(Arc::ptr_eq(&a.unwrap(), &b.unwrap()));
    }

    /// A store decodes its root's value tables once, and another root's
    /// each time without keeping them.
    #[test]
    fn value_tables_decode_once_for_the_stores_root() {
        use fluree_db_core::ContentKind;
        let store = BinaryIndexStore::empty();
        let root = ContentId::new(ContentKind::IndexRoot, b"root-a");
        let other = ContentId::new(ContentKind::IndexRoot, b"root-b");
        let decodes = std::sync::atomic::AtomicUsize::new(0);
        let decode = || {
            decodes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(Arc::new(ValueCountsByPredicate::new()))
        };
        let first = store.decoded_value_counts(&root, decode).unwrap();
        let again = store.decoded_value_counts(&root, decode).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(decodes.load(std::sync::atomic::Ordering::Relaxed), 1);
        store.decoded_value_counts(&other, decode).unwrap();
        store.decoded_value_counts(&other, decode).unwrap();
        assert_eq!(decodes.load(std::sync::atomic::Ordering::Relaxed), 3);
    }

    /// A lazy arena of `shards`, each a shard of capacity `capacity`, over
    /// files in `dir`.
    fn vector_arena_of(
        dir: &std::path::Path,
        capacity: u32,
        dims: u16,
        shards: &[Vec<Vec<f32>>],
    ) -> crate::arena::vector::LazyVectorArena {
        vector_arena_cached(
            dir,
            capacity,
            dims,
            shards,
            Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024)),
        )
    }

    /// [`vector_arena_of`] reading through `cache`.
    fn vector_arena_cached(
        _dir: &std::path::Path,
        capacity: u32,
        dims: u16,
        shards: &[Vec<Vec<f32>>],
        cache: Arc<LeafletCache>,
    ) -> crate::arena::vector::LazyVectorArena {
        let store = crate::arena::vector::tests::test_store();
        vector_arena_in(store, capacity, dims, shards, cache).0
    }

    /// [`vector_arena_cached`] with its shards in `store`, and their ids.
    fn vector_arena_in(
        store: Arc<dyn fluree_db_core::ContentStore>,
        capacity: u32,
        dims: u16,
        shards: &[Vec<Vec<f32>>],
        cache: Arc<LeafletCache>,
    ) -> (
        crate::arena::vector::LazyVectorArena,
        Vec<fluree_db_core::ContentId>,
    ) {
        use crate::arena::vector::tests::write_test_shard_in;
        use crate::arena::vector::{ShardInfo, VectorManifest};
        let mut sources = Vec::new();
        let mut infos = Vec::new();
        let mut cids = Vec::new();
        for (i, vectors) in shards.iter().enumerate() {
            let refs: Vec<&[f32]> = vectors.iter().map(Vec::as_slice).collect();
            let source = write_test_shard_in(store.as_ref(), dims, &refs);
            cids.push(source.cid.clone());
            sources.push(source);
            infos.push(ShardInfo {
                cas: format!("s{i}"),
                count: vectors.len() as u32,
            });
        }
        let manifest = VectorManifest {
            version: 1,
            dims,
            dtype: "f32".to_string(),
            normalized: false,
            shard_capacity: capacity,
            total_count: shards.iter().map(|v| v.len() as u32).sum(),
            shards: infos,
        };
        let arena =
            crate::arena::vector::LazyVectorArena::new(manifest, sources, cache, Some(store));
        (arena, cids)
    }

    /// A view of graph 0 of a store holding `arena` as predicate `p_id`'s
    /// vector arena.
    fn view_with_vector_arena(
        p_id: u32,
        arena: crate::arena::vector::LazyVectorArena,
    ) -> BinaryGraphView {
        view_with_vector_arenas(vec![(p_id, arena)])
    }

    /// A view of graph 0 of a store holding each `(p_id, arena)` as that
    /// predicate's vector arena.
    fn view_with_vector_arenas(
        arenas: Vec<(u32, crate::arena::vector::LazyVectorArena)>,
    ) -> BinaryGraphView {
        let store = store_with_vector_arenas(arenas.into_iter().map(|(p, a)| (0, p, a)).collect());
        BinaryGraphView::new(Arc::new(store), 0)
    }

    /// A store holding each `(g_id, p_id, arena)` as that graph's vector
    /// arena for that predicate.
    fn store_with_vector_arenas(
        arenas: Vec<(GraphId, u32, crate::arena::vector::LazyVectorArena)>,
    ) -> BinaryIndexStore {
        let mut store = BinaryIndexStore::empty();
        let mut graphs: HashMap<GraphId, GraphIndex> = HashMap::new();
        for (g_id, p_id, arena) in arenas {
            graphs
                .entry(g_id)
                .or_insert_with(|| GraphIndex {
                    orders: HashMap::new(),
                    order_cids: HashMap::new(),
                    numbig: HashMap::new(),
                    vectors: HashMap::new(),
                    spatial: HashMap::new(),
                    fulltext: HashMap::new(),
                })
                .vectors
                .insert(p_id, arena);
        }
        for (g_id, gi) in graphs {
            store.graph_indexes.insert(g_id, Arc::new(gi));
        }
        store
    }

    fn slice_of(key: &ArenaVector) -> &crate::arena::vector::VectorSlice {
        match &key.form {
            ArenaVectorForm::Slice(slice) => slice,
            ArenaVectorForm::Canonical { .. } => panic!("expected a slice key: {key:?}"),
        }
    }

    /// Two keys over one shard share one loaded copy of it, even after the
    /// shared cache has evicted it between them: the view reuses the copy an
    /// earlier key still holds rather than load a second.
    #[test]
    fn vector_keys_over_an_evicted_shard_share_one_copy() {
        let dir = std::env::temp_dir().join("fluree_vector_keys_shared_shard");
        std::fs::create_dir_all(&dir).unwrap();
        let shards: Vec<Vec<Vec<f32>>> = (0..2)
            .map(|s| (0..2).map(|i| vec![s as f32, i as f32]).collect())
            .collect();
        let cache = Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024));
        let arena = vector_arena_cached(&dir, 2, 2, &shards, Arc::clone(&cache));
        let view = view_with_vector_arena(7, arena);
        let first = view.arena_vector(0, 7, 0).unwrap().unwrap();
        // Move the view's cursor to the other shard, then evict everything.
        let _other = view.arena_vector(0, 7, 2).unwrap().unwrap();
        cache.invalidate_all();
        let again = view.arena_vector(0, 7, 1).unwrap().unwrap();
        assert_eq!(slice_of(&again).as_f32(), &[0.0, 1.0]);
        assert!(
            slice_of(&first).same_shard(slice_of(&again)),
            "a second key over shard 0 loaded another copy of it"
        );
        drop((first, again));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A key's hash doesn't depend on whether the identity table is built,
    /// and keys compare by value with the table, without it, and with one
    /// key from each side (a query that keyed some rows before another built
    /// the table), for every pair of handles of an arena with repeats.
    #[test]
    fn vector_keys_agree_with_and_without_the_identity_table() {
        let dir = std::env::temp_dir().join("fluree_vector_keys_table_on_off");
        std::fs::create_dir_all(&dir).unwrap();
        // Eight handles over three shards; values repeat within and across
        // shards, and include `-0.0` beside `0.0`.
        let values: [[f32; 2]; 8] = [
            [1.0, 0.0],
            [0.5, 0.5],
            [1.0, 0.0],
            [-0.0, 1.0],
            [0.0, 1.0],
            [0.5, 0.5],
            [0.25, 0.75],
            [1.0, 0.0],
        ];
        let shards: Vec<Vec<Vec<f32>>> = values
            .chunks(3)
            .map(|c| c.iter().map(|v| v.to_vec()).collect())
            .collect();
        let arena = vector_arena_of(&dir, 3, 2, &shards);
        let view = view_with_vector_arena(7, arena);
        let off: Vec<ArenaVector> = (0..8)
            .map(|h| view.arena_vector(0, 7, h).unwrap().unwrap())
            .collect();
        assert!(off.iter().all(|k| k.canonical().is_none()));

        let table = view
            .store()
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        assert!(!table.duplicate_free());
        // A fresh view, as a later query has, sees the built table.
        let view = BinaryGraphView::new(view.clone_store(), 0);
        let on: Vec<ArenaVector> = (0..8)
            .map(|h| view.arena_vector(0, 7, h).unwrap().unwrap())
            .collect();
        let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        for i in 0..8 {
            assert_eq!(off[i].hash, on[i].hash, "handle {i}'s hash");
            for j in 0..8 {
                let same = bits(&values[i]) == bits(&values[j]);
                assert_eq!(
                    on[i].canonical() == on[j].canonical(),
                    same,
                    "handles {i} and {j}"
                );
                assert_eq!(on[i].same_value(&on[j]).unwrap(), same, "{i} {j} with");
                assert_eq!(off[i].same_value(&off[j]).unwrap(), same, "{i} {j} without");
                assert_eq!(on[i].same_value(&off[j]).unwrap(), same, "{i} {j} mixed");
                assert_eq!(off[i].same_value(&on[j]).unwrap(), same, "{i} {j} mixed");
                if same {
                    assert_eq!(off[i].hash, off[j].hash);
                }
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Concurrent first callers share one build of an arena's identity table
    /// rather than each read the arena.
    #[test]
    fn concurrent_first_callers_build_the_identity_table_once() {
        let dir = std::env::temp_dir().join("fluree_vector_identity_built_once");
        std::fs::create_dir_all(&dir).unwrap();
        // Enough vectors that a build outlasts the callers' start.
        let shards: Vec<Vec<Vec<f32>>> = (0..8)
            .map(|s| {
                (0..4096)
                    .map(|i| vec![s as f32, i as f32, 0.5, 0.25])
                    .collect()
            })
            .collect();
        let arena = vector_arena_of(&dir, 4096, 4, &shards);
        let store = store_with_vector_arenas(vec![(0, 7, arena)]);
        let callers = 8;
        let start = std::sync::Barrier::new(callers);
        let tables: Vec<Arc<VectorIdentity>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..callers)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        store
                            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
                            .unwrap()
                            .unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(
            store
                .identity_builds
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert!(tables.iter().all(|t| Arc::ptr_eq(t, &tables[0])));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A caller waiting on another's build of an identity table leaves the
    /// task in its worker's LIFO slot free to run, when the build's remote
    /// shard reads need it (see [`lead_and_wait_beside_a_lifo_task`]).
    #[test]
    fn a_waiter_on_an_identity_table_build_does_not_strand_its_workers_lifo_task() {
        let cs = Arc::new(GatedStore::default());
        let shards = vec![vec![vec![1.0, 0.0], vec![0.5, 0.5]]];
        let cache = Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024));
        let (arena, _) = vector_arena_in(
            Arc::clone(&cs) as Arc<dyn fluree_db_core::ContentStore>,
            2,
            2,
            &shards,
            cache,
        );
        let store = Arc::new(store_with_vector_arenas(vec![(0, 7, arena)]));
        let build = |store: Arc<BinaryIndexStore>| {
            move || {
                store
                    .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
                    .unwrap()
                    .unwrap()
            }
        };
        let (a, b) = lead_and_wait_beside_a_lifo_task(
            Arc::clone(&cs.gate),
            build(Arc::clone(&store)),
            build(Arc::clone(&store)),
        );
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(
            store
                .identity_builds
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    /// With the identity table built, keying a vector reads no shard: every
    /// handle keys, and keys of the arena compare by value, with the shard
    /// files gone and the cache empty. Only a comparison that needs
    /// components (here against a decoded vector) reads the arena, and its
    /// failure surfaces rather than reading as an answer.
    #[test]
    fn vector_keys_read_no_shard_once_the_identity_table_is_built() {
        let values: [[f32; 2]; 5] = [[1.0, 0.0], [0.5, 0.5], [1.0, 0.0], [0.0, 1.0], [0.5, 0.5]];
        let shards: Vec<Vec<Vec<f32>>> = values
            .chunks(2)
            .map(|c| c.iter().map(|v| v.to_vec()).collect())
            .collect();
        let cache = Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024));
        // Shards of their own, so dropping them leaves every other test's.
        let store = Arc::new(fluree_db_core::MemoryContentStore::new());
        let (arena, cids) = vector_arena_in(
            Arc::clone(&store) as Arc<dyn fluree_db_core::ContentStore>,
            2,
            2,
            &shards,
            Arc::clone(&cache),
        );
        let view = view_with_vector_arena(7, arena);
        let table = view
            .store()
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();

        cache.invalidate_all();
        for cid in &cids {
            use fluree_db_core::ContentStore;
            futures::executor::block_on(store.release(cid)).unwrap();
        }
        let view = BinaryGraphView::new(view.clone_store(), 0);
        let keys: Vec<ArenaVector> = (0..5)
            .map(|h| {
                view.arena_vector(0, 7, h)
                    .unwrap_or_else(|e| panic!("handle {h} read its shard: {e}"))
                    .unwrap()
            })
            .collect();
        let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        for (h, key) in keys.iter().enumerate() {
            assert_eq!(
                Some((key.hash, key.canonical().unwrap())),
                table.of(h as u32)
            );
            for (g, other) in keys.iter().enumerate() {
                assert_eq!(
                    key.same_value(other).unwrap(),
                    bits(&values[h]) == bits(&values[g]),
                    "handles {h} and {g}"
                );
            }
        }
        let decoded = [1.0f64, 0.0];
        let decoded_hash = fluree_db_core::value::vector_value_hash(&decoded);
        assert!(
            keys[0]
                .same_value_as_decoded(decoded_hash, &decoded)
                .is_err(),
            "a comparison that needs the components reads them"
        );
    }

    /// Comparisons of table-resolved keys pin the shards they read, shared by
    /// a query's keys across its views (an operator may key each batch
    /// through a fresh view): after the shared cache evicts a shard, a later
    /// comparison in it reuses the copy an earlier one read rather than load
    /// another, so a join whose matches jump between shards loads each once.
    #[test]
    fn tabled_vector_key_comparisons_share_the_shards_they_read() {
        let dir = std::env::temp_dir().join("fluree_vector_keys_pinned_reads");
        std::fs::create_dir_all(&dir).unwrap();
        let shards: Vec<Vec<Vec<f32>>> = (0..2)
            .map(|s| (0..2).map(|i| vec![s as f32, i as f32]).collect())
            .collect();
        let cache = Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024));
        let arena = vector_arena_cached(&dir, 2, 2, &shards, Arc::clone(&cache));
        let view = view_with_vector_arena(7, arena);
        view.store()
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        let store = view.clone_store();
        let query = Arc::new(QueryShardPins::default());
        // Each key through its own view, as a batch-at-a-time operator has.
        let keys: Vec<ArenaVector> = (0..4)
            .map(|h| {
                BinaryGraphView::new(Arc::clone(&store), 0)
                    .with_shard_pins(Arc::clone(&query))
                    .arena_vector(0, 7, h)
                    .unwrap()
                    .unwrap()
            })
            .collect();
        let first = keys[0].components().unwrap().unwrap();
        // Read the other shard, then evict everything.
        let _other = keys[2].components().unwrap().unwrap();
        cache.invalidate_all();
        drop(first);
        let again = keys[1].components().unwrap().unwrap();
        assert_eq!(again.as_f32(), &[0.0, 1.0]);
        cache.invalidate_all();
        assert!(
            keys[0].components().unwrap().unwrap().same_shard(&again),
            "a second read of shard 0 loaded another copy of it"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The shards a query's comparisons pin drop when that query's keys do,
    /// though another query still holds keys of the same graph.
    #[test]
    fn a_query_holds_no_pins_once_it_ends() {
        let dir = std::env::temp_dir().join("fluree_vector_pins_per_query");
        std::fs::create_dir_all(dir.join("a")).unwrap();
        std::fs::create_dir_all(dir.join("b")).unwrap();
        let a = vec![vec![vec![1.0f32, 0.0], vec![0.5, 0.5]]];
        let b = vec![vec![vec![0.5f32, 0.5], vec![1.0, 0.0]]];
        let view = view_with_vector_arenas(vec![
            (7, vector_arena_of(&dir.join("a"), 2, 2, &a)),
            (8, vector_arena_of(&dir.join("b"), 2, 2, &b)),
        ]);
        let store = view.clone_store();
        store
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        store
            .vector_identity(0, 8, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        let query_view = || {
            BinaryGraphView::new(Arc::clone(&store), 0)
                .with_shard_pins(Arc::new(QueryShardPins::default()))
        };
        let pins_of = |key: &ArenaVector| match &key.form {
            ArenaVectorForm::Canonical { pins, .. } => Arc::downgrade(pins),
            ArenaVectorForm::Slice(_) => panic!("a tabled key"),
        };

        // A later query keys the graph and is still running.
        let later = query_view();
        let later_key = later.arena_vector(0, 7, 1).unwrap().unwrap();

        // A query's comparison across the two arenas reads, and pins, both
        // vectors' shards.
        let earlier = query_view();
        let x = earlier.arena_vector(0, 7, 1).unwrap().unwrap();
        let y = earlier.arena_vector(0, 8, 0).unwrap().unwrap();
        assert!(x.same_value(&y).unwrap());
        let pinned = pins_of(&x);
        assert_eq!(pinned.upgrade().unwrap().lock().len(), 2);

        drop((x, y, earlier));
        assert!(
            pinned.upgrade().is_none(),
            "the ended query's pinned shards outlive it"
        );
        assert!(pins_of(&later_key).upgrade().unwrap().lock().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Keys of two arenas whose tables are both built compare components on
    /// a hash match: an equal vector in each arena is one value wherever it
    /// sits, since canonical handles only name values within one arena.
    #[test]
    fn vector_keys_of_two_tabled_arenas_compare_components() {
        let dir = std::env::temp_dir().join("fluree_vector_keys_two_arenas");
        std::fs::create_dir_all(dir.join("a")).unwrap();
        std::fs::create_dir_all(dir.join("b")).unwrap();
        let a = vec![vec![vec![1.0f32, 0.0], vec![0.5, 0.5]]];
        let b = vec![vec![vec![0.5f32, 0.5], vec![1.0, 0.0], vec![0.25, 0.25]]];
        let view = view_with_vector_arenas(vec![
            (7, vector_arena_of(&dir.join("a"), 2, 2, &a)),
            (8, vector_arena_of(&dir.join("b"), 3, 2, &b)),
        ]);
        view.store()
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        view.store()
            .vector_identity(0, 8, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        let view = BinaryGraphView::new(view.clone_store(), 0);
        let ka: Vec<ArenaVector> = (0..2)
            .map(|h| view.arena_vector(0, 7, h).unwrap().unwrap())
            .collect();
        let kb: Vec<ArenaVector> = (0..3)
            .map(|h| view.arena_vector(0, 8, h).unwrap().unwrap())
            .collect();
        assert!(ka.iter().chain(&kb).all(|k| k.canonical().is_some()));
        for (i, x) in ka.iter().enumerate() {
            for (j, y) in kb.iter().enumerate() {
                let same = a[0][i] == b[0][j];
                assert_eq!(x.same_value(y).unwrap(), same, "7/{i} against 8/{j}");
                assert_eq!(y.same_value(x).unwrap(), same, "8/{j} against 7/{i}");
                if same {
                    assert_eq!(x.hash, y.hash);
                }
            }
        }
        // `[1.0, 0.0]` is canonical handle 0 of one arena and 1 of the other.
        assert_eq!((ka[0].canonical(), kb[1].canonical()), (Some(0), Some(1)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One predicate's vector arenas in two graphs, keyed through one view
    /// (as a union of graphs keys them): a handle keys the value of the graph
    /// the literal carries, so one handle in each graph holding different
    /// vectors is two keys, and equal vectors in the two graphs are one
    /// value. Reading the graphs alternately, the view's cursor never answers
    /// one graph's key from the other's shard or identity table, with the
    /// tables built or not. A literal with no graph is refused.
    #[test]
    fn vector_keys_are_read_from_the_graph_the_literal_carries() {
        let dir = std::env::temp_dir().join("fluree_vector_keys_two_graphs");
        std::fs::create_dir_all(dir.join("g1")).unwrap();
        std::fs::create_dir_all(dir.join("g2")).unwrap();
        let g1 = vec![vec![vec![1.0f32, 0.0], vec![0.5, 0.5]]];
        let g2 = vec![vec![vec![0.5f32, 0.5], vec![0.25, 0.75]]];
        let store = Arc::new(store_with_vector_arenas(vec![
            (1, 7, vector_arena_of(&dir.join("g1"), 2, 2, &g1)),
            (2, 7, vector_arena_of(&dir.join("g2"), 2, 2, &g2)),
        ]));
        let values = |g_id: GraphId| if g_id == 1 { &g1[0] } else { &g2[0] };
        for tabled in [false, true] {
            if tabled {
                store
                    .vector_identity(1, 7, &fluree_db_core::QueryCancellation::disabled())
                    .unwrap()
                    .unwrap();
                store
                    .vector_identity(2, 7, &fluree_db_core::QueryCancellation::disabled())
                    .unwrap()
                    .unwrap();
            }
            let view = TermView::new(Arc::clone(&store), None);
            let mut keys = Vec::new();
            for handle in 0..2u32 {
                for g_id in [1, 2] {
                    let key = view.arena_vector(g_id, 7, handle).unwrap().unwrap();
                    assert_eq!(key.canonical().is_some(), tabled);
                    let read = key.components().unwrap().unwrap();
                    assert_eq!(
                        read.as_f32(),
                        values(g_id)[handle as usize].as_slice(),
                        "graph {g_id} handle {handle}, tabled {tabled}"
                    );
                    keys.push((g_id, handle, key));
                }
            }
            for (ga, ha, a) in &keys {
                for (gb, hb, b) in &keys {
                    let same = values(*ga)[*ha as usize] == values(*gb)[*hb as usize];
                    assert_eq!(
                        a.same_value(b).unwrap(),
                        same,
                        "{ga}/{ha} against {gb}/{hb}, tabled {tabled}"
                    );
                    if same {
                        assert_eq!(a.hash, b.hash);
                    }
                }
            }
        }
        let view = TermView::new(store, None);
        let err = view
            .arena_vector(NO_ARENA_GRAPH, 7, 0)
            .expect_err("a vector literal with no graph");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A residency host's vector arena of `shards` shards of two vectors
    /// each, all stored in `store` and none resident, with the store's miss
    /// register as its resident tier.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn residency_vector_arena(
        store: &Arc<crate::read::need_fetch::tests::MissInjectingStore>,
        shards: u32,
    ) -> crate::arena::vector::LazyVectorArena {
        use crate::arena::vector::tests::write_test_shard_in;
        use crate::arena::vector::{LazyVectorArena, ShardInfo, VectorManifest};
        let (mut sources, mut infos) = (Vec::new(), Vec::new());
        for i in 0..shards {
            let vectors: Vec<Vec<f32>> = (0..2).map(|j| vec![i as f32, j as f32]).collect();
            let refs: Vec<&[f32]> = vectors.iter().map(Vec::as_slice).collect();
            sources.push(write_test_shard_in(&store.inner, 2, &refs));
            infos.push(ShardInfo {
                cas: format!("s{i}"),
                count: 2,
            });
        }
        let manifest = VectorManifest {
            version: 1,
            dims: 2,
            dtype: "f32".to_string(),
            normalized: false,
            shard_capacity: 2,
            total_count: 2 * shards,
            shards: infos,
        };
        let cs: Arc<dyn ContentStore> = Arc::clone(store) as Arc<dyn ContentStore>;
        LazyVectorArena::new(
            manifest,
            sources,
            Arc::new(LeafletCache::with_max_bytes(10 * 1024 * 1024)),
            Some(cs),
        )
    }

    /// Run `read` until it stops failing for want of a fetch, fetching what
    /// each failure recorded: the retry rounds it took, and its answer.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn with_fetch_rounds<T>(
        store: &Arc<crate::read::need_fetch::tests::MissInjectingStore>,
        max_rounds: u32,
        mut read: impl FnMut() -> io::Result<T>,
    ) -> (u32, T) {
        use crate::read::need_fetch::{NeedFetch, RetryBudget};
        let mut rounds = 0;
        loop {
            match read() {
                Ok(answer) => return (rounds, answer),
                Err(err) => {
                    assert!(NeedFetch::from_io_error(&err).is_some(), "{err}");
                    rounds += 1;
                    assert!(rounds <= max_rounds, "the read never completed");
                    let fetched = run_sync_on_runtime({
                        let store = Arc::clone(store);
                        async move { RetryBudget::default().after_error(store.as_ref(), 4).await }
                    })
                    .unwrap();
                    assert!(fetched, "a retry round fetched nothing");
                }
            }
        }
    }

    /// On a residency host, a cold identity-table build asks for every shard
    /// of its arena at once, so one retry round fetches the whole arena.
    /// Failing on each missing shard in turn took one round per shard, and an
    /// arena with more shards than the retry budget's cap could not be built.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    #[test]
    fn a_cold_identity_table_build_fetches_its_arena_in_one_round() {
        use crate::read::need_fetch::tests::MissInjectingStore;
        let store = Arc::new(MissInjectingStore::new());
        let shards = 8u32;
        let arena = residency_vector_arena(&store, shards);
        let (rounds, table) = with_fetch_rounds(&store, shards, || {
            VectorIdentity::build(&arena, &fluree_db_core::QueryCancellation::disabled())
        });
        assert_eq!(
            rounds, 1,
            "a cold build took {rounds} retry rounds for {shards} shards"
        );
        assert!(table.duplicate_free());
        assert!(table.of(2 * shards - 1).is_some());
    }

    /// A reader that registers the shards of the vectors it is about to read
    /// (a comparison across arenas, which reads them in hash order) fetches
    /// them in one retry round. Reading each shard cold in turn took one
    /// round per shard.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    #[test]
    fn registered_vector_reads_fetch_their_shards_in_one_round() {
        use crate::read::need_fetch::tests::MissInjectingStore;
        let store = Arc::new(MissInjectingStore::new());
        let shards = 8u32;
        let arena = residency_vector_arena(&store, shards);
        // One vector of each shard, in no shard order.
        let handles: Vec<u32> = [5u32, 0, 7, 2, 6, 1, 4, 3]
            .iter()
            .map(|s| 2 * s + 1)
            .collect();
        arena.register_missing_shards_of(handles.iter().copied());
        let (rounds, read) = with_fetch_rounds(&store, shards, || {
            handles
                .iter()
                .map(|&h| {
                    arena
                        .lookup_vector(h)
                        .map(|v| v.map(|v| v.as_f32().to_vec()))
                })
                .collect::<io::Result<Vec<_>>>()
        });
        assert_eq!(rounds, 1, "{rounds} retry rounds for {shards} shards");
        assert_eq!(read[0], Some(vec![5.0, 1.0]));
    }

    /// A build stops once its query is cancelled, with the reason as the
    /// error, and leaves no table: the next caller builds it.
    #[test]
    fn a_cancelled_identity_table_build_stops_and_leaves_no_table() {
        let dir = std::env::temp_dir().join("fluree_vector_identity_cancelled");
        std::fs::create_dir_all(&dir).unwrap();
        let shards: Vec<Vec<Vec<f32>>> = (0..4)
            .map(|s| (0..4).map(|i| vec![s as f32, i as f32]).collect())
            .collect();
        let view = view_with_vector_arena(7, vector_arena_of(&dir, 4, 2, &shards));
        let store = view.store();
        let cancelled = fluree_db_core::QueryCancellation::new();
        cancelled.cancel();
        let Err(err) = store.vector_identity(0, 7, &cancelled) else {
            panic!("a cancelled build answered");
        };
        assert_eq!(
            err.get_ref()
                .and_then(|e| e.downcast_ref::<fluree_db_core::QueryCancellationReason>()),
            Some(&fluree_db_core::QueryCancellationReason::Cancelled),
            "{err}"
        );
        assert!(store.built_vector_identity(0, 7).is_none());
        let table = store
            .vector_identity(0, 7, &fluree_db_core::QueryCancellation::disabled())
            .unwrap()
            .unwrap();
        assert!(table.duplicate_free());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The identity table hashes each vector with the function a decoded
    /// vector's key uses, gives equal vectors one canonical handle, and is
    /// duplicate-free exactly when no vector repeats.
    #[test]
    fn vector_identity_hashes_by_value_and_canonicalizes_repeats() {
        use fluree_db_core::value::{vector_value_hash, vector_value_hash_f32};
        let dir = std::env::temp_dir().join("fluree_vector_identity_table");
        std::fs::create_dir_all(&dir).unwrap();
        // Handles 0..4 over two shards; handle 3 repeats handle 1.
        let shards = vec![
            vec![vec![0.5f32, 0.25], vec![1.0, 0.0]],
            vec![vec![0.0, 1.0], vec![1.0, 0.0]],
        ];
        let arena = vector_arena_of(&dir, 2, 2, &shards);
        let table =
            VectorIdentity::build(&arena, &fluree_db_core::QueryCancellation::disabled()).unwrap();
        assert!(!table.duplicate_free());
        assert_eq!(table.of(3).unwrap().1, 1, "a repeat's canonical handle");
        assert_eq!(table.of(1).unwrap().1, 1);
        assert_eq!(table.of(2).unwrap().1, 2);
        assert_eq!(table.of(1).unwrap().0, table.of(3).unwrap().0);
        // The same vector arriving decoded (novelty, VALUES) hashes the same.
        assert_eq!(table.of(1).unwrap().0, vector_value_hash(&[1.0, 0.0]));
        assert_eq!(table.of(0).unwrap().0, vector_value_hash_f32(&[0.5, 0.25]));
        assert_eq!(table.heap_bytes(), 4 * 12);

        let distinct = vector_arena_of(&dir, 2, 2, &shards[..1]);
        assert!(
            VectorIdentity::build(&distinct, &fluree_db_core::QueryCancellation::disabled())
                .unwrap()
                .duplicate_free()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An arena-backed literal is decoded through the graph it carries, and
    /// one that carries none is refused before any graph's arena is read.
    #[test]
    fn an_arena_literal_without_a_graph_is_refused() {
        let terms = TermView::new(Arc::new(BinaryIndexStore::empty()), None);
        for kind in [ObjKind::NUM_BIG, ObjKind::VECTOR_ID] {
            let err = terms
                .decode_value_from_kind(kind.as_u8(), 0, 1, 0, 0, NO_ARENA_GRAPH)
                .expect_err("no graph to read the arena through");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{kind:?}: {err}");
            // With a graph, the arena is looked up there (this store has none).
            let err = terms
                .decode_value_from_kind(kind.as_u8(), 0, 1, 0, 0, 2)
                .expect_err("no arena in an empty store");
            assert_eq!(err.kind(), io::ErrorKind::NotFound, "{kind:?}: {err}");
        }
        // A store-wide kind ignores the graph.
        let long = terms.decode_value_from_kind(
            ObjKind::NUM_INT.as_u8(),
            ObjKey::encode_i64(7).as_u64(),
            1,
            DatatypeDictId::INTEGER.as_u16(),
            0,
            NO_ARENA_GRAPH,
        );
        assert!(long.is_ok(), "{long:?}");
    }
    use async_trait::async_trait;
    use fluree_db_core::content_kind::ContentKind;
    use fluree_db_core::o_type::OType;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::MemoryContentStore;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};

    use crate::dict::builder;
    use crate::dict::forward_pack::{encode_forward_pack, KIND_SUBJECT_FWD};
    use crate::dict::pack_reader::ForwardPackReader;
    use crate::dict::reader::DictTreeReader;
    use crate::dict::reverse_leaf::ReverseEntry;
    use crate::format::leaf::LeafWriter;
    use crate::format::run_record_v2::RunRecordV2;

    #[derive(Debug, Clone)]
    struct CountingContentStore {
        inner: MemoryContentStore,
        get_calls: Arc<AtomicUsize>,
        range_calls: Arc<AtomicUsize>,
        ranged: bool,
        get_delay: Duration,
    }

    impl CountingContentStore {
        fn new() -> Self {
            Self {
                inner: MemoryContentStore::new(),
                get_calls: Arc::new(AtomicUsize::new(0)),
                range_calls: Arc::new(AtomicUsize::new(0)),
                ranged: true,
                get_delay: Duration::ZERO,
            }
        }

        /// Holds every whole-object GET open for `delay`, so concurrent
        /// readers overlap.
        fn with_get_delay(delay: Duration) -> Self {
            Self {
                get_delay: delay,
                ..Self::new()
            }
        }

        /// Answers like a store whose range reads fetch the whole object.
        fn without_ranged_reads() -> Self {
            Self {
                ranged: false,
                ..Self::new()
            }
        }

        fn get_calls(&self) -> usize {
            self.get_calls.load(AtomicOrdering::Relaxed)
        }

        fn range_calls(&self) -> usize {
            self.range_calls.load(AtomicOrdering::Relaxed)
        }
    }

    #[async_trait]
    impl ContentStore for CountingContentStore {
        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }

        async fn get(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
            self.get_calls.fetch_add(1, AtomicOrdering::Relaxed);
            if !self.get_delay.is_zero() {
                tokio::time::sleep(self.get_delay).await;
            }
            self.inner.get(id).await
        }

        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }

        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }

        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }

        async fn get_range(
            &self,
            id: &ContentId,
            range: std::ops::Range<u64>,
        ) -> fluree_db_core::Result<Vec<u8>> {
            self.range_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.get_range(id, range).await
        }

        fn supports_ranged_reads(&self) -> bool {
            self.ranged && self.inner.supports_ranged_reads()
        }
    }

    /// A root written before tag normalization holds tags as authored. The
    /// read-side compares in `binary_scan` normalize the query's tag, so the
    /// store's copy has to be normalized too or every tagged match against
    /// that ledger's own data fails. Positions are the `lang_id` mapping and
    /// must survive untouched — case variants stay distinct ids.
    #[test]
    fn root_lang_tags_are_normalized_positionally() {
        let tags = vec![
            "en-US".to_string(),
            "fr-CA".to_string(),
            "de".to_string(),
            "en-us".to_string(),
        ];
        let got = normalize_root_lang_tags(&tags);
        assert_eq!(got, vec!["en-us", "fr-ca", "de", "en-us"]);
        assert_eq!(
            got.len(),
            tags.len(),
            "lang_id indexes this vec; no folding"
        );
    }

    /// `store` behind a disk artifact cache in `dir`, as assembly fronts a
    /// remote store.
    fn disk_cached(store: &CountingContentStore, dir: &std::path::Path) -> Arc<dyn ContentStore> {
        Arc::new(fluree_db_core::disk_cache::CachedContentStore::new(
            Arc::new(store.clone()),
            fluree_db_core::disk_cache::DiskArtifactCache::for_dir(dir),
        ))
    }

    pub(crate) fn temp_cache_dir() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let suffix = COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "fluree-binary-index-remote-meta-cache-{}-{}",
            std::process::id(),
            suffix
        ));
        std::fs::create_dir_all(&path).expect("create temp cache dir");
        path
    }

    /// Field-complete store with no graphs, dicts, or leaves. Shared with
    /// `binary_cursor`'s tests, which need an `Arc<BinaryIndexStore>` to build
    /// a cursor but never read through it.
    ///
    /// Delegates to the production [`BinaryIndexStore::empty`] and re-attaches
    /// the CAS handle plus the `max_t` these tests assume, so there is one
    /// definition of "field-complete and empty" to keep current.
    pub(crate) fn empty_store(cs: Arc<dyn ContentStore>) -> BinaryIndexStore {
        let mut store = BinaryIndexStore::empty();
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        {
            store.residency_mode = cs.miss_register().is_some();
        }
        store.cas = Some(cs);
        store.max_t = 1;
        store
    }

    #[test]
    fn masking_graphs_keeps_shared_indexes_and_handles_unordered_duplicate_ids() {
        let mut store = empty_store(Arc::new(MemoryContentStore::new()));
        for g_id in 0..2048 {
            store.graph_indexes.insert(
                g_id,
                Arc::new(GraphIndex {
                    orders: HashMap::new(),
                    order_cids: HashMap::new(),
                    numbig: HashMap::new(),
                    vectors: HashMap::new(),
                    spatial: HashMap::new(),
                    fulltext: HashMap::new(),
                }),
            );
        }
        let mut many: Vec<GraphId> = (0..2048).step_by(2).rev().collect();
        many.extend([2, 2, GraphId::MAX]);
        for dropped in [Vec::new(), vec![6, 2, 6, GraphId::MAX], many] {
            let masked = store.without_graphs(&dropped);
            assert_ne!(masked.store_id, store.store_id);
            assert!(Arc::ptr_eq(&masked.dicts, &store.dicts));
            for g_id in 0..2048 {
                assert!(store.has_graph_index(g_id));
                assert_eq!(masked.has_graph_index(g_id), !dropped.contains(&g_id));
                if let Some(kept) = masked.graph_indexes.get(&g_id) {
                    assert!(Arc::ptr_eq(kept, &store.graph_indexes[&g_id]));
                }
            }
        }
    }

    fn make_rec(s_id: u64, p_id: u32, o_type: u16, o_key: u64, t: u32) -> RunRecordV2 {
        RunRecordV2 {
            s_id: SubjectId(s_id),
            o_key,
            p_id,
            t,
            o_i: LIST_INDEX_NONE,
            o_type,
            g_id: 0,
        }
    }

    fn build_reverse_reader(entries: Vec<ReverseEntry>) -> DictTreeReader {
        let result =
            builder::build_reverse_tree(entries, builder::DEFAULT_TARGET_LEAF_BYTES).unwrap();

        let mut leaf_map = HashMap::new();
        for (leaf_artifact, branch_leaf) in result.leaves.iter().zip(result.branch.leaves.iter()) {
            leaf_map.insert(branch_leaf.address.clone(), leaf_artifact.bytes.clone());
        }

        DictTreeReader::from_memory(result.branch, leaf_map)
    }

    fn make_subject_pack_bytes(entries: &[(u64, &[u8])]) -> Vec<u8> {
        encode_forward_pack(entries, KIND_SUBJECT_FWD, 0, 256 * 1024).unwrap()
    }

    fn build_test_leaf_bytes() -> Vec<u8> {
        let mut writer = LeafWriter::new(RunSortOrder::Post, 100, 1000, 1);
        writer.set_skip_history(true);
        for i in 0..5u64 {
            writer
                .push_record(make_rec(i + 1, 1, OType::XSD_INTEGER.as_u16(), i * 10, 1))
                .unwrap();
        }
        writer.finish().unwrap().remove(0).leaf_bytes
    }

    /// Rows in [`build_large_test_leaf_info`]'s leaf.
    const LARGE_TEST_LEAF_ROWS: u64 = 20_000;

    /// A leaf of incompressible rows, too big for the speculative first read,
    /// so a `Ranged` open loads its columns by range.
    fn build_large_test_leaf_info() -> crate::format::leaf::LeafInfo {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut rows: Vec<(u64, u64)> = (0..LARGE_TEST_LEAF_ROWS)
            .map(|_| (next() >> 1, next() >> 1))
            .collect();
        rows.sort_unstable_by_key(|&(s, o)| (o, s));
        let mut writer = LeafWriter::new(RunSortOrder::Post, 1_000, 100_000, 1);
        writer.set_skip_history(true);
        for (s, o) in rows {
            writer
                .push_record(make_rec(s, 1, OType::XSD_INTEGER.as_u16(), o, 1))
                .unwrap();
        }
        let info = writer.finish().unwrap().remove(0);
        assert!(
            info.leaf_bytes.len() as u64 > crate::read::leaf_access::SPECULATIVE_HEADER_DIR_BYTES
        );
        info
    }

    /// Content store that fails exactly one CAS read — the `fail_on`-th
    /// `get`/`get_range` call (1-based; 0 = never) — then recovers. Models a
    /// transient remote failure (or a wasm residency miss) at an arbitrary
    /// point in the read sequence.
    #[derive(Debug, Clone)]
    struct FailNthContentStore {
        inner: MemoryContentStore,
        calls: Arc<AtomicUsize>,
        fail_on: usize,
    }

    impl FailNthContentStore {
        fn new(fail_on: usize) -> Self {
            Self {
                inner: MemoryContentStore::new(),
                calls: Arc::new(AtomicUsize::new(0)),
                fail_on,
            }
        }

        fn cas_calls(&self) -> usize {
            self.calls.load(AtomicOrdering::Relaxed)
        }

        fn check_injected_failure(&self) -> fluree_db_core::Result<()> {
            let call_number = self.calls.fetch_add(1, AtomicOrdering::Relaxed) + 1;
            if call_number == self.fail_on {
                return Err(fluree_db_core::Error::Storage(format!(
                    "injected transient failure at CAS call {call_number}"
                )));
            }
            Ok(())
        }
    }

    #[async_trait]
    impl ContentStore for FailNthContentStore {
        fn supports_ranged_reads(&self) -> bool {
            self.inner.supports_ranged_reads()
        }

        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }

        async fn get(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
            self.check_injected_failure()?;
            self.inner.get(id).await
        }

        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }

        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }

        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }

        async fn get_range(
            &self,
            id: &ContentId,
            range: std::ops::Range<u64>,
        ) -> fluree_db_core::Result<Vec<u8>> {
            self.check_injected_failure()?;
            self.inner.get_range(id, range).await
        }
    }

    /// Drive a full scan over the single test leaf through a store whose
    /// `fail_on`-th CAS read fails once, retrying `next_batch` on error.
    /// Returns (rows_seen, errors_seen, cas_calls).
    fn scan_with_injected_failure(policy: RemoteLeafFetch, fail_on: usize) -> (u64, usize, usize) {
        use crate::read::binary_cursor::BinaryCursor;
        use crate::read::column_types::{BinaryFilter, ColumnProjection};

        let store = FailNthContentStore::new(fail_on);
        let info = build_large_test_leaf_info();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            let bytes = info.leaf_bytes.clone();
            async move {
                store
                    .inner
                    .put(ContentKind::IndexLeaf, &bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("seed leaf");

        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.set_remote_leaf_fetch(policy);
        let binary_store = Arc::new(binary_store);
        let branch = Arc::new(crate::format::branch::BranchManifest {
            leaves: vec![crate::format::branch::LeafEntry {
                first_key: info.first_key,
                last_key: info.last_key,
                row_count: info.total_rows,
                leaf_cid,
                sidecar_cid: None,
            }],
        });

        let mut cursor = BinaryCursor::scan_all(
            binary_store,
            RunSortOrder::Post,
            branch,
            BinaryFilter::default(),
            ColumnProjection::all(),
        );

        let mut rows = 0u64;
        let mut errors = 0usize;
        loop {
            match cursor.next_batch() {
                Ok(Some(batch)) => rows += batch.row_count as u64,
                Ok(None) => break,
                Err(_) => {
                    errors += 1;
                    assert!(
                        errors <= 8,
                        "cursor did not recover after repeated retries (fail_on={fail_on})"
                    );
                }
            }
        }
        let cas_calls = store.cas_calls();
        (rows, errors, cas_calls)
    }

    /// A transient failure at ANY point in the leaf-read CAS sequence must
    /// surface exactly one error and, on retry of `next_batch`, still deliver
    /// every row — no silently skipped leaf (advance-before-open) or leaflet
    /// (mid-leaf `?` with the leaf taken). This is the native pin for the
    /// wasm NeedFetch fetch-and-retry contract at cursor granularity.
    #[test]
    fn cursor_retries_failed_cas_reads_without_losing_rows() {
        for (policy, min_calls) in [(RemoteLeafFetch::Ranged, 2), (RemoteLeafFetch::Whole, 1)] {
            // Baseline: no injected failure. Positively establish that the
            // scan reads through CAS at all — otherwise the sweep is vacuous.
            let (rows, errors, total_calls) = scan_with_injected_failure(policy, 0);
            assert_eq!(
                rows, LARGE_TEST_LEAF_ROWS,
                "{policy:?}: baseline scan must see every row"
            );
            assert_eq!(errors, 0, "{policy:?}: baseline scan must not error");
            assert!(
                total_calls >= min_calls,
                "{policy:?}: expected the remote scan to issue CAS reads (got {total_calls})"
            );

            // Sweep: fail each CAS call position once (header, directory,
            // column loads, promotion refetch, ...) and require full recovery.
            for fail_on in 1..=total_calls {
                let (rows, errors, _) = scan_with_injected_failure(policy, fail_on);
                assert_eq!(
                    errors, 1,
                    "{policy:?}: injected failure at CAS call {fail_on} must surface exactly once"
                );
                assert_eq!(
                    rows, LARGE_TEST_LEAF_ROWS,
                    "{policy:?}: retry after failure at CAS call {fail_on} must not lose rows"
                );
            }
        }
    }

    /// Residency mode, F1 multi-want: a scan's first leaf-open miss must
    /// register the cursor's WHOLE remaining routed leaf set, so one retry
    /// round fetches N leaves instead of learning one per round.
    #[cfg(feature = "residency")]
    #[test]
    fn residency_miss_registers_remaining_routed_leaves() {
        use crate::read::binary_cursor::BinaryCursor;
        use crate::read::column_types::{BinaryFilter, ColumnProjection};
        use crate::read::need_fetch::{tests::MissInjectingStore, FetchKind, NeedFetch};

        let store = Arc::new(MissInjectingStore::new());

        // Two single-leaflet leaves over disjoint POST key ranges.
        let mut leaves = Vec::new();
        for half in 0..2u64 {
            let mut writer = LeafWriter::new(RunSortOrder::Post, 100, 1000, 1);
            writer.set_skip_history(true);
            for i in 0..5u64 {
                let s_id = half * 100 + i + 1;
                writer
                    .push_record(make_rec(s_id, 1, OType::XSD_INTEGER.as_u16(), s_id * 10, 1))
                    .unwrap();
            }
            leaves.push(writer.finish().unwrap().remove(0));
        }
        let mut entries = Vec::new();
        for info in &leaves {
            let cid = run_sync_on_runtime({
                let store = Arc::clone(&store);
                let bytes = info.leaf_bytes.clone();
                async move {
                    store
                        .inner
                        .put(ContentKind::IndexLeaf, &bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                }
            })
            .expect("seed leaf");
            entries.push(crate::format::branch::LeafEntry {
                first_key: info.first_key,
                last_key: info.last_key,
                row_count: info.total_rows,
                leaf_cid: cid,
                sidecar_cid: None,
            });
        }
        let leaf_cids: Vec<ContentId> = entries.iter().map(|e| e.leaf_cid.clone()).collect();

        let cs: Arc<dyn ContentStore> = Arc::clone(&store) as Arc<dyn ContentStore>;
        let binary_store = Arc::new(empty_store(cs));
        assert!(
            binary_store.residency_mode(),
            "a register-bearing store must put the read path in residency mode"
        );
        let branch = Arc::new(crate::format::branch::BranchManifest { leaves: entries });

        let mut cursor = BinaryCursor::scan_all(
            Arc::clone(&binary_store),
            RunSortOrder::Post,
            branch,
            BinaryFilter::default(),
            ColumnProjection::all(),
        );

        // First call: leaf 0 is not resident — typed miss, and the register
        // must carry BOTH routed leaves, not just the one that failed.
        let err = cursor.next_batch().expect_err("cold scan must miss");
        let nf = NeedFetch::from_io_error(&err).expect("typed NeedFetch");
        assert_eq!(nf.cid, leaf_cids[0]);
        assert_eq!(nf.kind, FetchKind::IndexLeaf);
        let register = binary_store
            .content_store()
            .and_then(|cs| cs.miss_register())
            .expect("residency store exposes a register");
        let wants = register.drain();
        let want_cids: Vec<&ContentId> = wants.iter().map(|w| &w.cid).collect();
        assert!(
            want_cids.contains(&&leaf_cids[0]) && want_cids.contains(&&leaf_cids[1]),
            "one miss must register the scan's whole routed want set, got {want_cids:?}"
        );

        // Fetch the whole want set (fetch-pins contract), then the SAME
        // cursor completes without further misses.
        run_sync_on_runtime({
            let store = Arc::clone(&store);
            async move {
                let cs: Arc<dyn ContentStore> = Arc::clone(&store) as Arc<dyn ContentStore>;
                let outcome = crate::read::need_fetch::fetch_wants(cs.as_ref(), wants, 4).await;
                if outcome.newly_resident == outcome.wanted {
                    Ok(())
                } else {
                    Err(io::Error::other(format!(
                        "failures: {:?}",
                        outcome.failures
                    )))
                }
            }
        })
        .expect("fetch whole want set");

        let mut rows = 0u64;
        loop {
            match cursor.next_batch() {
                Ok(Some(batch)) => rows += batch.row_count as u64,
                Ok(None) => break,
                Err(e) => panic!("no misses after the want set was pinned: {e}"),
            }
        }
        assert_eq!(rows, 10, "both leaves' rows after one fetch round");
    }

    /// One leaf-open miss on a large routed scan registers a BOUNDED
    /// read-ahead window, not the whole remaining routed set. This is both the
    /// LIMIT-overfetch fix (a scan that stops early never pulls the whole
    /// predicate run) and the eviction-livelock fix (a retry round never
    /// fetches more than a bounded window). PREFETCH_WINDOW in
    /// binary_cursor.rs is 32; a 40-leaf scan must register exactly 32,
    /// contiguous from the leaf that missed.
    #[cfg(feature = "residency")]
    #[test]
    fn residency_miss_registers_a_bounded_window_not_the_whole_run() {
        use crate::read::binary_cursor::BinaryCursor;
        use crate::read::column_types::{BinaryFilter, ColumnProjection};
        use crate::read::need_fetch::tests::MissInjectingStore;

        const LEAVES: u64 = 40;
        const EXPECTED_WINDOW: usize = 32;

        let store = Arc::new(MissInjectingStore::new());
        let mut entries = Vec::new();
        for i in 0..LEAVES {
            let mut writer = LeafWriter::new(RunSortOrder::Post, 100, 1000, 1);
            writer.set_skip_history(true);
            let s_id = i + 1;
            writer
                .push_record(make_rec(s_id, 1, OType::XSD_INTEGER.as_u16(), s_id * 10, 1))
                .unwrap();
            let info = writer.finish().unwrap().remove(0);
            let cid = run_sync_on_runtime({
                let store = Arc::clone(&store);
                let bytes = info.leaf_bytes.clone();
                async move {
                    store
                        .inner
                        .put(ContentKind::IndexLeaf, &bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                }
            })
            .expect("seed leaf");
            entries.push(crate::format::branch::LeafEntry {
                first_key: info.first_key,
                last_key: info.last_key,
                row_count: info.total_rows,
                leaf_cid: cid,
                sidecar_cid: None,
            });
        }
        let leaf_cids: Vec<ContentId> = entries.iter().map(|e| e.leaf_cid.clone()).collect();

        let cs: Arc<dyn ContentStore> = Arc::clone(&store) as Arc<dyn ContentStore>;
        let binary_store = Arc::new(empty_store(cs));
        let branch = Arc::new(crate::format::branch::BranchManifest { leaves: entries });
        let mut cursor = BinaryCursor::scan_all(
            Arc::clone(&binary_store),
            RunSortOrder::Post,
            branch,
            BinaryFilter::default(),
            ColumnProjection::all(),
        );

        // Cold scan: leaf 0 misses.
        cursor.next_batch().expect_err("cold scan must miss");
        let wants = binary_store
            .content_store()
            .and_then(|cs| cs.miss_register())
            .expect("residency store exposes a register")
            .drain();
        assert_eq!(
            wants.len(),
            EXPECTED_WINDOW,
            "one miss registers a bounded window, not all {LEAVES} routed leaves"
        );
        // Contiguous from the leaf that missed (leaf 0).
        let want_cids: Vec<&ContentId> = wants.iter().map(|w| &w.cid).collect();
        for (i, cid) in leaf_cids.iter().take(EXPECTED_WINDOW).enumerate() {
            assert_eq!(want_cids[i], cid, "window leaf {i} out of order");
        }
        assert!(
            !want_cids.contains(&&leaf_cids[EXPECTED_WINDOW]),
            "leaf {EXPECTED_WINDOW} is past the window and must not be registered"
        );
    }

    /// F8: the novelty reverse-leaf prefetcher must pin exactly the routed
    /// reverse-tree leaves, turning subsequent translation lookups
    /// (`find_subject_id_by_parts` — what overlay translation runs per
    /// novelty entry) into pure hits. Cold lookups before the prefetch miss
    /// with a typed NeedFetch; after one prefetch round every routed lookup
    /// hits without recording a want.
    #[cfg(feature = "residency")]
    #[test]
    fn residency_prefetch_covers_novelty_reverse_lookups() {
        use crate::dict::reader::{DictTreeReader, LeafSource};
        use crate::dict::reverse_leaf::{subject_reverse_key, ReverseEntry};
        use crate::read::need_fetch::{tests::MissInjectingStore, NeedFetch};

        let store = Arc::new(MissInjectingStore::new());
        let cs: Arc<dyn ContentStore> = Arc::clone(&store) as Arc<dyn ContentStore>;

        // Multi-leaf CAS-backed reverse tree over 200 subjects: a tiny
        // target leaf size forces several leaves, so the prefetch provably
        // fetches a SET, not one object.
        let entries: Vec<ReverseEntry> = (0..200u64)
            .map(|i| ReverseEntry {
                key: subject_reverse_key(2, format!("subject-{i:04}").as_bytes()),
                id: i + 1,
            })
            .collect();
        let result = builder::build_reverse_tree(entries, 512).unwrap();
        assert!(
            result.branch.leaves.len() >= 2,
            "fixture must produce a multi-leaf tree, got {}",
            result.branch.leaves.len()
        );
        let mut cids = HashMap::new();
        for (artifact, branch_leaf) in result.leaves.iter().zip(result.branch.leaves.iter()) {
            let cid = run_sync_on_runtime({
                let store = Arc::clone(&store);
                let bytes = artifact.bytes.clone();
                async move {
                    store
                        .inner
                        .put(ContentKind::IndexLeaf, &bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                }
            })
            .expect("seed reverse leaf");
            cids.insert(branch_leaf.address.clone(), cid);
        }
        let tree = DictTreeReader::new(
            result.branch,
            LeafSource::Cas {
                cs: Arc::clone(&cs),
                cids,
            },
        );

        let mut binary_store = empty_store(Arc::clone(&cs));
        binary_store.dicts_mut().subject_reverse_tree = Some(Arc::new(tree));
        let binary_store = Arc::new(binary_store);

        // Cold: the translation lookup misses, typed and registered.
        let err = binary_store
            .find_subject_id_by_parts(2, "subject-0005")
            .expect_err("cold reverse lookup must miss");
        assert!(
            NeedFetch::from_io_error(&err).is_some(),
            "typed miss: {err}"
        );
        let register = cs.miss_register().expect("residency store");
        assert!(!register.is_empty(), "cold miss must be registered");
        register.drain();

        // The load-time prefetch (as `prefetch_novelty_translation` runs it)
        // pins the whole routed leaf set in one round.
        let parts: Vec<(u16, String)> = (0..200u64)
            .map(|i| (2u16, format!("subject-{i:04}")))
            .collect();
        let outcome = run_sync_on_runtime({
            let binary_store = Arc::clone(&binary_store);
            let parts = parts.clone();
            async move {
                let wants = binary_store.novelty_reverse_wants(
                    parts.iter().map(|(ns, s)| (*ns, s.as_str())),
                    std::iter::empty(),
                );
                Ok(binary_store.prefetch_wants(wants, 4).await)
            }
        })
        .unwrap();
        assert!(
            outcome.wanted >= 2,
            "prefetch must want the multi-leaf routed set, wanted {}",
            outcome.wanted
        );
        assert_eq!(
            outcome.newly_resident, outcome.wanted,
            "every routed leaf pinned: {:?}",
            outcome.failures
        );

        // Every routed lookup is now a pure hit: found, and no want recorded.
        for i in [0u64, 42, 199] {
            let suffix = format!("subject-{i:04}");
            let found = binary_store
                .find_subject_id_by_parts(2, &suffix)
                .expect("prefetched lookup must not miss");
            assert_eq!(found, Some(i + 1), "reverse lookup value for {suffix}");
        }
        assert!(
            register.is_empty(),
            "pure hits must not record wants: {} pending",
            register.len()
        );
    }

    /// A store whose range reads fetch the whole object (encrypted remote
    /// storage, assembled without a disk cache) gets each leaf
    /// fetched whole on its first open, full or directory-only, and the
    /// fetched bytes serve every later open.
    #[test]
    fn leaves_of_a_store_without_ranged_reads_are_fetched_whole_once() {
        for dir_first in [false, true] {
            let store = CountingContentStore::without_ranged_reads();
            let leaf_bytes = build_test_leaf_bytes();
            let leaf_cid = run_sync_on_runtime({
                let store = store.clone();
                async move {
                    store
                        .put(ContentKind::IndexLeaf, &leaf_bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                }
            })
            .expect("store leaf bytes");
            let mut binary_store = empty_store(Arc::new(store.clone()));
            binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

            if dir_first {
                let dir = binary_store.open_leaf_dir(&leaf_cid).expect("dir open");
                assert_eq!(dir.entries.len(), 1);
            }
            for _ in 0..3 {
                let handle = binary_store
                    .open_leaf_handle(&leaf_cid, None, false)
                    .expect("open");
                assert_eq!(handle.dir().entries[0].row_count, 5);
            }
            assert_eq!(
                store.range_calls(),
                0,
                "dir_first={dir_first}: no range reads"
            );
            assert_eq!(
                store.get_calls(),
                1,
                "dir_first={dir_first}: one whole fetch serves every open"
            );
        }
    }

    #[test]
    fn open_leaf_handle_caches_remote_metadata() {
        let store = CountingContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let cache_dir = temp_cache_dir();
        let mut binary_store = empty_store(Arc::new(
            fluree_db_core::disk_cache::CachedContentStore::new(
                Arc::new(store.clone()),
                fluree_db_core::disk_cache::DiskArtifactCache::for_dir(&cache_dir),
            ),
        ));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Ranged);

        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("first remote open");
        assert_eq!(handle.dir().entries.len(), 1);
        let first_range_calls = store.range_calls();
        assert_eq!(
            first_range_calls, 1,
            "initial remote open fetches header+directory in one request"
        );
        drop(handle);

        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("second remote open");
        assert_eq!(handle.dir().entries.len(), 1);
        let second_range_calls = store.range_calls();
        assert_eq!(
            second_range_calls, first_range_calls,
            "cached remote metadata should avoid extra range reads"
        );
        assert_eq!(
            store.get_calls(),
            1,
            "hot remote leaf should be promoted to full local cache on second open"
        );
        assert!(
            cache_dir.join(leaf_cid.to_string()).exists(),
            "promoted remote leaf should be written to disk cache"
        );
        drop(handle);

        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("third remote open");
        assert_eq!(handle.dir().entries.len(), 1);
        assert_eq!(
            store.range_calls(),
            second_range_calls,
            "once promoted, repeated opens should not perform remote range reads"
        );
        assert_eq!(
            store.get_calls(),
            1,
            "once promoted, repeated opens should not refetch the full blob"
        );

        let _ = std::fs::remove_dir_all(cache_dir);
    }

    /// A leaf that fits in the speculative first read is served from it: its
    /// column loads cost no further requests.
    #[test]
    fn ranged_policy_serves_a_small_leaf_from_its_first_read() {
        use crate::read::column_types::ColumnProjection;

        let store = CountingContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Ranged);

        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("remote open");
        let batch = handle
            .load_columns(0, &ColumnProjection::all(), RunSortOrder::Post)
            .expect("load columns");
        assert_eq!(batch.row_count, 5);
        assert_eq!((store.get_calls(), store.range_calls()), (0, 1));
    }

    #[test]
    fn whole_policy_fetches_a_remote_leaf_once_and_reuses_the_disk_copy() {
        let store = CountingContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let cache_dir = temp_cache_dir();
        let mut binary_store = empty_store(disk_cached(&store, &cache_dir));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Whole);
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

        // A directory-only open stays directory-only under either policy.
        let dir = binary_store.open_leaf_dir(&leaf_cid).expect("dir open");
        assert_eq!(dir.entries.len(), 1);
        assert_eq!((store.get_calls(), store.range_calls()), (0, 1));

        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("first remote open");
        let batch = handle
            .load_columns(
                0,
                &crate::read::column_types::ColumnProjection::all(),
                RunSortOrder::Post,
            )
            .expect("columns");
        assert_eq!(batch.row_count, 5);
        assert_eq!(
            (store.get_calls(), store.range_calls()),
            (1, 1),
            "first data access is one whole-leaf GET, even with the directory known"
        );
        assert!(cache_dir.join(leaf_cid.to_string()).exists());
        drop(handle);

        // A second store over the same cache dir (a restarted process) opens
        // the persisted copy without touching the remote store.
        let mut restarted = empty_store(disk_cached(&store, &cache_dir));
        restarted.set_remote_leaf_fetch(RemoteLeafFetch::Whole);
        for s in [&binary_store, &restarted] {
            let handle = s.open_leaf_handle(&leaf_cid, None, false).expect("reopen");
            assert_eq!(handle.dir().entries.len(), 1);
        }
        assert_eq!((store.get_calls(), store.range_calls()), (1, 1));

        let _ = std::fs::remove_dir_all(cache_dir);
    }

    /// List predicates come from POST leaflet directories alone: no whole
    /// leaf is fetched, even under the `Whole` policy.
    #[test]
    fn list_predicates_are_read_without_fetching_a_whole_leaf() {
        let member = |s: u64, p: u32, o: u64, i: u64| RunRecordV2 {
            o_i: i,
            ..make_rec(s, p, OType::XSD_INTEGER.as_u16(), o, 1)
        };
        // One leaf holding a plain predicate and a list predicate, one
        // leaflet each, and one holding a list predicate alone.
        let spanning = [
            make_rec(1, 5, OType::XSD_INTEGER.as_u16(), 10, 1),
            make_rec(2, 5, OType::XSD_INTEGER.as_u16(), 20, 1),
            member(3, 6, 30, 0),
            member(3, 6, 40, 1),
        ];
        let single = [member(4, 7, 50, 0), member(4, 7, 60, 1)];
        let store = CountingContentStore::new();
        let mut leaves = Vec::new();
        for records in [&spanning[..], &single[..]] {
            let mut writer = LeafWriter::new(RunSortOrder::Post, 100, 1000, 1);
            writer.set_skip_history(true);
            for rec in records {
                writer.push_record(*rec).unwrap();
            }
            let info = writer.finish().unwrap().remove(0);
            let leaf_cid = run_sync_on_runtime({
                let store = store.clone();
                let bytes = info.leaf_bytes.clone();
                async move {
                    store
                        .put(ContentKind::IndexLeaf, &bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                }
            })
            .expect("store leaf bytes");
            leaves.push(crate::format::branch::LeafEntry {
                first_key: info.first_key,
                last_key: info.last_key,
                row_count: info.total_rows,
                leaf_cid,
                sidecar_cid: None,
            });
        }
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Whole);
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));
        binary_store.graph_indexes.insert(
            0,
            Arc::new(GraphIndex {
                orders: HashMap::from([(
                    RunSortOrder::Post,
                    Arc::new(crate::format::branch::BranchManifest { leaves }),
                )]),
                order_cids: HashMap::new(),
                numbig: HashMap::new(),
                vectors: HashMap::new(),
                spatial: HashMap::new(),
                fulltext: HashMap::new(),
            }),
        );

        let ids = binary_store.list_predicate_ids().expect("list predicates");
        assert_eq!(*ids, std::collections::HashSet::from([6, 7]));
        assert_eq!(store.get_calls(), 0, "no whole-leaf GET");
    }

    /// A subject's list rows are found exactly: a neighbor sharing the
    /// list-bearing leaflet holds none, and no whole leaf is fetched.
    #[test]
    fn a_subjects_list_rows_are_found_exactly() {
        let member = |s: u64, o: u64, i: u64| RunRecordV2 {
            o_i: i,
            ..make_rec(s, 7, OType::XSD_INTEGER.as_u16(), o, 1)
        };
        // Subjects 1 and 3 hold plain rows; subject 2 owns a list. One leaflet.
        let records = [
            make_rec(1, 5, OType::XSD_INTEGER.as_u16(), 10, 1),
            member(2, 30, 0),
            member(2, 40, 1),
            make_rec(3, 5, OType::XSD_INTEGER.as_u16(), 20, 1),
        ];
        let store = CountingContentStore::new();
        let mut writer = LeafWriter::new(RunSortOrder::Spot, 100, 1000, 1);
        writer.set_skip_history(true);
        for rec in records {
            writer.push_record(rec).unwrap();
        }
        let info = writer.finish().unwrap().remove(0);
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            let bytes = info.leaf_bytes.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Whole);
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));
        let leaf = crate::format::branch::LeafEntry {
            first_key: info.first_key,
            last_key: info.last_key,
            row_count: info.total_rows,
            leaf_cid,
            sidecar_cid: None,
        };
        binary_store.graph_indexes.insert(
            0,
            Arc::new(GraphIndex {
                orders: HashMap::from([(
                    RunSortOrder::Spot,
                    Arc::new(crate::format::branch::BranchManifest { leaves: vec![leaf] }),
                )]),
                order_cids: HashMap::new(),
                numbig: HashMap::new(),
                vectors: HashMap::new(),
                spatial: HashMap::new(),
                fulltext: HashMap::new(),
            }),
        );

        let holds = |s_id| binary_store.subject_holds_lists(0, s_id).unwrap();
        assert_eq!(
            (holds(1), holds(2), holds(3), holds(9)),
            (false, true, false, false)
        );
        assert_eq!(store.get_calls(), 0, "no whole-leaf GET");
    }

    #[test]
    fn whole_policy_coalesces_concurrent_cold_opens() {
        let store = CountingContentStore::with_get_delay(Duration::from_millis(200));
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let cache_dir = temp_cache_dir();
        let mut binary_store = empty_store(disk_cached(&store, &cache_dir));
        binary_store.set_remote_leaf_fetch(RemoteLeafFetch::Whole);
        let binary_store = Arc::new(binary_store);

        let readers: Vec<_> = (0..8)
            .map(|_| {
                let binary_store = Arc::clone(&binary_store);
                let leaf_cid = leaf_cid.clone();
                std::thread::spawn(move || {
                    let handle = binary_store
                        .open_leaf_handle(&leaf_cid, None, false)
                        .expect("concurrent open");
                    handle
                        .load_columns(
                            0,
                            &crate::read::column_types::ColumnProjection::all(),
                            RunSortOrder::Post,
                        )
                        .expect("columns")
                        .row_count
                })
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.join().expect("reader"), 5);
        }
        assert_eq!(
            (store.get_calls(), store.range_calls()),
            (1, 0),
            "concurrent cold opens share one whole-leaf GET"
        );

        let _ = std::fs::remove_dir_all(cache_dir);
    }

    #[test]
    fn open_leaf_handle_serves_a_cached_mapping_without_resolving_the_path() {
        let store = LocalFileContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            let leaf_bytes = leaf_bytes.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let local_dir = temp_cache_dir();
        let leaf_path = local_dir.join(format!("{leaf_cid}.fli"));
        std::fs::write(&leaf_path, &leaf_bytes).expect("write local leaf file");
        store.local.write().insert(leaf_cid.clone(), leaf_path);

        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

        // The first open resolves the file and maps it into the shared cache.
        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("first local open");
        assert_eq!(handle.dir().entries.len(), 1);
        assert_eq!(store.local_path_calls.load(AtomicOrdering::Relaxed), 1);
        drop(handle);

        // Every later open is served from the mapping: on the file store the
        // path lookup is a `stat`, paid per leaf touch of a nested-loop probe.
        for _ in 0..3 {
            let handle = binary_store
                .open_leaf_handle(&leaf_cid, None, false)
                .expect("cached local open");
            assert_eq!(handle.dir().entries.len(), 1);
        }
        assert_eq!(
            store.local_path_calls.load(AtomicOrdering::Relaxed),
            1,
            "a cached mapping must not resolve the local path again"
        );
        assert_eq!(store.cas_calls.load(AtomicOrdering::Relaxed), 0);

        let _ = std::fs::remove_dir_all(local_dir);
    }

    #[test]
    fn open_leaf_dir_reads_prefix_only_and_caches() {
        let store = CountingContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

        let dir = binary_store
            .open_leaf_dir(&leaf_cid)
            .expect("first dir open");
        assert_eq!(dir.entries.len(), 1);
        assert_eq!(dir.entries[0].row_count, 5);
        assert_eq!(
            store.get_calls(),
            0,
            "dir-only open must never fetch the full blob"
        );
        let first_range_calls = store.range_calls();
        assert_eq!(
            first_range_calls, 1,
            "header + directory come from one range read"
        );

        let dir2 = binary_store
            .open_leaf_dir(&leaf_cid)
            .expect("second dir open");
        assert_eq!(dir2.entries.len(), 1);
        assert_eq!(
            store.range_calls(),
            first_range_calls,
            "cached dir should avoid any further reads"
        );
        assert_eq!(store.get_calls(), 0);

        // Same directory as a full-blob open would produce.
        let handle = binary_store
            .open_leaf_handle(&leaf_cid, None, false)
            .expect("full open");
        assert_eq!(handle.dir().entries.len(), dir.entries.len());
        assert_eq!(handle.dir().entries[0].row_count, dir.entries[0].row_count);
        assert_eq!(handle.dir().payload_base, dir.payload_base);
    }

    /// A ranged open of a remote leaf whose directory a directory-only open
    /// already fetched reuses it: opening the leaf fetches nothing more.
    #[test]
    fn ranged_open_reuses_a_directory_the_dir_open_fetched() {
        let store = CountingContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

        let dir = binary_store.open_leaf_dir(&leaf_cid).expect("dir open");
        let after_dir = store.range_calls();
        let handle = binary_store
            .open_leaf_handle_ranged(&leaf_cid)
            .expect("ranged open");
        assert_eq!(
            store.range_calls(),
            after_dir,
            "the directory is not fetched again"
        );
        assert_eq!(store.get_calls(), 0);
        assert_eq!(handle.dir().entries.len(), dir.entries.len());
        assert_eq!(handle.dir().payload_base, dir.payload_base);
    }

    /// Content store whose blobs resolve to local files. `get`/`get_range`
    /// count as CAS access — a dir-only open of a locally resolvable leaf
    /// must be served entirely by positional reads on the local file.
    #[derive(Debug, Clone)]
    struct LocalFileContentStore {
        inner: MemoryContentStore,
        local: Arc<RwLock<HashMap<ContentId, PathBuf>>>,
        cas_calls: Arc<AtomicUsize>,
        local_path_calls: Arc<AtomicUsize>,
    }

    impl LocalFileContentStore {
        fn new() -> Self {
            Self {
                inner: MemoryContentStore::new(),
                local: Arc::new(RwLock::new(HashMap::new())),
                cas_calls: Arc::new(AtomicUsize::new(0)),
                local_path_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[async_trait]
    impl ContentStore for LocalFileContentStore {
        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }

        async fn get(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
            self.cas_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.get(id).await
        }

        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }

        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }

        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }

        async fn get_range(
            &self,
            id: &ContentId,
            range: std::ops::Range<u64>,
        ) -> fluree_db_core::Result<Vec<u8>> {
            self.cas_calls.fetch_add(1, AtomicOrdering::Relaxed);
            self.inner.get_range(id, range).await
        }

        fn get_local(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<Option<fluree_db_core::ContentBytes>> {
            self.local_path_calls.fetch_add(1, AtomicOrdering::Relaxed);
            let Some(path) = self.local.read().get(id).cloned() else {
                return Ok(None);
            };
            // SAFETY: the test never rewrites a file it has stored.
            unsafe { fluree_db_core::ContentBytes::open(&path) }
                .map_err(|e| fluree_db_core::Error::io(e.to_string()))
        }
    }

    /// A store whose local reads cost work per call, as storage that
    /// encrypts at rest does: each `get_local` takes a while and hands out
    /// fresh heap bytes.
    #[derive(Debug, Clone)]
    struct DecryptingContentStore {
        inner: MemoryContentStore,
        local_reads: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ContentStore for DecryptingContentStore {
        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }

        async fn get(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
            self.inner.get(id).await
        }

        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }

        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }

        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }

        fn get_local(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<Option<fluree_db_core::ContentBytes>> {
            self.local_reads.fetch_add(1, AtomicOrdering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(50));
            Ok(self.inner.get_local(id)?.map(|bytes| bytes.to_vec().into()))
        }

        fn costly_local_reads(&self) -> bool {
            true
        }
    }

    /// Cursors that open one leaf at once on a store whose local reads
    /// decrypt share one read, rather than each decrypting the whole leaf.
    #[test]
    fn concurrent_opens_of_a_leaf_that_decrypts_locally_read_it_once() {
        let store = DecryptingContentStore {
            inner: MemoryContentStore::new(),
            local_reads: Arc::new(AtomicUsize::new(0)),
        };
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));

        let openers = 8;
        let start = std::sync::Barrier::new(openers);
        std::thread::scope(|s| {
            for _ in 0..openers {
                s.spawn(|| {
                    start.wait();
                    let handle = binary_store
                        .open_leaf_handle(&leaf_cid, None, false)
                        .expect("open");
                    assert_eq!(handle.dir().entries.len(), 1);
                });
            }
        });
        assert_eq!(store.local_reads.load(AtomicOrdering::SeqCst), 1);
    }

    /// A store that holds its blobs in memory and hands them out shared, as
    /// `MemoryStorage` does through the bridge. Every fetch counts.
    #[derive(Debug, Clone)]
    struct ResidentContentStore {
        inner: CountingContentStore,
        resident: Arc<RwLock<HashMap<ContentId, Arc<[u8]>>>>,
    }

    impl ResidentContentStore {
        fn new() -> Self {
            Self {
                inner: CountingContentStore::new(),
                resident: Arc::new(RwLock::new(HashMap::new())),
            }
        }

        async fn put_resident(&self, kind: ContentKind, bytes: &[u8]) -> ContentId {
            let cid = self.inner.put(kind, bytes).await.expect("put");
            self.resident.write().insert(cid.clone(), Arc::from(bytes));
            cid
        }
    }

    #[async_trait]
    impl ContentStore for ResidentContentStore {
        async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
            self.inner.has(id).await
        }

        async fn get(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
            self.inner.get(id).await
        }

        async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
            self.inner.put(kind, bytes).await
        }

        async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
            self.inner.put_with_id(id, bytes).await
        }

        async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
            self.inner.release(id).await
        }

        async fn get_range(
            &self,
            id: &ContentId,
            range: std::ops::Range<u64>,
        ) -> fluree_db_core::Result<Vec<u8>> {
            self.inner.get_range(id, range).await
        }

        fn get_local(
            &self,
            id: &ContentId,
        ) -> fluree_db_core::Result<Option<fluree_db_core::ContentBytes>> {
            Ok(self
                .resident
                .read()
                .get(id)
                .cloned()
                .map(fluree_db_core::ContentBytes::Shared))
        }
    }

    #[test]
    fn resident_leaves_open_without_fetching_or_copying() {
        let store = ResidentContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            let leaf_bytes = leaf_bytes.clone();
            async move {
                io::Result::Ok(
                    store
                        .put_resident(ContentKind::IndexLeaf, &leaf_bytes)
                        .await,
                )
            }
        })
        .expect("store leaf bytes");
        let mut binary_store = empty_store(Arc::new(store.clone()));

        // Without a leaflet cache, then with one: a full open, a
        // directory-only open and whole-leaf bytes all borrow the resident
        // blob, so the store sees no fetch of any kind and nothing lands in
        // the disk cache.
        for cache in [None, Some(Arc::new(LeafletCache::with_max_mb(4)))] {
            binary_store.leaflet_cache = cache;
            for _ in 0..2 {
                let handle = binary_store
                    .open_leaf_handle(&leaf_cid, None, false)
                    .expect("resident open");
                assert_eq!(handle.dir().entries[0].row_count, 5);
                let dir = binary_store
                    .open_leaf_dir(&leaf_cid)
                    .expect("resident dir open");
                assert_eq!(dir.entries.len(), 1);
                let shared = binary_store
                    .get_leaf_bytes_shared(&leaf_cid)
                    .expect("resident bytes");
                let resident = store.get_local(&leaf_cid).unwrap().unwrap();
                assert!(
                    shared.ptr_eq(&resident),
                    "whole-leaf bytes must be the store's own allocation"
                );
                assert_eq!(
                    binary_store
                        .get_leaf_bytes_sync(&leaf_cid)
                        .expect("owned copy"),
                    leaf_bytes,
                    "the resident bytes are served"
                );
            }
            if let Some(cache) = &binary_store.leaflet_cache {
                let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());
                assert!(
                    cache.get_leaf_bytes(leaf_id).is_none(),
                    "bytes the store already shares must not be charged to the cache"
                );
            }
        }
        assert_eq!(
            store.inner.get_calls(),
            0,
            "resident leaves must not be fetched"
        );
        assert_eq!(
            store.inner.range_calls(),
            0,
            "resident leaves must not be range-read"
        );
        assert!(
            binary_store.remote_leaf_metadata.read().is_empty(),
            "a resident leaf must not take the remote range-read path"
        );
    }

    #[test]
    fn open_leaf_dir_serves_local_files_without_cas_access() {
        let store = LocalFileContentStore::new();
        let leaf_bytes = build_test_leaf_bytes();
        let leaf_cid = run_sync_on_runtime({
            let store = store.clone();
            let leaf_bytes = leaf_bytes.clone();
            async move {
                store
                    .put(ContentKind::IndexLeaf, &leaf_bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .expect("store leaf bytes");

        // Materialize the blob as a local file the store resolves to.
        let local_dir = temp_cache_dir();
        let leaf_path = local_dir.join(format!("{leaf_cid}.fli"));
        std::fs::write(&leaf_path, &leaf_bytes).expect("write local leaf file");
        store.local.write().insert(leaf_cid.clone(), leaf_path);

        let mut binary_store = empty_store(Arc::new(store.clone()));

        // No leaflet cache: every open must still resolve via the local file.
        let dir = binary_store
            .open_leaf_dir(&leaf_cid)
            .expect("uncached local dir open");
        assert_eq!(dir.entries.len(), 1);
        assert_eq!(dir.entries[0].row_count, 5);
        assert_eq!(
            store.cas_calls.load(AtomicOrdering::Relaxed),
            0,
            "local leaf dir must be read from the file, not CAS"
        );

        // With the cache attached: same result, still no CAS access.
        binary_store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(4)));
        for _ in 0..2 {
            let dir2 = binary_store
                .open_leaf_dir(&leaf_cid)
                .expect("cached local dir open");
            assert_eq!(dir2.entries.len(), 1);
            assert_eq!(dir2.entries[0].row_count, 5);
        }
        assert_eq!(
            store.cas_calls.load(AtomicOrdering::Relaxed),
            0,
            "cached local dir opens must not touch CAS either"
        );
        let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref());
        assert!(
            binary_store
                .leaflet_cache
                .as_ref()
                .unwrap()
                .get_leaf_bytes(leaf_id)
                .is_none(),
            "a directory walk must not charge the leaf's bytes to the cache"
        );

        let _ = std::fs::remove_dir_all(local_dir);
    }

    #[test]
    fn novelty_full_iri_namespaces_resolve_before_and_after_indexing() {
        use fluree_db_core::dict_novelty::DictNovelty;

        // Neither special namespace has a prefix: its stored name is the IRI.
        for ns_code in [namespaces::EMPTY, namespaces::OVERFLOW] {
            for initialized in [true, false] {
                let mut store = Arc::new(empty_store(Arc::new(MemoryContentStore::new())));
                let iri = "https://example.org/product/new?x=1&y=2";
                let mut dn = if initialized {
                    DictNovelty::with_watermarks(vec![], 0)
                } else {
                    // Exercise the store-miss fallback independently of the
                    // initialized dictionary's above-watermark fast path.
                    DictNovelty::new_uninitialized()
                };
                let s_id = dn.subjects.assign_or_lookup(ns_code, iri);
                let view = BinaryGraphView::with_novelty(Arc::clone(&store), 0, Some(Arc::new(dn)));
                assert_eq!(
                    view.resolve_subject_iri(s_id).unwrap(),
                    iri,
                    "ns={ns_code}, initialized={initialized}"
                );

                // Once the same entry is persisted, it must decode identically.
                let local_id = SubjectId::from_u64(s_id).local_id();
                drop(view);
                Arc::get_mut(&mut store)
                    .unwrap()
                    .dicts_mut()
                    .subject_forward_packs
                    .insert(
                        ns_code,
                        ForwardPackReader::from_memory(vec![Arc::from(
                            make_subject_pack_bytes(&[(local_id, iri.as_bytes())])
                                .into_boxed_slice(),
                        )])
                        .unwrap(),
                    );
                let persisted = BinaryGraphView::new(store, 0);
                assert_eq!(persisted.resolve_subject_iri(s_id).unwrap(), iri);
            }
        }
    }

    /// A subject stored under its IRI's canonical split, or under OVERFLOW,
    /// resolves to its stored parts without the reverse lookup; every other
    /// subject takes it, and each resolves to what that lookup gives.
    #[test]
    fn subject_sids_skip_the_reverse_lookup_only_for_canonical_splits_and_overflow() {
        use crate::dict::reverse_leaf::{subject_reverse_key, ReverseEntry};

        const EX: u16 = 100;
        // Registered, but its subject's IRI splits under a prefix that is not.
        const EX_A: u16 = 101;
        // Same prefix as EX; the reverse map names EX for it.
        const DUP: u16 = 102;
        // Its IRI's canonical prefix maps back to it, with another suffix.
        const EX_C: u16 = 103;
        let subjects: [(u16, &str); 6] = [
            (EX, "alice"),
            (EX_A, "b/c"),
            (DUP, "carol"),
            (EX_C, "/d"),
            (namespaces::EMPTY, "urn:isbn:123"),
            (namespaces::OVERFLOW, "https://example.org/zed"),
        ];

        let mut store = empty_store(Arc::new(MemoryContentStore::new()));
        store.set_ns_split_mode(NsSplitMode::MostGranular);
        // Full-IRI namespaces have no prefix, as in a real store.
        store.dicts_mut().namespace_codes = Arc::new(HashMap::from([
            (EX, "https://example.org/".to_string()),
            (EX_A, "https://example.org/a/".to_string()),
            (DUP, "https://example.org/".to_string()),
            (EX_C, "https://example.org/c".to_string()),
        ]));
        store.dicts_mut().namespace_reverse = Arc::new(HashMap::from([
            ("https://example.org/".to_string(), EX),
            ("https://example.org/a/".to_string(), EX_A),
            ("https://example.org/c/".to_string(), EX_C),
        ]));
        let mut reverse = Vec::new();
        for (ns_code, suffix) in subjects {
            store.dicts_mut().subject_forward_packs.insert(
                ns_code,
                ForwardPackReader::from_memory(vec![Arc::from(
                    make_subject_pack_bytes(&[(1, suffix.as_bytes())]).into_boxed_slice(),
                )])
                .unwrap(),
            );
            reverse.push(ReverseEntry {
                key: subject_reverse_key(ns_code, suffix.as_bytes()),
                id: SubjectId::new(ns_code, 1).as_u64(),
            });
        }
        reverse.sort_by(|a, b| a.key.cmp(&b.key));
        let tree = Arc::new(build_reverse_reader(reverse));
        store.dicts_mut().subject_reverse_tree = Some(Arc::clone(&tree));
        let store = Arc::new(store);
        let view = BinaryGraphView::new(Arc::clone(&store), 0);

        for (ns_code, suffix) in subjects {
            let s_id = SubjectId::new(ns_code, 1).as_u64();
            let iri = store.resolve_subject_iri(s_id).unwrap();
            let expected = store
                .find_subject_sid(&iri)
                .unwrap()
                .unwrap_or_else(|| store.encode_iri(&iri));
            let lookups = tree.cache_hits();
            assert_eq!(
                view.resolve_subject_sid(s_id).unwrap(),
                expected,
                "{suffix}"
            );
            let lookups = tree.cache_hits() - lookups;
            if ns_code == EX || ns_code == namespaces::OVERFLOW {
                assert_eq!(expected, Sid::new(ns_code, suffix));
                assert_eq!(lookups, 0, "{suffix} needs no reverse lookup");
            } else {
                assert!(lookups > 0, "{suffix} takes the reverse lookup");
            }
        }
    }

    /// An OVERFLOW subject decodes to its stored `Sid`, in subject and object
    /// position, even when another subject holds the same IRI where a lookup
    /// by IRI finds it first: under EMPTY, as #2138 left, or under a coded
    /// prefix. A retraction carrying the twin's `Sid` would name the twin and
    /// leave the stored fact in place.
    #[test]
    fn overflow_subject_decodes_to_its_own_sid_beside_a_twin() {
        use crate::dict::reverse_leaf::subject_reverse_key;

        const IRI: &str = "http://vendors.example/v/1";
        const VENDORS: u16 = 100;
        const VENDORS_PREFIX: &str = "http://vendors.example/v/";
        for (twin_ns, twin_suffix) in [(namespaces::EMPTY, IRI), (VENDORS, "1")] {
            let mut store = empty_store(Arc::new(MemoryContentStore::new()));
            store.set_ns_split_mode(NsSplitMode::MostGranular);
            if twin_ns == VENDORS {
                store.dicts_mut().namespace_codes =
                    Arc::new(HashMap::from([(VENDORS, VENDORS_PREFIX.to_string())]));
                store.dicts_mut().namespace_reverse =
                    Arc::new(HashMap::from([(VENDORS_PREFIX.to_string(), VENDORS)]));
            }
            let mut reverse = Vec::new();
            for (ns_code, suffix) in [(twin_ns, twin_suffix), (namespaces::OVERFLOW, IRI)] {
                store.dicts_mut().subject_forward_packs.insert(
                    ns_code,
                    ForwardPackReader::from_memory(vec![Arc::from(
                        make_subject_pack_bytes(&[(1, suffix.as_bytes())]).into_boxed_slice(),
                    )])
                    .unwrap(),
                );
                reverse.push(ReverseEntry {
                    key: subject_reverse_key(ns_code, suffix.as_bytes()),
                    id: SubjectId::new(ns_code, 1).as_u64(),
                });
            }
            reverse.sort_by(|a, b| a.key.cmp(&b.key));
            store.dicts_mut().subject_reverse_tree = Some(Arc::new(build_reverse_reader(reverse)));
            let store = Arc::new(store);
            assert_eq!(
                store.find_subject_sid(IRI).unwrap(),
                Some(Sid::new(twin_ns, twin_suffix)),
                "a lookup by IRI finds the twin"
            );

            let s_id = SubjectId::new(namespaces::OVERFLOW, 1).as_u64();
            let stored = Sid::new(namespaces::OVERFLOW, IRI);
            let view = BinaryGraphView::new(Arc::clone(&store), 0);
            assert_eq!(
                view.resolve_subject_sid(s_id).unwrap(),
                stored,
                "twin under {twin_ns}"
            );
            assert_eq!(
                store
                    .decode_value_v3(OType::IRI_REF.as_u16(), s_id, 0, 0)
                    .unwrap(),
                FlakeValue::Ref(stored),
                "twin under {twin_ns}"
            );
        }
    }

    #[test]
    fn subject_decodes_are_memoized_per_view() {
        use fluree_db_core::tracking::{Tracker, TrackingOptions};

        let mut store = empty_store(Arc::new(MemoryContentStore::new()));
        store.dicts_mut().namespace_codes =
            Arc::new(HashMap::from([(100, "https://example.org/".to_string())]));
        store.dicts_mut().subject_forward_packs.insert(
            100,
            ForwardPackReader::from_memory(vec![Arc::from(
                make_subject_pack_bytes(&[(1, b"product")]).into_boxed_slice(),
            )])
            .unwrap(),
        );
        let s_id = SubjectId::new(100, 1).as_u64();
        let tracker = Tracker::new(TrackingOptions::all_enabled());
        let view = BinaryGraphView::new(Arc::new(store), 0).with_tracker(tracker.clone());

        let iri = view.resolve_subject_iri(s_id).unwrap();
        assert_eq!(iri, "https://example.org/product");
        let fuel_after_first = tracker.current_micro_fuel().unwrap();
        assert!(
            fuel_after_first > 0,
            "the first decode is a dictionary touch"
        );
        for _ in 0..3 {
            assert_eq!(view.resolve_subject_iri(s_id).unwrap(), iri);
        }
        assert_eq!(
            tracker.current_micro_fuel().unwrap(),
            fuel_after_first,
            "repeat decodes of one id must not touch the dictionaries"
        );

        let sid = view.resolve_subject_sid(s_id).unwrap();
        let fuel_after_sid = tracker.current_micro_fuel().unwrap();
        assert!(fuel_after_sid > fuel_after_first);
        for _ in 0..3 {
            assert_eq!(view.resolve_subject_sid(s_id).unwrap(), sid);
        }
        assert_eq!(tracker.current_micro_fuel().unwrap(), fuel_after_sid);
    }

    #[test]
    fn novelty_subject_iri_preserves_prefix_lookup_and_missing_namespace_errors() {
        use fluree_db_core::dict_novelty::DictNovelty;

        for initialized in [true, false] {
            let mut store = empty_store(Arc::new(MemoryContentStore::new()));
            store.dicts_mut().namespace_codes = Arc::new(HashMap::from([
                (100, "https://example.org/".to_string()),
                (namespaces::BLANK_NODE, "_:".to_string()),
            ]));
            let mut dn = if initialized {
                DictNovelty::with_watermarks(vec![], 0)
            } else {
                DictNovelty::new_uninitialized()
            };
            let ordinary = dn.subjects.assign_or_lookup(100, "product");
            let blank = dn.subjects.assign_or_lookup(namespaces::BLANK_NODE, "b1");
            let new_namespace = dn.subjects.assign_or_lookup(101, "product");
            let unknown = dn.subjects.assign_or_lookup(102, "product");
            let view = BinaryGraphView::with_novelty(Arc::new(store), 0, Some(Arc::new(dn)))
                .with_namespace_codes_fallback(Some(Arc::new(HashMap::from([(
                    101,
                    "https://new.example.org/".to_string(),
                )]))));
            assert_eq!(
                view.resolve_subject_iri(ordinary).unwrap(),
                "https://example.org/product"
            );
            assert_eq!(view.resolve_subject_iri(blank).unwrap(), "_:b1");
            assert_eq!(
                view.resolve_subject_iri(new_namespace).unwrap(),
                "https://new.example.org/product"
            );
            let err = view.resolve_subject_iri(unknown).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
            assert!(err.to_string().contains("no namespace prefix for code=102"));
            let missing = SubjectId::new(namespaces::OVERFLOW, 999).as_u64();
            assert!(view.resolve_subject_iri(missing).is_err());
        }
    }

    #[test]
    fn find_subject_id_uses_full_iri_fallback_when_store_has_it() {
        let mut store = empty_store(Arc::new(MemoryContentStore::new()));

        let full_iri = "https://dblp.org/streams/conf/IEEEpact";
        let s_id = SubjectId::new(namespaces::OVERFLOW, 7).as_u64();

        store.dicts_mut().subject_reverse_tree =
            Some(Arc::new(build_reverse_reader(vec![ReverseEntry {
                key: crate::dict::reverse_leaf::subject_reverse_key(
                    namespaces::OVERFLOW,
                    full_iri.as_bytes(),
                ),
                id: s_id,
            }])));
        store.dicts_mut().subject_forward_packs.insert(
            namespaces::OVERFLOW,
            ForwardPackReader::from_memory(vec![Arc::from(
                make_subject_pack_bytes(&[(7, full_iri.as_bytes())]).into_boxed_slice(),
            )])
            .unwrap(),
        );

        assert_eq!(store.find_subject_id(full_iri).unwrap(), Some(s_id));
        assert_eq!(
            store.find_subject_sid(full_iri).unwrap(),
            Some(Sid::new(namespaces::OVERFLOW, full_iri))
        );
    }

    /// After a by-parts miss, the IRI's other keys are tried and the one that
    /// missed is not: a subject stored whole, or under the IRI's split, is
    /// still found, and the split that just missed is not searched again.
    #[cfg(feature = "test-counters")]
    #[test]
    fn a_lookup_after_a_parts_miss_skips_the_key_that_missed() {
        use crate::dict::reverse_leaf::subject_reverse_key;
        const EX: u16 = 100;
        let prefix = "https://example.org/";
        let whole = "https://example.org/whole";
        let split = "https://example.org/split";
        let mut store = empty_store(Arc::new(MemoryContentStore::new()));
        store.set_ns_split_mode(NsSplitMode::MostGranular);
        store.dicts_mut().namespace_codes = Arc::new(HashMap::from([(EX, prefix.to_string())]));
        store.dicts_mut().namespace_reverse = Arc::new(HashMap::from([(prefix.to_string(), EX)]));
        let whole_id = SubjectId::new(namespaces::OVERFLOW, 7).as_u64();
        let split_id = SubjectId::new(EX, 8).as_u64();
        let mut entries = vec![
            ReverseEntry {
                key: subject_reverse_key(namespaces::OVERFLOW, whole.as_bytes()),
                id: whole_id,
            },
            ReverseEntry {
                key: subject_reverse_key(EX, b"split"),
                id: split_id,
            },
        ];
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        store.dicts_mut().subject_reverse_tree = Some(Arc::new(build_reverse_reader(entries)));
        store.dicts_mut().subject_forward_packs.insert(
            namespaces::OVERFLOW,
            ForwardPackReader::from_memory(vec![Arc::from(
                make_subject_pack_bytes(&[(7, whole.as_bytes())]).into_boxed_slice(),
            )])
            .unwrap(),
        );

        let lookups = |f: &dyn Fn() -> Option<u64>| {
            let before = store.subject_reverse_leaf_lookups();
            let found = f();
            (found, store.subject_reverse_leaf_lookups() - before)
        };
        // The split missed: only the whole-IRI key is left, and it is absent.
        // (Both keys sort inside the tree, so each reaches a leaf.)
        let absent = "https://example.org/unknown";
        assert_eq!(
            lookups(&|| store
                .find_subject_id_after_parts_miss(EX, "unknown", absent)
                .unwrap()),
            (None, 1)
        );
        assert_eq!(
            lookups(&|| store.find_subject_id(absent).unwrap()),
            (None, 2)
        );
        // Stored whole: found after the split misses.
        assert_eq!(
            lookups(&|| store
                .find_subject_id_after_parts_miss(EX, "whole", whole)
                .unwrap()),
            (Some(whole_id), 1)
        );
        // The whole IRI missed: the split is still tried, and finds it.
        assert_eq!(
            lookups(&|| store
                .find_subject_id_after_parts_miss(namespaces::OVERFLOW, split, split)
                .unwrap()),
            (Some(split_id), 1)
        );
    }

    /// A dt id past the `OType` payload width can only come from a damaged or
    /// future-format row. Decoding it yields an unknown value.
    #[test]
    fn decode_value_from_kind_dt_past_payload_width_is_null() {
        use fluree_db_core::o_type::OType;

        let cs: Arc<dyn ContentStore> = Arc::new(CountingContentStore::new());
        let store = empty_store(cs);

        for dt in [OType::MAX_PAYLOAD + 1, u16::MAX] {
            let o_kind = ObjKind::LEX_ID.as_u8();
            assert_eq!(
                store.o_type_from_kind(o_kind, dt, 0),
                OType::RESERVED.as_u16()
            );
            let val = store
                .decode_value_from_kind(o_kind, 7, 0, dt, 0, 0)
                .unwrap();
            assert_eq!(val, FlakeValue::Null, "dt {dt}");
        }
    }

    /// Regression test for fluree/db-r#142: legacy data where integral doubles
    /// were stored as NUM_INT but the property datatype is xsd:double/float.
    /// decode_value_from_kind must detect the mismatch and convert i64 → f64
    /// instead of reinterpreting integer bits as IEEE 754.
    #[test]
    fn decode_value_from_kind_num_int_with_float_datatype() {
        use fluree_db_core::ids::DatatypeDictId;

        let cs: Arc<dyn ContentStore> = Arc::new(CountingContentStore::new());
        let store = empty_store(cs);

        let int_key = ObjKey::encode_i64(1_350_000).as_u64();

        // NUM_INT + dt=DOUBLE → should return Double(1350000.0), not garbage.
        let val = store
            .decode_value_from_kind(
                ObjKind::NUM_INT.as_u8(),
                int_key,
                0, // p_id
                DatatypeDictId::DOUBLE.as_u16(),
                0, // lang_id
                0, // g_id
            )
            .unwrap();
        assert_eq!(val, FlakeValue::Double(1_350_000.0));

        // NUM_INT + dt=FLOAT → same fix applies.
        let val = store
            .decode_value_from_kind(
                ObjKind::NUM_INT.as_u8(),
                int_key,
                0,
                DatatypeDictId::FLOAT.as_u16(),
                0,
                0,
            )
            .unwrap();
        assert_eq!(val, FlakeValue::Double(1_350_000.0));

        // NUM_INT + dt=INTEGER → should still decode as Long (no mismatch).
        let val = store
            .decode_value_from_kind(
                ObjKind::NUM_INT.as_u8(),
                int_key,
                0,
                DatatypeDictId::INTEGER.as_u16(),
                0,
                0,
            )
            .unwrap();
        assert_eq!(val, FlakeValue::Long(1_350_000));
    }

    /// Regression guard: `LeafletCache` single-flight must not starve a small
    /// runtime. N callers contending on the same cold dict-leaf key (1 leader
    /// runs the load under `block_in_place`, the rest wait) must all complete
    /// on a 2-worker runtime. Before the fix the waiters parked both workers
    /// synchronously with no `block_in_place`, so nothing drove the reactor and
    /// the leader's `block_on` never completed — a hard, container-burning wedge
    /// (the residual after the dict/pack bridge fix). Watchdog'd so a regression
    /// fails instead of hanging.
    #[test]
    fn leaflet_cache_single_flight_frees_workers_under_contention() {
        use crate::read::leaflet_cache::LeafletCache;
        use std::sync::mpsc;
        use std::time::Duration;

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let done = rt.block_on(async {
                let cache = std::sync::Arc::new(LeafletCache::with_max_mb(64));
                let handle = tokio::runtime::Handle::current();
                let mut tasks = Vec::new();
                for _ in 0..8 {
                    let c = std::sync::Arc::clone(&cache);
                    let h = handle.clone();
                    tasks.push(tokio::spawn(async move {
                        // All 8 contend on the SAME cold key: 1 leader, 7 waiters.
                        c.try_get_or_load_dict_leaf(0xABCD_u128, || {
                            // Leader load bridges to async S3, like the dict path.
                            tokio::task::block_in_place(|| {
                                h.block_on(async {
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                });
                            });
                            Ok::<_, std::io::Error>(std::sync::Arc::from(
                                vec![1u8, 2, 3].into_boxed_slice(),
                            ))
                        })
                    }));
                }
                let mut ok = 0usize;
                for t in tasks {
                    if matches!(t.await, Ok(Ok(_))) {
                        ok += 1;
                    }
                }
                ok
            });
            let _ = tx.send(done);
        });

        match rx.recv_timeout(Duration::from_secs(8)) {
            Ok(n) => assert_eq!(
                n, 8,
                "all single-flight callers must complete on a 2-worker runtime"
            ),
            Err(_) => panic!(
                "LeafletCache single-flight wedged a 2-worker runtime under contention (regression)"
            ),
        }
    }

    /// Regression guard for the multi-query worker-starvation wedge.
    ///
    /// `run_sync_on_runtime` is the sync→async bridge for all CAS-backed index
    /// reads (leaf bytes, dict-tree leaves, forward packs). It must free the
    /// runtime's workers under fan-out so N > `worker_threads` concurrent
    /// bridges all complete. The pre-fix dict/pack bridges hand-rolled
    /// `thread::spawn` + outer-`Handle::block_on` + `recv`/`join` with no
    /// `block_in_place`, so on a small (2-worker) runtime every worker parked
    /// in `recv` with nothing left to drive the reactor — a hard deadlock.
    ///
    /// Driven on a child thread with a `recv_timeout` watchdog so a regression
    /// fails the test instead of hanging the suite.
    #[test]
    fn run_sync_on_runtime_frees_workers_under_fanout() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let done = rt.block_on(async {
                let mut tasks = Vec::new();
                for _ in 0..32 {
                    tasks.push(tokio::spawn(async {
                        // Bridge a simulated async CAS read from sync code, just
                        // like the dict/pack/leaf read paths do.
                        run_sync_on_runtime(async {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok::<(), std::io::Error>(())
                        })
                    }));
                }
                let mut ok = 0usize;
                for t in tasks {
                    if matches!(t.await, Ok(Ok(()))) {
                        ok += 1;
                    }
                }
                ok
            });
            let _ = tx.send(done);
        });

        match rx.recv_timeout(Duration::from_secs(8)) {
            Ok(done) => assert_eq!(
                done, 32,
                "all bridged fetches must complete on a 2-worker runtime"
            ),
            Err(_) => {
                panic!("run_sync_on_runtime wedged a 2-worker runtime under fan-out (regression)")
            }
        }
    }

    /// Regression guard for the Lambda/Solo remote leaf-fetch failure mode.
    ///
    /// Fast-path leaf scans can run on Rayon workers with no ambient Tokio
    /// runtime. The bridge must use the long-lived process-wide helper runtime
    /// in that case, not create and drop a fresh runtime per fetch.
    #[test]
    fn run_sync_on_runtime_no_runtime_fanout_uses_shared_runtime() {
        use std::sync::mpsc;
        use std::time::Duration;

        assert!(tokio::runtime::Handle::try_current().is_err());

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..32 {
                workers.push(std::thread::spawn(|| {
                    run_sync_on_runtime(async {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        Ok::<(), std::io::Error>(())
                    })
                }));
            }

            let mut ok = 0usize;
            for worker in workers {
                if matches!(worker.join(), Ok(Ok(()))) {
                    ok += 1;
                }
            }
            let _ = tx.send(ok);
        });

        match rx.recv_timeout(Duration::from_secs(8)) {
            Ok(done) => assert_eq!(
                done, 32,
                "all no-runtime bridged fetches must complete on the shared helper runtime"
            ),
            Err(_) => {
                panic!("run_sync_on_runtime wedged no-runtime fan-out on shared helper runtime")
            }
        }
    }

    /// Leaves of a store whose whole local reads decrypt everything, read
    /// through a range source instead.
    pub(crate) mod ranged_local {
        use super::*;
        use crate::read::column_loader::{load_columns_cached_via_handle, LeafletDecodeSpec};
        use crate::read::column_types::{ColumnProjection, ColumnSet};
        use crate::read::leaf_access::{FullBlobLeafHandle, LeafHandle};
        use fluree_db_core::RangeSource;
        use std::ops::Range;
        use std::sync::Mutex;

        /// Plaintext served by range, recording each request, standing in
        /// for a segmented envelope whose reads cost `unit`-byte segments.
        #[derive(Debug)]
        pub(crate) struct RecordingSource {
            bytes: Vec<u8>,
            unit: u64,
            identity: u128,
            reads: Mutex<Vec<Range<u64>>>,
        }

        impl RecordingSource {
            pub(crate) fn reads(&self) -> Vec<Range<u64>> {
                self.reads.lock().unwrap().clone()
            }
        }

        impl RangeSource for RecordingSource {
            fn len(&self) -> u64 {
                self.bytes.len() as u64
            }

            fn read_range(&self, range: Range<u64>) -> fluree_db_core::Result<Vec<u8>> {
                self.reads.lock().unwrap().push(range.clone());
                let len = self.bytes.len() as u64;
                let start = range.start.min(len) as usize;
                let end = range.end.min(len).max(range.start.min(len)) as usize;
                Ok(self.bytes[start..end].to_vec())
            }

            fn read_unit(&self) -> u64 {
                self.unit
            }

            fn cache_weight(&self) -> usize {
                1024
            }

            fn cache_identity(&self) -> u128 {
                self.identity
            }
        }

        /// A store whose local reads decrypt: whole reads are counted, and
        /// `ranged` stores open a [`RecordingSource`] per object.
        #[derive(Debug, Clone)]
        pub(crate) struct SegmentedContentStore {
            inner: MemoryContentStore,
            ranged: bool,
            unit: u64,
            pub(crate) whole_reads: Arc<AtomicUsize>,
            pub(crate) opens: Arc<AtomicUsize>,
            pub(crate) sources: Arc<Mutex<Vec<Arc<RecordingSource>>>>,
        }

        impl SegmentedContentStore {
            pub(crate) fn new(ranged: bool) -> Self {
                Self {
                    inner: MemoryContentStore::new(),
                    ranged,
                    unit: 4096,
                    whole_reads: Arc::new(AtomicUsize::new(0)),
                    opens: Arc::new(AtomicUsize::new(0)),
                    sources: Arc::new(Mutex::new(Vec::new())),
                }
            }

            pub(crate) fn put_sync(&self, kind: ContentKind, bytes: &[u8]) -> ContentId {
                let inner = self.inner.clone();
                let bytes = bytes.to_vec();
                run_sync_on_runtime(async move {
                    inner
                        .put(kind, &bytes)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))
                })
                .expect("store bytes")
            }

            /// Every range read so far, across sources.
            pub(crate) fn reads(&self) -> Vec<Range<u64>> {
                self.sources
                    .lock()
                    .unwrap()
                    .iter()
                    .flat_map(|s| s.reads())
                    .collect()
            }
        }

        #[async_trait]
        impl ContentStore for SegmentedContentStore {
            async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
                self.inner.has(id).await
            }

            async fn get(
                &self,
                id: &ContentId,
            ) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
                self.inner.get(id).await
            }

            async fn put(
                &self,
                kind: ContentKind,
                bytes: &[u8],
            ) -> fluree_db_core::Result<ContentId> {
                self.inner.put(kind, bytes).await
            }

            async fn put_with_id(
                &self,
                id: &ContentId,
                bytes: &[u8],
            ) -> fluree_db_core::Result<()> {
                self.inner.put_with_id(id, bytes).await
            }

            async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
                self.inner.release(id).await
            }

            fn get_local(
                &self,
                id: &ContentId,
            ) -> fluree_db_core::Result<Option<fluree_db_core::ContentBytes>> {
                self.whole_reads.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(self.inner.get_local(id)?.map(|bytes| bytes.to_vec().into()))
            }

            fn get_local_ranged(
                &self,
                id: &ContentId,
            ) -> fluree_db_core::Result<Option<Arc<dyn RangeSource>>> {
                if !self.ranged {
                    return Ok(None);
                }
                let Some(bytes) = self.inner.get_local(id)? else {
                    return Ok(None);
                };
                self.opens.fetch_add(1, AtomicOrdering::SeqCst);
                let source = Arc::new(RecordingSource {
                    bytes: bytes.to_vec(),
                    unit: self.unit,
                    // One object of one store, as an envelope's identity is.
                    identity: xxhash_rust::xxh3::xxh3_128(&id.to_bytes()),
                    reads: Mutex::new(Vec::new()),
                });
                self.sources.lock().unwrap().push(Arc::clone(&source));
                Ok(Some(source))
            }

            fn costly_local_reads(&self) -> bool {
                true
            }
        }

        fn setup(ranged: bool) -> (SegmentedContentStore, BinaryIndexStore, ContentId, Vec<u8>) {
            let info = build_large_test_leaf_info();
            let cs = SegmentedContentStore::new(ranged);
            let leaf_cid = cs.put_sync(ContentKind::IndexLeaf, &info.leaf_bytes);
            let mut store = empty_store(Arc::new(cs.clone()));
            store.leaflet_cache = Some(Arc::new(LeafletCache::with_max_mb(64)));
            (cs, store, leaf_cid, info.leaf_bytes)
        }

        fn spec(leaf_cid: &ContentId, leaflet_idx: u32, columns: ColumnSet) -> LeafletDecodeSpec {
            LeafletDecodeSpec {
                leaf_id: xxhash_rust::xxh3::xxh3_128(leaf_cid.to_bytes().as_ref()),
                leaflet_idx,
                order: RunSortOrder::Post,
                decode_set: columns,
            }
        }

        fn okey_and_sid() -> ColumnSet {
            let mut columns = ColumnSet::EMPTY;
            columns.insert(crate::format::column_block::ColumnId::OKey);
            columns.insert(crate::format::column_block::ColumnId::SId);
            columns
        }

        fn bytes_read(reads: &[Range<u64>], len: u64) -> u64 {
            reads
                .iter()
                .map(|r| r.end.min(len) - r.start.min(len))
                .sum()
        }

        /// One leaflet of a large leaf costs its directory and that
        /// leaflet's column blocks; the whole leaf is never read, and the
        /// columns match a whole-blob decode.
        #[test]
        fn a_leaflet_read_decrypts_only_what_it_needs() {
            let (cs, store, leaf_cid, leaf_bytes) = setup(true);
            let cache = store.leaflet_cache.clone().unwrap();
            let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
            let leaflets = handle.dir().entries.len();
            assert!(leaflets > 4, "the fixture spans several leaflets");

            let batch = load_columns_cached_via_handle(
                handle.as_ref(),
                &cache,
                spec(&leaf_cid, 3, okey_and_sid()),
            )
            .unwrap();
            let whole = FullBlobLeafHandle::new(leaf_bytes.clone(), None, 0).unwrap();
            let projection = ColumnProjection {
                output: okey_and_sid(),
                internal: ColumnSet::EMPTY,
            };
            let expected = whole
                .load_columns(3, &projection, RunSortOrder::Post)
                .unwrap();
            assert_eq!(batch.row_count, expected.row_count);
            for row in 0..batch.row_count {
                assert_eq!(batch.o_key.get_or(row, 0), expected.o_key.get_or(row, 0));
                assert_eq!(batch.s_id.get_or(row, 0), expected.s_id.get_or(row, 0));
            }

            assert_eq!(
                cs.whole_reads.load(AtomicOrdering::SeqCst),
                0,
                "no whole read"
            );
            let len = leaf_bytes.len() as u64;
            let read = bytes_read(&cs.reads(), len);
            assert!(
                read < len / 2,
                "read {read} of a {len}-byte leaf for one leaflet of {leaflets}"
            );
        }

        /// A leaflet the cache holds decoded is served without reading the
        /// leaf, and the leaf's source is opened once across opens.
        #[test]
        fn decoded_leaflets_and_open_sources_are_reused() {
            let (cs, store, leaf_cid, _) = setup(true);
            let cache = store.leaflet_cache.clone().unwrap();
            for _ in 0..3 {
                let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
                load_columns_cached_via_handle(
                    handle.as_ref(),
                    &cache,
                    spec(&leaf_cid, 2, okey_and_sid()),
                )
                .unwrap();
            }
            assert_eq!(
                cs.opens.load(AtomicOrdering::SeqCst),
                1,
                "source opened once"
            );
            let reads = cs.reads();
            let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
            load_columns_cached_via_handle(
                handle.as_ref(),
                &cache,
                spec(&leaf_cid, 2, okey_and_sid()),
            )
            .unwrap();
            assert_eq!(cs.reads(), reads, "a cached leaflet reads nothing");
        }

        /// A scan reads leaflet by leaflet: never the whole leaf at once,
        /// and about the leaf's bytes in total.
        #[test]
        fn a_scan_never_holds_the_leaf_whole() {
            let (cs, store, leaf_cid, leaf_bytes) = setup(true);
            let cache = store.leaflet_cache.clone().unwrap();
            let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
            for idx in 0..handle.dir().entries.len() {
                load_columns_cached_via_handle(
                    handle.as_ref(),
                    &cache,
                    spec(&leaf_cid, idx as u32, okey_and_sid()),
                )
                .unwrap();
            }
            let len = leaf_bytes.len() as u64;
            let reads = cs.reads();
            let largest = reads
                .iter()
                .map(|r| r.end.min(len) - r.start)
                .max()
                .unwrap();
            assert!(largest < len / 4, "largest read {largest} of {len}");
            assert!(bytes_read(&reads, len) <= len + 4096 * reads.len() as u64);
            assert_eq!(cs.whole_reads.load(AtomicOrdering::SeqCst), 0);
        }

        /// Readers that load columns without the decoded cache, as scan
        /// fast paths do, read each of a leaf's units from the source once:
        /// the decrypted units are kept in the leaflet cache.
        #[test]
        fn uncached_column_loads_read_each_unit_once() {
            let (cs, store, leaf_cid, _) = setup(true);
            let projection = ColumnProjection {
                output: okey_and_sid(),
                internal: ColumnSet::EMPTY,
            };
            let scan = || {
                let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
                for idx in 0..handle.dir().entries.len() {
                    handle
                        .load_columns(idx, &projection, RunSortOrder::Post)
                        .unwrap();
                }
            };
            scan();
            let reads = cs.reads();
            assert!(
                reads.iter().all(|r| r.start % 4096 == 0),
                "whole units: {reads:?}"
            );
            scan();
            assert_eq!(
                cs.reads().len(),
                reads.len(),
                "a second scan decrypts nothing"
            );
            let cache = store.leaflet_cache.as_ref().unwrap();
            assert!(cache
                .occupancy()
                .iter()
                .any(|(kind, _, _)| *kind == "source-unit"));
        }

        /// A directory walk reads the leaf's prefix and keeps nothing but
        /// the decoded directory.
        #[test]
        fn a_directory_walk_reads_the_prefix_and_keeps_no_source() {
            let (cs, store, leaf_cid, _) = setup(true);
            let dir = store.open_leaf_dir(&leaf_cid).unwrap();
            assert!(!dir.entries.is_empty());
            let reads = cs.reads();
            assert!(
                reads
                    .iter()
                    .all(|r| r.start < crate::read::leaf_access::SPECULATIVE_HEADER_DIR_BYTES),
                "{reads:?}"
            );
            let cache = store.leaflet_cache.as_ref().unwrap();
            assert!(
                cache
                    .occupancy()
                    .iter()
                    .all(|(kind, _, _)| *kind != "ranged-leaf"),
                "a walk does not keep the source"
            );
            assert_eq!(cs.whole_reads.load(AtomicOrdering::SeqCst), 0);
        }

        /// Column blocks within one read unit of each other are one read,
        /// so a segment between them is not decrypted twice: POST stores
        /// `o_key`, `s_id`, `t` in that order, and the `s_id` block skipped
        /// here is wider than the default gap but narrower than the unit.
        #[test]
        fn blocks_within_a_read_unit_are_one_read() {
            let info = build_large_test_leaf_info();
            let cs = SegmentedContentStore {
                unit: 64 * 1024,
                ..SegmentedContentStore::new(true)
            };
            let leaf_cid = cs.put_sync(ContentKind::IndexLeaf, &info.leaf_bytes);
            let store = empty_store(Arc::new(cs.clone()));
            let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
            let entry = &handle.dir().entries[5];
            let sid = entry
                .column_refs
                .iter()
                .find(|r| r.col_id == crate::format::column_block::ColumnId::SId.to_u16())
                .unwrap();
            assert!(
                sid.compressed_len > 4096,
                "the skipped block outgrows the default gap"
            );

            let before = cs.reads().len();
            let mut columns = ColumnSet::EMPTY;
            columns.insert(crate::format::column_block::ColumnId::OKey);
            columns.insert(crate::format::column_block::ColumnId::T);
            let projection = ColumnProjection {
                output: columns,
                internal: ColumnSet::EMPTY,
            };
            handle
                .load_columns(5, &projection, RunSortOrder::Post)
                .unwrap();
            assert_eq!(cs.reads().len() - before, 1);
        }

        /// A store that reads a leaf only whole (an older envelope) keeps
        /// the whole-leaf lane.
        #[test]
        fn a_leaf_without_a_ranged_source_is_read_whole() {
            let (cs, store, leaf_cid, _) = setup(false);
            let cache = store.leaflet_cache.clone().unwrap();
            let handle = store.open_leaf_handle(&leaf_cid, None, false).unwrap();
            load_columns_cached_via_handle(
                handle.as_ref(),
                &cache,
                spec(&leaf_cid, 1, okey_and_sid()),
            )
            .unwrap();
            assert_eq!(cs.whole_reads.load(AtomicOrdering::SeqCst), 1);
            assert!(cs.reads().is_empty());
        }
    }
}
