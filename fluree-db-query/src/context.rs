//! Execution context for query operators
//!
//! The `ExecutionContext` provides access to database state and configuration
//! needed by operators during execution.

use crate::bm25::{Bm25IndexProvider, Bm25SearchProvider};
use crate::dataset::{
    ActiveGraph, ActiveGraphs, DataSet, GraphRef, MemberKind, MemberPolicy, PolicySource,
};
use crate::error::QueryError;
use crate::index_scope::{IndexMember, IndexScope, MemberSet, ScopeKind};
use crate::policy::{GraphPolicies, QueryPolicyEnforcer};
use crate::r2rml::{R2rmlProvider, R2rmlTableProvider};
use crate::remote_service::RemoteServiceExecutor;
use crate::var_registry::VarRegistry;
use crate::vector::VectorIndexProvider;
use fluree_db_binary_index::{BinaryGraphView, BinaryIndexStore, FulltextArena, TermView};
use fluree_db_core::comparator::IndexType;
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::{
    GraphDbRef, GraphId, LedgerSnapshot, NoOverlay, OverlayProvider, QueryCancellation,
    RuntimeSmallDicts, Sid, Tracker, FIRST_USER_GRAPH_ID,
};

use crate::term_source::{binary_range_provider, TermSource};
use fluree_db_binary_index::wasm_compat::SpatialIndexProvider;
use fluree_vocab::namespaces::{FLUREE_DB, JSON_LD, OGC_GEO, RDF, XSD};
use fluree_vocab::{geo_names, xsd_names};
use rustc_hash::FxHashMap;
use std::collections::HashMap;

/// R3-B: the query memory budget in bytes for the in-memory join-build / aggregate
/// fold guards, computed ONCE per process. `FLUREE_QUERY_MEMORY_BUDGET_BYTES`
/// overrides (0 disables the guard); otherwise ~78% of the detected container /
/// system memory limit, or an 8 GiB absolute fallback if detection fails. On the
/// 10240 MB query Lambda (its cgroup limit) this is ~8 GiB — aborting typed ~2 GiB
/// before the hard `Runtime.OutOfMemory`.
pub fn query_memory_budget_bytes() -> usize {
    use std::sync::OnceLock;
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        if let Ok(v) = std::env::var("FLUREE_QUERY_MEMORY_BUDGET_BYTES") {
            if let Ok(n) = v.trim().parse::<usize>() {
                return n; // explicit override; 0 disables the guard
            }
        }
        // 8 GiB on 64-bit; wasm32 usize is 32-bit, and browser wasm memory
        // tops out at 4 GiB — use 1 GiB there. SEAM(wasm): budgets are usize.
        #[cfg(not(target_arch = "wasm32"))]
        const FALLBACK: usize = 8 * 1024 * 1024 * 1024; // 8 GiB
        #[cfg(target_arch = "wasm32")]
        const FALLBACK: usize = 1024 * 1024 * 1024; // 1 GiB
        match detect_container_memory_bytes() {
            Some(total) => total / 100 * 78,
            None => FALLBACK,
        }
    })
}

/// [`ExecutionContext::checkpoint`] for code that holds only the query's
/// cancellation handle, such as a table provider decoding files before its
/// scan hands on a first batch: a cancellation first, then the memory budget.
pub fn checkpoint_handle(cancellation: &QueryCancellation) -> Result<(), QueryError> {
    if let Some(reason) = cancellation.reason() {
        return Err(QueryError::Cancelled { reason });
    }
    check_memory_budget(cancellation)
}

/// The memory-budget half of a checkpoint: the handle's pinned ceiling when
/// set, else the process default ([`query_memory_budget_bytes`]); 0 disables it.
fn check_memory_budget(cancellation: &QueryCancellation) -> Result<(), QueryError> {
    let budget = cancellation
        .memory_limit()
        .unwrap_or_else(query_memory_budget_bytes);
    if budget != 0 {
        let used = cancellation.allocated_bytes();
        if used > budget {
            return Err(QueryError::MemoryBudgetExceeded {
                used_bytes: used,
                budget_bytes: budget,
            });
        }
    }
    Ok(())
}

/// R3-B: per-binding byte estimate for the approximate memory-budget accounting.
/// Derived from the true stack size of a [`Binding`](crate::binding::Binding)
/// (`size_of::<Binding>()` = 88 bytes, documented at `binding.rs:14-17`) rather
/// than a hand-picked number, so it can never silently under-count the stack
/// footprint the way the previous `64` did (a 27% under-count of the 88-byte enum).
///
/// This still under-counts the HEAP a binding owns: an IRI-bearing row
/// (`Binding::Iri(Arc<str>)`, `IriMatch { iri: Arc<str>, ledger_alias: Arc<str> }`,
/// or a `Lit` with a `String` value) carries ~50-70 bytes of `Arc<str>` payload
/// the stack size does not see, so a wide R2RML/Iceberg crawl of IRI rows is still
/// counted at roughly 1/2.2 of its true resident bytes. Over-counting is safe (a
/// too-tight budget only aborts a query already near OOM); this constant deliberately
/// stays a floor. A heap-aware per-binding estimate is a documented follow-up.
pub const BINDING_EST_BYTES: usize = std::mem::size_of::<crate::binding::Binding>();
/// F-AUD-3 site D: compile-time guard. The estimate must never drop below the
/// true `Binding` stack size — refusing any future edit that pins a smaller magic
/// number (the very regression the `64` was). Trivially holds while it is DEFINED
/// as `size_of`, and bites the moment someone changes that.
const _: () = assert!(BINDING_EST_BYTES >= std::mem::size_of::<crate::binding::Binding>());
/// R3-B: conservative per-group overhead estimate (key bindings + aggregate state).
/// A flat estimate — like [`BINDING_EST_BYTES`] it ignores per-group heap (e.g. a
/// `GROUP_CONCAT`/`Collect` accumulator), the same documented conservatism.
pub const GROUP_EST_BYTES: usize = 128;

/// F-AUD-3 site C: divisor applied to the process memory budget to derive a
/// per-query ceiling, read from `FLUREE_QUERY_BUDGET_SHARE_DIV`. Default `1` (and
/// any unparseable/zero value floors to `1`), which makes the per-query ceiling
/// equal to the full budget — byte-for-byte today's behavior. Set it to the
/// deployment's expected max query concurrency (e.g. a Lambda's reserved
/// concurrency) so N concurrent queries share the budget instead of each
/// comparing its own counter against the FULL budget (the over-admission V2 §3
/// describes: two queries each accounting 5 GB both read "under 8 GB" while the
/// node sits at 10 GB). See [`per_query_memory_ceiling`].
///
/// This is the sound, minimal static form. A dynamic divisor equal to the ACTUAL
/// live concurrency (so a lone query keeps the full budget) needs a process-wide
/// active-*top-level*-query count — which only the server request boundary
/// (`fluree-db-server/src/query_control.rs`) can measure without miscounting
/// nested policy/reasoning/sub-queries that re-enter the engine. Deferred there.
pub fn query_budget_share_div() -> usize {
    std::env::var("FLUREE_QUERY_BUDGET_SHARE_DIV")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(1)
        .max(1)
}

/// F-AUD-3 site C: the per-query memory ceiling = `full_budget / share_div`, with
/// `share_div` floored at 1. `share_div == 1` returns the full budget unchanged.
/// Pure so the division is unit-testable without touching the environment.
pub fn per_query_memory_ceiling(full_budget: usize, share_div: usize) -> usize {
    full_budget / share_div.max(1)
}

/// Best-effort container/system memory limit (cgroup v2 → cgroup v1 →
/// `/proc/meminfo`). `None` where none is readable (e.g. macOS dev), where the
/// caller uses the absolute fallback. A cgroup "unlimited" sentinel (non-numeric
/// `max`, or an absurd v1 value) reads as undetectable so the guard uses the
/// fallback, not a bogus huge budget.
fn detect_container_memory_bytes() -> Option<usize> {
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        if let Ok(n) = s.trim().parse::<usize>() {
            return Some(n); // numeric v2 limit; "max" (unlimited) falls through
        }
    }
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        if let Ok(n) = s.trim().parse::<u64>() {
            if n < (1u64 << 62) {
                return Some(usize::try_from(n).unwrap_or(usize::MAX));
            }
        }
    }
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        for line in s.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let rest = rest.trim().strip_suffix("kB").unwrap_or(rest).trim();
                if let Ok(kb) = rest.parse::<usize>() {
                    return Some(kb * 1024);
                }
            }
        }
    }
    None
}
use std::sync::{Arc, Mutex};

/// Key for the per-query constant→`s_id` memo ([`ConstSidMemo`]).
///
/// A FILTER like `<iri> != ?var` (or `sid != ?var`) resolves the constant side
/// to an internal subject id via a dictionary reverse-lookup. That result is
/// invariant across rows, so it is memoized once per query rather than redone
/// per row (a dominant cost on selective-filter workloads such as BSBM Explore).
///
/// Every key is the constant itself, never where its expression lives. A
/// correlated UNION, MINUS or OPTIONAL builds an operator tree per input row,
/// each with its own copy of the FILTER expression, and drops it before the
/// next; an address-based key could then read back a constant freed with an
/// earlier tree (#2385). Borrowed, so a lookup allocates nothing.
#[derive(Clone, Copy, Debug)]
pub enum ConstSidKey<'a> {
    /// An `IRI("…")` operand (how SPARQL and JSON-LD lower an IRI constant),
    /// by the string it names, read off the expression before evaluating it.
    /// Kept apart from [`Self::Iri`]: its value is whatever the operand
    /// evaluates to (a SID when the snapshot knows the namespace), not always a
    /// lookup by full IRI.
    IriLiteral(&'a str),
    /// A constant full IRI, as evaluated.
    Iri(&'a str),
    /// A constant SID: namespace code + name.
    Sid(u16, &'a str),
}

/// The per-query constant→`s_id` memo; see [`ConstSidKey`].
#[derive(Debug, Default)]
pub struct ConstSidMemo {
    iri_literals: FxHashMap<Box<str>, Option<u64>>,
    iris: FxHashMap<Box<str>, Option<u64>>,
    sids: FxHashMap<u16, FxHashMap<Box<str>, Option<u64>>>,
}

impl ConstSidMemo {
    /// The memoized `s_id` for `key`: `Some(None)` when the constant was
    /// resolved and isn't an indexed subject, `None` when it isn't memoized.
    pub fn get(&self, key: ConstSidKey<'_>) -> Option<Option<u64>> {
        match key {
            ConstSidKey::IriLiteral(iri) => self.iri_literals.get(iri),
            ConstSidKey::Iri(iri) => self.iris.get(iri),
            ConstSidKey::Sid(ns, name) => self.sids.get(&ns).and_then(|names| names.get(name)),
        }
        .copied()
    }

    pub fn insert(&mut self, key: ConstSidKey<'_>, s_id: Option<u64>) {
        match key {
            ConstSidKey::IriLiteral(iri) => self.iri_literals.insert(iri.into(), s_id),
            ConstSidKey::Iri(iri) => self.iris.insert(iri.into(), s_id),
            ConstSidKey::Sid(ns, name) => {
                self.sids.entry(ns).or_default().insert(name.into(), s_id)
            }
        };
    }

    /// The `s_id` memoized in `cache` for `key`, or on a miss the one
    /// `resolve` returns, memoized before it's handed back. The lock is
    /// released while `resolve` runs, so a resolver that evaluates an
    /// expression or reads the dictionary never holds it. An error is
    /// returned as is and memoizes nothing.
    pub fn get_or_resolve(
        cache: &Mutex<Self>,
        key: ConstSidKey<'_>,
        resolve: impl FnOnce() -> Result<Option<u64>, QueryError>,
    ) -> Result<Option<u64>, QueryError> {
        let lock = || {
            cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let cached = lock().get(key);
        if let Some(s_id) = cached {
            return Ok(s_id);
        }
        let s_id = resolve()?;
        lock().insert(key, s_id);
        Ok(s_id)
    }
}

/// Per-query memo for constant subject-id resolution (see [`ConstSidKey`]).
///
/// Owned by the [`ExecutionContext`], which holds exactly one store/snapshot, so
/// the memo is correctly scoped — no cross-ledger aliasing. `Arc<Mutex<…>>` so
/// derived per-graph contexts can share it and the context stays `Send + Sync`.
pub type ConstSidCache = Arc<Mutex<ConstSidMemo>>;

/// Per-query memo: binding-level `lang_id` → resolved language tag. Shared
/// across per-graph context derivations like [`ConstSidCache`], so a
/// lang-tagged FILTER pays the store's meta decode (and its `String` clone)
/// once per distinct id instead of twice per row.
pub type LangTagCache = Arc<Mutex<FxHashMap<u16, Option<Arc<str>>>>>;

/// Per-query memo: `(store id, subject id)` → the full IRI `STR()` yields for
/// a late-materialized subject. Shared across per-graph context derivations
/// like [`LangTagCache`]; keyed by the store as well as the id because a
/// dataset's ledgers have disjoint id spaces. See
/// [`ExecutionContext::subject_iri_str_memo`].
pub type SubjectIriCache = Arc<Mutex<FxHashMap<(u64, u64), Arc<str>>>>;

/// Shared handle to the per-query overlay-ops memo
/// ([`OverlayOpsCache`](crate::fast_path_common::OverlayOpsCache)).
pub type SharedOverlayOpsCache = Arc<crate::fast_path_common::OverlayOpsCache>;

/// Map from `(graph_id, predicate_id, lang_id)` to fulltext BoW arenas used
/// by `fulltext()` BM25 scoring.
pub type FulltextProviders = HashMap<(GraphId, u32, u16), Arc<FulltextArena>>;

/// Per-query memo for overlay flake → V3 `OverlayOp` translation, keyed by
/// `(overlay epoch, graph id, index)`.
///
/// Translating the overlay walks every overlay flake and resolves each
/// subject/predicate/object through the dictionaries, then sorts the result —
/// O(overlay size × dict lookups). Per-row join probes open a fresh scan per
/// left row; without this memo each probe re-translates the entire overlay
/// (quadratic on reasoning queries, where the derived-facts overlay holds the
/// whole materialization).
///
/// Scoping: contexts that swap the overlay (`with_graph_ref`) start a fresh
/// memo, mirroring `const_sid_cache`; same-overlay derivations share it.
///
/// The key's `OverlayWalkScope` distinguishes the whole-overlay product from
/// the subject-/predicate-bounded ones a bound-term scan builds instead, so the
/// two never alias. Only `Whole` products are actually inserted: a bounded
/// walk is a sub-microsecond seek even uncached, and per-row join probes bind
/// a distinct subject per left row — memoizing bounded products would grow
/// this map by one entry per probed subject for the execution's lifetime with
/// no eviction. The scope stays in the key as a type-level guard against a
/// future bounded insert aliasing the whole product.
pub type TranslatedOverlayCache = Arc<
    Mutex<
        FxHashMap<
            (
                u64,
                GraphId,
                IndexType,
                crate::binary_scan::OverlayWalkScope,
            ),
            Arc<crate::binary_scan::TranslatedOverlayOps>,
        >,
    >,
>;

/// The memos of one read state a `GRAPH` scope takes from a dataset member
/// ([`ExecutionContext::scope_reading`]).
#[derive(Clone, Default)]
struct StateMemos {
    const_sid_cache: ConstSidCache,
    lang_tag_cache: LangTagCache,
    subject_iri_cache: SubjectIriCache,
    overlay_ops_cache: SharedOverlayOpsCache,
    translated_overlay_cache: TranslatedOverlayCache,
}

/// Per-query: the memos of each member state a `GRAPH` scope reads, by the
/// addresses of its snapshot and overlay and by its `t`, which together fix
/// the store, dictionary novelty and runtime dictionaries the memos' keys
/// leave out. Shared by every context derived for the query, so a scope
/// derived again for each parent row or batch keeps what it resolved.
type MemberStateMemos = Arc<Mutex<FxHashMap<(usize, usize, i64), StateMemos>>>;

/// The store and dictionary novelty a [`TermView`] was built from, by address.
type TermViewKey = (Option<usize>, Option<usize>);

/// The memo caches of a context over one graph, which an operator keeps across
/// the contexts it derives for that graph per call
/// ([`ExecutionContext::keeping_caches`]). Each memo is keyed by what it
/// resolves within its store, so it is shared only between contexts over the
/// same snapshot, overlay, store, graph and `t`.
///
/// The view policy a graph is read under ([`MemberPolicy`]) is not part of
/// that identity, because no memo holds anything a policy decided. Three are
/// dictionary lookups (a constant's id, an id's IRI, a language id's tag). The
/// other two hold the overlay's own facts, translated: every assertion and
/// retraction of the graph, whoever reads it, as the caches that share those
/// translations across queries hold them. A context's policy is its own,
/// never taken from here, and it is applied after the memos, each time: a lane
/// that emits unfiltered rows clears its predicates per call
/// (`fast_path_common::probe_lane_admission`), and every other read filters
/// the facts it returns. A memo whose contents a policy shapes may join these
/// only with that policy in the key.
pub(crate) struct MemberCaches {
    key: MemberKey,
    const_sid: ConstSidCache,
    lang_tag: LangTagCache,
    subject_iri: SubjectIriCache,
    overlay_ops: SharedOverlayOpsCache,
    translated_overlay: TranslatedOverlayCache,
}

/// The snapshot, overlay, store and dictionary novelty (by address), graph and
/// `t` a context's memos were filled over.
type MemberKey = (
    usize,
    Option<usize>,
    (Option<usize>, Option<usize>),
    GraphId,
    i64,
);

impl MemberCaches {
    fn key_of(ctx: &ExecutionContext<'_>) -> MemberKey {
        (
            std::ptr::from_ref(ctx.active_snapshot) as usize,
            ctx.overlay
                .map(|overlay| std::ptr::from_ref(overlay).cast::<()>() as usize),
            ctx.terms.id_key(),
            ctx.binary_g_id,
            ctx.to_t,
        )
    }
}

/// The memo behind [`ExecutionContext::term_view_once`]. A clone starts it
/// empty, as a builder that changes the view's inputs does: a clone whose
/// graph or dataset is then set directly must not read its source's view.
#[derive(Default)]
struct TermViewMemo(std::sync::OnceLock<(TermViewKey, Option<TermView>)>);

impl Clone for TermViewMemo {
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// Execution context providing access to database and query state.
///
/// # Dataset Support
///
/// When `dataset` is `Some`, the context supports multi-graph queries:
/// - `active_graph` indicates which graph(s) are currently being scanned
/// - `with_active_graph()` creates a new context targeting a specific named graph
/// - Operators should use `active_graphs()` to get the appropriate graph(s) to scan
///
/// When `dataset` is `None`, this is single-db mode and operators use `active_snapshot`/`overlay()`/`to_t`.
///
#[derive(Clone)]
pub struct ExecutionContext<'a> {
    /// The snapshot used for data access in the current execution scope.
    ///
    /// In single-graph mode this is the primary db snapshot. In per-graph
    /// contexts (created by [`with_graph_ref`](Self::with_graph_ref)), and in a
    /// `GRAPH` scope over a member read at another state
    /// ([`with_active_graph`](Self::with_active_graph)), it is replaced with
    /// the per-graph snapshot. See [`original_snapshot`](Self::original_snapshot)
    /// for the stable primary reference used for pattern SID decoding.
    pub active_snapshot: &'a LedgerSnapshot,
    /// Variable registry for this query
    pub vars: &'a VarRegistry,
    /// Target transaction time (for time-travel queries)
    pub to_t: i64,
    /// Optional start time for history range queries
    pub from_t: Option<i64>,
    /// Optional overlay provider (novelty); None means no overlay
    pub overlay: Option<&'a dyn OverlayProvider>,
    /// Maximum batch size for operators
    pub batch_size: usize,
    /// Optional policy enforcer for async policy evaluation with f:query support
    ///
    /// When present, scan operators should use this for per-leaf batch filtering
    /// via `filter_flakes`. This provides full f:query support without deadlocks.
    pub policy_enforcer: Option<Arc<QueryPolicyEnforcer>>,
    /// The graph whose view policy `policy_enforcer` is: the query's primary,
    /// named by what it reads ([`PolicySource`]), when the caller resolves
    /// policy per graph, `None` when it does not. A graph-source scan outside
    /// a dataset reads this context's policy only when it is that source's
    /// own.
    pub policy_source: Option<PolicySource>,
    /// The policy of each graph of the ledger this context reads, where its
    /// config governs some apart from the view's own ([`GraphPolicies`]).
    /// `None` when one policy governs them all, which is `policy_enforcer`.
    pub graph_policies: Option<Arc<GraphPolicies>>,
    /// In a dataset, the view policy the query itself runs under, and the
    /// graph it is: what a member that inherits its policy
    /// ([`MemberPolicy::Inherit`]) reads under, at any scope depth. Taken
    /// from this context's own when the query's context is built (its
    /// policy and dataset builders); a `GRAPH` scope sets `policy_enforcer`
    /// and `policy_source` for the graph it reads, never this. `None` outside
    /// a dataset, where nothing inherits and a context's policy is the
    /// query's, so a single-graph context carries one word and no reference
    /// count for it.
    query_policy: Option<Arc<QueryPolicy>>,
    /// Optional BM25 index provider for `Pattern::IndexSearch` (legacy, returns raw index)
    pub bm25_provider: Option<&'a dyn Bm25IndexProvider>,
    /// Optional BM25 search provider for `Pattern::IndexSearch` (preferred, returns search results)
    ///
    /// This is the preferred provider for the search service protocol. When set, the operator
    /// uses this instead of `bm25_provider`. Use [`EmbeddedBm25SearchProvider`] to wrap
    /// a `Bm25IndexProvider` for embedded mode.
    pub bm25_search_provider: Option<&'a dyn Bm25SearchProvider>,
    /// Optional vector index provider for `Pattern::VectorSearch`
    pub vector_provider: Option<&'a dyn VectorIndexProvider>,
    /// Optional R2RML mapping provider for `Pattern::R2rml`
    pub r2rml_provider: Option<&'a dyn R2rmlProvider>,
    /// Optional R2RML table provider for Iceberg table scanning
    pub r2rml_table_provider: Option<&'a dyn R2rmlTableProvider>,
    /// Optional dataset for multi-graph queries
    pub dataset: Option<&'a DataSet<'a>>,
    /// Currently active graph (Default or Named) - only meaningful when dataset is Some
    pub active_graph: ActiveGraph,
    /// Optional execution tracker (time/fuel/policy)
    pub tracker: Tracker,
    /// Optional cooperative cancellation handle.
    pub cancellation: QueryCancellation,
    /// The query's slot for a read failure met while building or comparing
    /// a hash-table key, which couldn't be returned. Every graph view the query keys
    /// through records there ([`Self::graph_view`]), the contexts derived
    /// from this one share it, and [`Self::checkpoint`] fails the query once
    /// it holds an error.
    pub key_read_errors: Arc<fluree_db_binary_index::KeyReadErrors>,
    /// The vector shards this query's key comparisons have pinned. Every
    /// graph view the query keys through pins there, and the contexts
    /// derived from this one share it, so the query reads each shard at most
    /// once and holds none once it ends.
    pub vector_shard_pins: Arc<fluree_db_binary_index::QueryShardPins>,
    /// When true, bind evaluation errors are treated as query errors.
    pub strict_bind_errors: bool,
    /// When true, scan operators bypass the variable-predicate filter
    /// that hides Fluree-system predicates (`f:reifies*` in every
    /// graph; the broader `f:` namespace in the default graph) for
    /// patterns whose predicate slot is a variable.
    ///
    /// Opt-in escape for debug / inspection workflows; defaults to
    /// `false`. Surfaced through `opts.includeSystemFacts: true` on
    /// JSON-LD queries.
    pub include_system_facts: bool,
    /// `@vocab` prefix a Cypher query was lowered against (from
    /// `Query::cypher_vocab`). Used by `labels()`/`type()`/`keys()`
    /// evaluation to compact IRIs the way `db.labels()` does: strip the
    /// vocab prefix, otherwise return the full IRI.
    pub cypher_vocab: Option<Arc<str>>,
    /// What `NOW()` and `TODAY()` return. `None` reads the wall clock on
    /// every call. Rule bodies set it to the materialization's evaluation
    /// time, so every rule in one run sees one clock.
    pub evaluation_time: Option<fluree_db_core::temporal::DateTime>,
    /// When true, an R2RML `RefObjectMap` object whose parent subject is a pure
    /// IRI template over the FK join columns is rendered directly from the child
    /// row's FK columns, skipping the parent-table scan and its referential
    /// (dangling-FK) existence check. Default `false` (R2RML-faithful: a dangling
    /// FK yields no triple). Enabled by the graph-source subgraph-crawl ("View
    /// Instances"/browse) path via `QueryExecutionOptions::trust_fk_refs`, where
    /// scanning every FK-parent table just to render ref IRIs is the dominant
    /// cost. A matched row renders a byte-identical IRI either way; only the
    /// present-but-dangling FK differs (templated vs omitted). Read only for the
    /// injected true-wildcard scan of a crawl (see `R2rmlScanOperator`).
    pub trust_fk_refs: bool,
    /// When true, every graph-source table scan emits a fixed row order, even
    /// where the planner found no LIMIT or OFFSET in the query (see
    /// [`crate::r2rml::ScanOrder`]). For a caller that slices the answer itself,
    /// outside the query: the graph-source browse crawl pages subjects after the
    /// query returns. Default `false`.
    pub deterministic_scans: bool,
    /// Most pairs a property path may compute before returning its first
    /// row — one whose endpoints are both free or both constant; past it the
    /// path fails with [`QueryError::ResourceLimit`]. `None` (the default)
    /// leaves only the per-traversal visited-node cap. Datalog sets it for a
    /// transitive-closure rule, which iterates instead when the path hits it.
    pub path_pair_limit: Option<usize>,
    /// What this context's ids and `Sid`s are read through: the active
    /// snapshot's namespace table, and its index store and dictionary
    /// novelty. With a store, scan operators read the binary columnar
    /// indexes; without one they fall back to `range_with_overlay()`.
    terms: TermSource,
    /// Graph ID for binary index scans (typically 0 for default graph).
    ///
    /// Under a default graph of several graphs this names one member only,
    /// so reading it there reads that member alone. A lane takes its graph
    /// from [`Self::index_scope`] instead; the remaining readers are listed by
    /// this deprecation (allowed at the crate root until the field is made
    /// private, #2075).
    #[deprecated(note = "take the graph from `ExecutionContext::index_scope()` (#2075)")]
    pub binary_g_id: GraphId,
    /// Ledger-scoped runtime IDs for predicates and datatypes.
    pub runtime_small_dicts: Option<&'a RuntimeSmallDicts>,
    /// Optional spatial index providers for `Pattern::S2Search`.
    ///
    /// Keys are graph-scoped: `"g{g_id}:{predicate_iri}"`.
    /// The S2SearchOperator routes queries to the appropriate provider based on
    /// the graph ID and predicate.
    pub spatial_providers: Option<&'a HashMap<String, Arc<dyn SpatialIndexProvider>>>,
    /// Optional fulltext BoW arenas for `fulltext()` function BM25 scoring.
    ///
    /// Keys are `(g_id, p_id, lang_id)` triples — one arena per language on
    /// each property. `@fulltext`-datatype and configured-English content
    /// share the same bucket under `"en"`'s dict-assigned lang_id.
    /// When present, `eval_fulltext` uses arena-based BM25 scoring with
    /// corpus-wide IDF and avgdl stats. When absent, falls back to
    /// per-document TF-saturation scoring.
    pub fulltext_providers: Option<&'a FulltextProviders>,
    /// Dict-assigned lang_id for BCP-47 `"en"`, resolved at context
    /// construction time from the binary index's language dict.
    ///
    /// Used as the arena-lookup key for `@fulltext`-datatype values (which
    /// carry no row lang tag, so `lang_id == 0`) and as the final fallback
    /// in the language-resolution chain for configured full-text properties.
    /// `None` means the ledger has no indexed English content.
    pub english_lang_id: Option<u16>,
    /// Optional remote SERVICE executor for `fluree:remote:` endpoints.
    ///
    /// When present, `ServiceOperator` can execute SPARQL queries against
    /// remote Fluree instances via HTTP. Populated from connection-level
    /// remote endpoint registration.
    pub remote_service: Option<&'a dyn RemoteServiceExecutor>,
    /// Set of ledger IDs that are backed by R2RML graph sources.
    ///
    /// Precomputed at context setup. When a scan operator encounters a graph
    /// with its `ledger_id` in this set, it routes triple patterns through
    /// R2RML scan instead of native index scan.
    pub r2rml_graph_ids: std::collections::HashSet<Arc<str>>,
    /// What the primary snapshot reads when there is no dataset, as the caller
    /// that loaded it said (see [`MemberKind`]). A native primary's own id is
    /// never looked up as a graph source.
    pub primary_kind: MemberKind,
    /// Cached result of the multi-ledger check.
    ///
    /// `true` when the active query scope spans more than one distinct ledger ID.
    /// Computed once at construction time (and recomputed when `active_graph` changes
    /// via `with_active_graph`). This avoids re-iterating active graphs on every
    /// per-row call site.
    multi_ledger: bool,
    /// When true, `BinaryScanOperator` always returns resolved
    /// `Binding::Sid`/`Lit` instead of late-materialized `EncodedSid`/`EncodedLit`.
    ///
    /// Propagated from [`GraphDbRef::eager`]. Use for infrastructure queries
    /// (config resolution, policy loading) that call `binding.as_sid()` /
    /// `binding.as_lit()` directly.
    pub eager_materialization: bool,
    /// Whether any reasoning/entailment mode (RDFS, OWL2-QL, OWL2-RL, datalog)
    /// is active for this query.
    ///
    /// Set from `PreparedExecution` in `execute_prepared_into` (the one place
    /// that both knows the effective reasoning modes and builds the context) and
    /// propagated across per-graph context derivations. Consumed only by the
    /// R2RML rewriter (`rewrite_patterns_for_r2rml`): when reasoning is active it
    /// refuses the wildcard→class fusion, because that fusion prunes TriplesMaps
    /// by an EXACT `rr:class` match and a subclass-entailed subject would be
    /// silently dropped. Defaults to `false` (no reasoning).
    pub reasoning_active: bool,
    /// The reasoning materialization's translated overlay ops, shared across
    /// the queries reading it (see [`crate::reasoning_ops`]). Set with
    /// `reasoning_active` when the query has derived facts; propagated across
    /// per-graph derivations, which use it only while reading its overlay.
    pub reasoning_ops: Option<crate::reasoning_ops::ReasoningOpsHandle>,
    /// The snapshot this context was originally constructed from.
    ///
    /// Equal to `active_snapshot` in the common single-graph case. In per-graph
    /// contexts (created by [`with_graph_ref`](Self::with_graph_ref), or by
    /// [`with_active_graph`](Self::with_active_graph) for a member read at
    /// another state), `active_snapshot` is replaced with the per-graph snapshot for data access
    /// while this field preserves the parent's snapshot so that pattern
    /// SIDs — encoded in the original namespace space — can be decoded
    /// correctly (see `reencode_sid` in `build_match_val_for_snapshot`).
    pub original_snapshot: &'a LedgerSnapshot,
    /// When set, every scan boundary in this context stamps its output rows'
    /// `Binding::Sid`s to `Binding::IriMatch` decoded in this ledger (the
    /// single-graph lane of `DatasetOperator` honors it — the multi-graph lane
    /// already stamps its members unconditionally).
    ///
    /// Set ONLY by the cross-ledger `SERVICE` path (`service.rs`), where the
    /// subtree executes against a foreign snapshot: raw scan `Sid`s there are
    /// target-encoded, but the scan layer's pattern-constant contract decodes
    /// constant SIDs against `original_snapshot` (see [`reencode_sid`]) — so a
    /// target-encoded `Sid` substituted back into a pattern by an intra-body
    /// join is decoded through the wrong namespace table. Stamping at the scan
    /// boundary keeps every binding in the subtree namespace-neutral, exactly
    /// as the multi-ledger dataset lane does. `None` everywhere else: the
    /// common paths pay one `Option` check per scan open.
    pub scan_provenance_ledger: Option<Arc<str>>,
    /// Per-query memo: constant filter operands → internal subject id, so a
    /// `<const> != ?var` FILTER resolves the constant once, not per row.
    pub const_sid_cache: ConstSidCache,
    /// Per-query memo for binding-level language-tag ids — see [`LangTagCache`].
    pub lang_tag_cache: LangTagCache,
    /// Per-query memo for `STR()` of late-materialized subjects — see
    /// [`SubjectIriCache`].
    pub subject_iri_cache: SubjectIriCache,
    /// [`Self::term_view`], built once for the callers that decode a value at
    /// a time ([`Self::with_term_view`]): under a union, building it walks
    /// the dataset and its members. Kept with the store and dictionary
    /// novelty it was built from, which a context can drop after it is built
    /// (the range fallback does); the builders that change its other inputs
    /// reset it.
    term_view_once: TermViewMemo,
    /// Per-query parent-lookup memo (PR-8b): the cross-operator-rebuild extension
    /// of PR-4's per-operator parent cache, so an inner join that rebuilds its
    /// R2RML operator per driving batch (an interposed non-pushable FILTER + LIMIT)
    /// reuses the parent lookup instead of re-scanning it — the q031 seam. Keyed
    /// with `graph_source_id`, so a query-wide share across R2RML operators is
    /// safe. `Arc<Mutex<…>>` so derived per-graph contexts share it and the context
    /// stays `Send + Sync`.
    pub r2rml_parent_memo: crate::r2rml::R2rmlParentMemo,
    /// Per-query memo: translated + resolved overlay ops per
    /// `(graph, order, predicate)` — see
    /// [`OverlayOpsCache`](crate::fast_path_common::OverlayOpsCache).
    ///
    /// Derivations that change `overlay`, `to_t`, dictionaries, or the binary
    /// store must start a fresh cache; graph switches may share it (the graph
    /// id is part of the cache key). The cache self-validates its binding at
    /// access time, so a wrongly-shared cache degrades to uncached compute
    /// rather than serving stale ops.
    pub overlay_ops_cache: SharedOverlayOpsCache,
    /// Per-query memo: WHOLE-overlay translation per `(epoch, graph, index)`,
    /// so per-row scan opens reuse one overlay translation (see
    /// [`TranslatedOverlayCache`]). Complements `overlay_ops_cache`, which
    /// memoizes per-predicate subsets for the fast-path/probe lanes.
    pub translated_overlay_cache: TranslatedOverlayCache,
    /// Memos of the member states `GRAPH` scopes read ([`MemberStateMemos`]).
    member_state_memos: MemberStateMemos,
}

/// One graph a path traversal reads; see [`ExecutionContext::path_graphs`].
pub struct PathGraph<'a> {
    pub snapshot: &'a LedgerSnapshot,
    pub overlay: &'a dyn OverlayProvider,
    pub to_t: i64,
    pub g_id: GraphId,
    /// The view policy that filters this graph's edges.
    pub policy_enforcer: Option<Arc<QueryPolicyEnforcer>>,
}

/// The view policy that governs the one graph a scope reads; see
/// [`ExecutionContext::scope_policy`].
#[derive(Clone, Copy)]
pub enum ScopePolicy<'c> {
    /// The graph is read unfiltered: no policy governs it, or the root one.
    Unrestricted,
    /// The graph is read under this non-root enforcer.
    Enforced(&'c Arc<QueryPolicyEnforcer>),
    /// No one policy can be named: the scope reads no graph or several, or a
    /// member of a dataset spanning ledgers under a policy, which is keyed in
    /// its own ledger's namespace codes. A reader that does not filter
    /// declines.
    Unresolved,
}

/// The view policy a query runs under and the graph it is, as the query was
/// built ([`ExecutionContext`]'s `query_policy`).
struct QueryPolicy {
    enforcer: Option<Arc<QueryPolicyEnforcer>>,
    source: Option<PolicySource>,
}

/// What a graph is read through: its ledger's snapshot, the novelty over it,
/// the `t`, and the ids and runtime dictionaries its index binds terms by.
/// Built only by [`ExecutionContext::graph_state`], so a derived context takes
/// the five together.
struct GraphState<'a> {
    snapshot: &'a LedgerSnapshot,
    overlay: &'a dyn OverlayProvider,
    to_t: i64,
    terms: TermSource,
    runtime_small_dicts: Option<&'a RuntimeSmallDicts>,
}

/// Re-encode a `Sid` from the primary/lowering snapshot into `target`'s
/// namespace table.
///
/// Pattern and binding SIDs are encoded against the primary snapshot at plan
/// time, but per-graph execution matches against a graph-specific snapshot that
/// may assign the same IRI a different namespace code. Decode against
/// `ctx.original_snapshot` (where the SID was encoded), re-encode against
/// `target`. Returns `None` when the SID can't be decoded (unknown code) or its
/// IRI can't be encoded in `target`; callers fall back to the raw SID (a range
/// scan can still match it by bytes; single-graph round-trips to the same SID).
///
/// Shared by the scan (`binary_scan::build_match_val_for_snapshot`) and the
/// property-path operator so the two can't drift.
pub(crate) fn reencode_sid(
    ctx: &ExecutionContext<'_>,
    target: &LedgerSnapshot,
    sid: &fluree_db_core::Sid,
) -> Option<fluree_db_core::Sid> {
    ctx.original_snapshot
        .decode_sid(sid)
        .and_then(|iri| target.encode_iri(&iri))
}

/// Whether `target` codes every constant of `pattern` (and of `bounds`) as
/// the query's patterns are coded, in [`ExecutionContext::original_snapshot`]:
/// a reader of `target`'s store takes a pattern's `Sid`s as `target`'s own,
/// so it may read `pattern` there only when this holds. The range scan
/// re-codes each constant itself ([`reencode_sid`]) and needs no such check.
///
/// Always within the primary's ledger, whose namespace codes are the same
/// at every time. A triple-term restriction in `bounds` is never counted
/// alike.
pub(crate) fn constants_coded_alike(
    ctx: &ExecutionContext<'_>,
    target: &LedgerSnapshot,
    pattern: &crate::ir::triple::TriplePattern,
    bounds: Option<&fluree_db_core::ObjectBounds>,
) -> bool {
    use crate::ir::triple::{Ref, Term};
    if target.ledger_id == ctx.original_snapshot.ledger_id {
        return true;
    }
    let alike = |sid: &fluree_db_core::Sid| {
        namespace_code_is_shared(sid.namespace_code)
            || reencode_sid(ctx, target, sid).as_ref() == Some(sid)
    };
    let s = match &pattern.s {
        Ref::Sid(sid) => alike(sid),
        _ => true,
    };
    let p = match &pattern.p {
        Ref::Sid(sid) => alike(sid),
        _ => true,
    };
    let o = match &pattern.o {
        Term::Sid(sid) => alike(sid),
        Term::Value(fluree_db_core::FlakeValue::Ref(sid)) => alike(sid),
        Term::Value(fluree_db_core::FlakeValue::TripleTerm(_)) => false,
        _ => true,
    };
    let dt = pattern.dtc.as_ref().is_none_or(|dtc| alike(dtc.datatype()));
    let bounds = bounds.is_none_or(|b| {
        b.term_predicate.is_none() && b.term_subject.is_none() && b.term_object.is_none()
    });
    s && p && o && dt && bounds
}

/// Whether a SID in namespace `ns_code` names the same IRI, coded the same
/// way, in every ledger: the built-in prefixes (`xsd:`, `rdf:`, …). A user
/// namespace's code is allocated per ledger, and a full-IRI code (`EMPTY`,
/// `OVERFLOW`) holds an IRI another ledger may code under a namespace, so a
/// SID in either needs re-coding to cross ledgers.
pub(crate) fn namespace_code_is_shared(ns_code: u16) -> bool {
    ns_code != fluree_vocab::namespaces::EMPTY && ns_code < fluree_vocab::namespaces::USER_START
}

/// A user graph an unbound `GRAPH ?g` ranges over on one ledger
/// ([`ExecutionContext::single_db_user_graphs`]).
#[derive(Debug, Clone)]
pub struct UserGraph {
    pub g_id: GraphId,
    /// The name that reads the graph back.
    pub iri: Arc<str>,
    /// What `?g` binds for this graph ([`ExecutionContext::iri_binding`]).
    pub binding: crate::binding::Binding,
}

/// What `GRAPH <iri>` reads in a view of one ledger with no dataset, as of
/// `t` ([`single_ledger_graph`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SingleLedgerGraph {
    /// The ledger's default graph: its own address, in any spelling.
    Default,
    /// A user named graph that is there as of `t`.
    User(GraphId),
    /// A graph a commit after `t` dropped. What it held as of `t` is gone, so
    /// a read naming it fails
    /// ([`QueryError::GraphDropped`](crate::error::QueryError::GraphDropped))
    /// rather than reading it as empty.
    DroppedAfter { g_id: GraphId, floor: i64 },
    /// Nothing the graph operator reads as a graph of this ledger. It reads
    /// the name as empty, unless the name is a graph source it can read.
    Unread(UnreadGraph),
}

/// Why a name reads no graph of a ledger ([`SingleLedgerGraph::Unread`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnreadGraph {
    /// A reserved system graph (config, txn-meta), which only a dataset
    /// naming it reads.
    System(GraphId),
    /// A user named graph dropped by `t` and not written since.
    Dropped(GraphId),
    /// A name the ledger has no graph under
    /// ([`GraphPosition::New`](fluree_db_core::GraphPosition::New)).
    New,
    /// The ledger's own address with a time, or `L#<g>` where `<g>` is
    /// itself one of its addresses
    /// ([`GraphPosition::NotAGraph`](fluree_db_core::GraphPosition::NotAGraph)).
    NotAGraph,
    /// The system graph IRI of another ledger, or of another branch of this
    /// one.
    OtherLedgersSystemGraph,
}

/// What `GRAPH <iri>` reads in a view of `snapshot`'s ledger with no dataset,
/// as of `t`, through the table every graph position of a ledger shares
/// ([`TargetLedger::graph_position`](fluree_db_core::TargetLedger::graph_position)):
/// the ledger's own address in any spelling is its default graph, `L#<g>` the
/// graph `<g>`, and any other IRI the graph registered by it.
///
/// The graph operator reads by this, through
/// [`ExecutionContext::single_db_user_graph_id`],
/// [`ExecutionContext::single_db_names_default_graph`] and
/// [`ExecutionContext::refuse_dropped_graph`], and so does the check that
/// refuses a datalog rule body naming a graph its rules cannot read, so the
/// two cannot disagree about which names read a graph.
pub fn single_ledger_graph(snapshot: &LedgerSnapshot, t: i64, iri: &str) -> SingleLedgerGraph {
    use fluree_db_core::GraphPosition;
    let registry = &snapshot.graph_registry;
    let unread = SingleLedgerGraph::Unread;
    let g_id = match fluree_db_core::TargetLedger::new(&snapshot.ledger_id, registry)
        .graph_position(iri)
    {
        GraphPosition::Default => return SingleLedgerGraph::Default,
        GraphPosition::Registered { g_id, .. } => g_id,
        GraphPosition::New(_) => return unread(UnreadGraph::New),
        GraphPosition::NotAGraph => return unread(UnreadGraph::NotAGraph),
        GraphPosition::OtherLedgersSystemGraph(_) => {
            return unread(UnreadGraph::OtherLedgersSystemGraph)
        }
    };
    // The graph operator asks once per row: a ledger that never dropped a
    // graph (the common case) skips the drop lookup.
    if let Some(floor) = registry
        .has_drops()
        .then(|| registry.drop_after(g_id, t))
        .flatten()
    {
        SingleLedgerGraph::DroppedAfter { g_id, floor }
    } else if g_id < FIRST_USER_GRAPH_ID {
        unread(UnreadGraph::System(g_id))
    } else if registry.visible_at(g_id, t) {
        SingleLedgerGraph::User(g_id)
    } else {
        unread(UnreadGraph::Dropped(g_id))
    }
}

impl<'a> ExecutionContext<'a> {
    /// Create a new execution context
    pub fn new(snapshot: &'a LedgerSnapshot, vars: &'a VarRegistry) -> Self {
        Self {
            active_snapshot: snapshot,
            vars,
            to_t: snapshot.t,
            from_t: None,
            overlay: None,
            batch_size: 1000, // Default batch size
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms: TermSource::without_index(snapshot),
            binary_g_id: 0,
            runtime_small_dicts: None,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: false,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Create from a `GraphDbRef`, pulling snapshot, graph id, overlay, and `to_t`.
    ///
    /// If the snapshot carries a `RangeProvider`, the binary store is extracted
    /// via a single `TypeId` downcast so that `BinaryScanOperator` can use it.
    pub fn from_graph_db_ref(db: GraphDbRef<'a>, vars: &'a VarRegistry) -> Self {
        let terms = TermSource::of(db.snapshot);
        let runtime_small_dicts = db
            .runtime_small_dicts
            .or_else(|| Self::extract_runtime_small_dicts(db.snapshot));

        Self {
            active_snapshot: db.snapshot,
            vars,
            to_t: db.t,
            from_t: None,
            overlay: Some(db.overlay),
            batch_size: 1000,
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms,
            binary_g_id: db.g_id,
            runtime_small_dicts,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: db.eager,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: db.snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Create from a `GraphDbRef` with an explicit `from_t` for history queries.
    ///
    /// Like [`from_graph_db_ref`](Self::from_graph_db_ref), auto-populates
    /// `binary_store` from the snapshot's range provider.
    pub fn from_graph_db_ref_with_from_t(
        db: GraphDbRef<'a>,
        vars: &'a VarRegistry,
        from_t: Option<i64>,
    ) -> Self {
        let terms = TermSource::of(db.snapshot);
        let runtime_small_dicts = db
            .runtime_small_dicts
            .or_else(|| Self::extract_runtime_small_dicts(db.snapshot));

        Self {
            active_snapshot: db.snapshot,
            vars,
            to_t: db.t,
            from_t,
            overlay: Some(db.overlay),
            batch_size: 1000,
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms,
            binary_g_id: db.g_id,
            runtime_small_dicts,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: db.eager,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: db.snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Create context with specific time-travel settings
    pub fn with_time(
        snapshot: &'a LedgerSnapshot,
        vars: &'a VarRegistry,
        to_t: i64,
        from_t: Option<i64>,
    ) -> Self {
        Self {
            active_snapshot: snapshot,
            vars,
            to_t,
            from_t,
            overlay: None,
            batch_size: 1000,
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms: TermSource::without_index(snapshot),
            binary_g_id: 0,
            runtime_small_dicts: None,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: false,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Create a new execution context with an overlay provider (novelty)
    pub fn with_overlay(
        snapshot: &'a LedgerSnapshot,
        vars: &'a VarRegistry,
        overlay: &'a dyn OverlayProvider,
    ) -> Self {
        Self {
            active_snapshot: snapshot,
            vars,
            to_t: snapshot.t,
            from_t: None,
            overlay: Some(overlay),
            batch_size: 1000,
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms: TermSource::without_index(snapshot),
            binary_g_id: 0,
            runtime_small_dicts: None,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: false,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Create context with time-travel settings and an overlay provider
    pub fn with_time_and_overlay(
        snapshot: &'a LedgerSnapshot,
        vars: &'a VarRegistry,
        to_t: i64,
        from_t: Option<i64>,
        overlay: &'a dyn OverlayProvider,
    ) -> Self {
        Self {
            active_snapshot: snapshot,
            vars,
            to_t,
            from_t,
            overlay: Some(overlay),
            batch_size: 1000,
            policy_enforcer: None,
            policy_source: None,
            graph_policies: None,
            query_policy: None,
            bm25_provider: None,
            bm25_search_provider: None,
            vector_provider: None,
            r2rml_provider: None,
            r2rml_table_provider: None,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: Tracker::disabled(),
            cancellation: QueryCancellation::disabled(),
            key_read_errors: Arc::default(),
            vector_shard_pins: Arc::default(),
            strict_bind_errors: false,
            include_system_facts: false,
            cypher_vocab: None,
            evaluation_time: None,
            trust_fk_refs: false,
            deterministic_scans: false,
            path_pair_limit: None,
            terms: TermSource::without_index(snapshot),
            binary_g_id: 0,
            runtime_small_dicts: None,
            spatial_providers: None,
            fulltext_providers: None,
            english_lang_id: None,
            remote_service: None,
            r2rml_graph_ids: std::collections::HashSet::new(),
            primary_kind: MemberKind::Unclassified,
            multi_ledger: false,
            eager_materialization: false,
            reasoning_active: false,
            reasoning_ops: None,
            original_snapshot: snapshot,
            scan_provenance_ledger: None,
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: crate::r2rml::R2rmlParentMemo::default(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: MemberStateMemos::default(),
        }
    }

    /// Attach a BM25 index provider to this context (for IndexSearch patterns).
    ///
    /// This is the legacy provider that returns the raw index. For the search service
    /// protocol, prefer using [`with_bm25_search_provider`] instead.
    pub fn with_bm25_provider(mut self, provider: &'a dyn Bm25IndexProvider) -> Self {
        self.bm25_provider = Some(provider);
        self
    }

    /// Attach a BM25 search provider to this context (for IndexSearch patterns).
    ///
    /// This is the preferred provider for the search service protocol. It returns
    /// search results directly, supporting both embedded and remote backends.
    pub fn with_bm25_search_provider(mut self, provider: &'a dyn Bm25SearchProvider) -> Self {
        self.bm25_search_provider = Some(provider);
        self
    }

    /// Attach a vector index provider to this context (for VectorSearch patterns).
    pub fn with_vector_provider(mut self, provider: &'a dyn VectorIndexProvider) -> Self {
        self.vector_provider = Some(provider);
        self
    }

    /// Attach R2RML providers to this context (for R2rml patterns).
    ///
    /// Both providers are required for R2RML scans:
    /// - `mapping_provider`: Loads compiled R2RML mappings for graph sources
    /// - `table_provider`: Executes Iceberg table scans
    pub fn with_r2rml_providers(
        mut self,
        mapping_provider: &'a dyn R2rmlProvider,
        table_provider: &'a dyn R2rmlTableProvider,
    ) -> Self {
        self.r2rml_provider = Some(mapping_provider);
        self.r2rml_table_provider = Some(table_provider);
        self
    }

    /// Attach spatial index providers to this context (for S2Search patterns).
    pub fn with_spatial_providers(
        mut self,
        providers: &'a HashMap<String, Arc<dyn SpatialIndexProvider>>,
    ) -> Self {
        self.spatial_providers = Some(providers);
        self
    }

    /// Attach fulltext BoW arenas to this context (for `fulltext()` BM25 scoring).
    pub fn with_fulltext_providers(mut self, providers: &'a FulltextProviders) -> Self {
        self.fulltext_providers = Some(providers);
        self
    }

    /// Attach a remote SERVICE executor to this context.
    pub fn with_remote_service(mut self, executor: &'a dyn RemoteServiceExecutor) -> Self {
        self.remote_service = Some(executor);
        self
    }

    /// Add policy enforcer to this execution context
    ///
    /// This enables per-leaf batch filtering with full f:query policy support.
    /// The enforcer wraps a PolicyContext and provides async evaluation.
    /// Access the raw PolicyContext via `enforcer.policy()` if needed.
    pub fn with_policy_enforcer(mut self, enforcer: Arc<QueryPolicyEnforcer>) -> Self {
        self.policy_enforcer = Some(enforcer);
        self.capture_query_policy();
        self
    }

    /// Name the graph whose view policy this query's enforcer is (see
    /// [`Self::policy_source`]). Set in place: a by-value builder would move
    /// the whole context for one field.
    pub fn set_policy_source(&mut self, source: Option<PolicySource>) {
        self.policy_source = source;
        self.capture_query_policy();
    }

    /// Record this context's policy as the query's own (`query_policy`), for
    /// the members of its dataset that inherit it. Each builder of the
    /// query's context that sets its policy or its dataset calls this, so the
    /// order they run in does not matter.
    fn capture_query_policy(&mut self) {
        if self.dataset.is_some() {
            self.query_policy = Some(Arc::new(QueryPolicy {
                enforcer: self.policy_enforcer.clone(),
                source: self.policy_source.clone(),
            }));
        }
    }

    /// Attach an execution tracker to this context.
    pub fn with_tracker(mut self, tracker: Tracker) -> Self {
        self.tracker = tracker;
        self.term_view_once = TermViewMemo::default();
        self
    }

    /// Attach a cooperative cancellation handle to this context.
    pub fn with_cancellation(mut self, cancellation: QueryCancellation) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Return an error if query execution has been cancelled or timed out.
    #[inline]
    pub fn check_cancelled(&self) -> Result<(), QueryError> {
        match self.cancellation.reason() {
            Some(reason) => Err(QueryError::Cancelled { reason }),
            None => Ok(()),
        }
    }

    /// Return the read failure recorded while building or comparing a
    /// hash-table key ([`Self::key_read_errors`]), if any. Such a key or
    /// comparison stood in for the value, so the rows built since are not an
    /// answer: an operator that keys rows checks this after each batch it
    /// keys, before it emits.
    #[inline]
    pub fn check_key_reads(&self) -> Result<(), QueryError> {
        match self.key_read_errors.first() {
            Some(err) => Err(QueryError::from_io_ref("reading a key's value", err)),
            None => Ok(()),
        }
    }

    /// Record `bytes` of retained query memory into the query-scoped counter shared by
    /// this context and every per-graph context derived from it (the derived contexts
    /// clone the same cancellation handle). Called where a buffering post-scan operator
    /// grows a retained structure; [`checkpoint`](Self::checkpoint) enforces the budget.
    #[inline]
    pub fn record_alloc(&self, bytes: usize) {
        self.cancellation.record_alloc(bytes);
    }

    /// Release `bytes` previously recorded via [`record_alloc`](Self::record_alloc)
    /// for an allocation with a provable drop point (e.g. a materialized scan window
    /// that has been emitted and is about to drop). Saturating. Only valid for
    /// non-persistent allocations — persistent join/aggregate/lookup buffers must
    /// never be released. See [`QueryCancellation::release`].
    #[inline]
    pub fn release(&self, bytes: usize) {
        self.cancellation.release(bytes);
    }

    /// An empty charge on this query's memory counter, released when dropped
    /// (see [`MemoryCharge`](fluree_db_core::MemoryCharge)). For memory with a
    /// drop point the owner holds: keep the charge beside it.
    #[inline]
    pub fn memory_charge(&self) -> fluree_db_core::MemoryCharge {
        fluree_db_core::MemoryCharge::new(&self.cancellation)
    }

    /// Record `bytes` more on `charge`, then [`checkpoint`](Self::checkpoint).
    #[inline]
    pub fn charge(
        &self,
        charge: &mut fluree_db_core::MemoryCharge,
        bytes: usize,
    ) -> Result<(), QueryError> {
        charge.record(bytes);
        self.checkpoint()
    }

    /// Retained query memory recorded so far via [`record_alloc`](Self::record_alloc).
    #[inline]
    pub fn mem_used(&self) -> usize {
        self.cancellation.allocated_bytes()
    }

    /// Cooperative checkpoint: the single guard the buffering post-scan operators
    /// (hash-join build, GROUP BY fold, fused dim-map build) poll at batch granularity.
    /// Aborts if the query was cancelled/timed out, if building or comparing a key
    /// failed to read ([`check_key_reads`](Self::check_key_reads)), or if the
    /// recorded retained memory has crossed the budget.
    ///
    /// Cancellation is checked first, so an external timeout or RSS-watchdog signal
    /// maps to [`QueryError::Cancelled`] (408 at the API boundary) while an
    /// engine-detected memory overrun maps to the distinct
    /// [`QueryError::MemoryBudgetExceeded`] (507) — a caller can tell "over memory"
    /// from "over time". The budget is the handle's pinned ceiling when set, else the
    /// process default ([`query_memory_budget_bytes`]); 0 disables it.
    #[inline]
    pub fn checkpoint(&self) -> Result<(), QueryError> {
        self.check_cancelled()?;
        self.check_key_reads()?;
        check_memory_budget(&self.cancellation)
    }

    /// Enable strict bind error handling.
    pub fn with_strict_bind_errors(mut self) -> Self {
        self.strict_bind_errors = true;
        self
    }

    /// Bypass the variable-predicate filter that hides Fluree-system
    /// predicates. Opt-in for debug / inspection — see
    /// [`Self::include_system_facts`].
    pub fn with_include_system_facts(mut self, include: bool) -> Self {
        self.include_system_facts = include;
        self
    }

    /// Enable child-templated `RefObjectMap` rendering for the injected
    /// true-wildcard crawl scan (skip FK-parent scans). See
    /// [`ExecutionContext::trust_fk_refs`]. Set from
    /// `QueryExecutionOptions::trust_fk_refs` on the graph-source crawl path.
    pub fn with_trust_fk_refs(mut self, trust: bool) -> Self {
        self.trust_fk_refs = trust;
        self
    }

    /// See [`ExecutionContext::deterministic_scans`].
    pub fn with_deterministic_scans(mut self, deterministic: bool) -> Self {
        self.deterministic_scans = deterministic;
        self
    }

    /// See [`ExecutionContext::path_pair_limit`].
    pub fn with_path_pair_limit(mut self, limit: usize) -> Self {
        self.path_pair_limit = Some(limit);
        self
    }

    /// Check if this context has an active (non-root) policy.
    ///
    /// Accounts for dataset mode: the scope's context may carry no enforcer
    /// while another graph of the dataset is filtered, by its own policy
    /// ([`MemberPolicy::Own`]) or by the query's, which a member that
    /// inherits reads under. Likewise outside a dataset, where the ledger
    /// governs some graph apart from the view's own (`graph_policies`).
    /// Reporting policy here whenever *any* graph the query can read is
    /// filtered keeps `allow_unfiltered` sound as the single
    /// canonical view-policy gate, even for callers that do not also fold to a
    /// per-graph context first. Which policy governs the one graph a scope
    /// reads is [`scope_policy`](Self::scope_policy).
    pub fn has_policy(&self) -> bool {
        let restricts = |enforcer: Option<&Arc<QueryPolicyEnforcer>>| {
            enforcer.is_some_and(|enforcer| !enforcer.is_root())
        };
        restricts(self.policy_enforcer.as_ref())
            || self.dataset.is_some_and(|ds| {
                self.query_policy
                    .as_ref()
                    .is_some_and(|query| restricts(query.enforcer.as_ref()))
                    || ds.has_any_policy()
            })
            || self.graph_policies.is_some()
    }

    /// True when no view-policy filtering is required for this context — the
    /// enforcer is absent or is the root (unrestricted) policy. The exact
    /// negation of [`has_policy`](Self::has_policy).
    ///
    /// This is the single canonical predicate that protects view-policy
    /// enforcement. The only operator that actually removes policy-hidden rows
    /// is the range-fallback scan ([`BinaryScanOperator::filter_flakes_by_policy`]);
    /// every fast path and raw-leaflet reader that does *not* route emitted
    /// flakes through that filter MUST gate on `allow_unfiltered()` and decline
    /// (fall back to the filtered scan) when it returns false. The one
    /// sanctioned refinement is per-predicate: a reader of exactly one
    /// statically known predicate may instead consult
    /// [`fast_path_common::policy_lane_for_predicate`](crate::fast_path_common::policy_lane_for_predicate),
    /// which keeps the lane only when the view set provably cannot touch that
    /// predicate. Adding a new data-emitting operator that reads the index
    /// directly without consulting one of these — or applying its own filter
    /// — is a policy leak.
    #[inline]
    pub fn allow_unfiltered(&self) -> bool {
        !self.has_policy()
    }

    /// The view policy that governs a read of `graph`, a member of this
    /// context's dataset, as [`MemberPolicy`] says: the member's own enforcer,
    /// none for an unrestricted member, or the query's own policy for one that
    /// inherits. [`Self::member_policy_source`] names the graph it belongs to.
    ///
    /// The fallback is the query's policy, never the enclosing scope's, so a
    /// member reads under the same policy at any `GRAPH` depth: inside
    /// `GRAPH <a> { GRAPH <b> { … } }`, `b` does not take `a`'s.
    ///
    /// The one resolver for every reader of a single dataset member: a `GRAPH`
    /// scope ([`Self::with_active_graph`]), a per-member context
    /// ([`Self::with_graph_ref`]), a path traversal ([`Self::path_graphs`]),
    /// the raw-row lanes' gate ([`Self::scope_policy`]) and the graph-source
    /// readers. A lane that reads the member's index from the scope's context
    /// and the generic scan that reads it from a per-member context therefore
    /// filter by the same policy.
    pub(crate) fn member_policy<'s>(
        &'s self,
        graph: &'s GraphRef<'a>,
    ) -> Option<&'s Arc<QueryPolicyEnforcer>> {
        match &graph.policy {
            MemberPolicy::Own(enforcer) => Some(enforcer),
            MemberPolicy::Unrestricted => None,
            MemberPolicy::Inherit => match &self.query_policy {
                Some(query) => query.enforcer.as_ref(),
                // No dataset was ever attached: this context's policy is the
                // query's.
                None => self.policy_enforcer.as_ref(),
            },
        }
    }

    /// The graph the policy [`Self::member_policy`] resolves for `graph`
    /// belongs to: the member itself, whose builder governed it, or the
    /// query's own for a member that inherits.
    fn member_policy_source(&self, graph: &GraphRef<'a>) -> Option<PolicySource> {
        match &graph.policy {
            MemberPolicy::Own(_) | MemberPolicy::Unrestricted => Some(graph.policy_source()),
            MemberPolicy::Inherit => match &self.query_policy {
                Some(query) => query.source.clone(),
                None => self.policy_source.clone(),
            },
        }
    }

    /// The view policy that governs a read of graph `g_id` of this context's
    /// own ledger, which no dataset member names: the graph's own where the
    /// ledger governs it apart from the view's ([`GraphPolicies`]), else this
    /// context's, which then governs every graph alike.
    fn ledger_graph_policy(
        &self,
        g_id: GraphId,
    ) -> (Option<Arc<QueryPolicyEnforcer>>, Option<PolicySource>) {
        let enforcer = match &self.graph_policies {
            Some(policies) => policies.of(g_id).cloned(),
            None => self.policy_enforcer.clone(),
        };
        (enforcer, self.policy_source.clone())
    }

    /// The view policy that governs the one graph this scope reads, for a
    /// reader that emits that graph's index rows without filtering them and
    /// so must clear the policy itself.
    ///
    /// Outside a dataset that is this context's own. In a dataset it is the
    /// active member's (`member_policy`): the named graph a `GRAPH`
    /// scope reads, or a default graph of one. A policy elsewhere in the
    /// dataset, or an enclosing scope's, does not decide what this graph
    /// shows. [`ScopePolicy::Unresolved`] where no one policy governs the
    /// scope (no member, or several), and for a member under a policy in a
    /// dataset spanning ledgers, whose policy is keyed in its own ledger's
    /// namespace codes.
    pub fn scope_policy(&self) -> ScopePolicy<'_> {
        let (enforcer, foreign_codes) = match self.dataset {
            None => (self.policy_enforcer.as_ref(), false),
            Some(ds) => {
                let member = match &self.active_graph {
                    ActiveGraph::Named(iri) => ds.named_graph(iri),
                    ActiveGraph::Default => match ds.default_graphs() {
                        [graph] => Some(graph),
                        _ => None,
                    },
                };
                let Some(graph) = member else {
                    return ScopePolicy::Unresolved;
                };
                (self.member_policy(graph), ds.spans_multiple_ledgers())
            }
        };
        match enforcer {
            Some(enforcer) if !enforcer.is_root() => {
                if foreign_codes {
                    ScopePolicy::Unresolved
                } else {
                    ScopePolicy::Enforced(enforcer)
                }
            }
            _ => ScopePolicy::Unrestricted,
        }
    }

    /// Get the effective overlay (NoOverlay if none set)
    pub fn overlay(&self) -> &'a dyn OverlayProvider {
        self.overlay.unwrap_or(&NoOverlay)
    }

    /// Set the batch size
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// What this context's ids and `Sid`s are read through.
    #[inline]
    pub fn terms(&self) -> &TermSource {
        &self.terms
    }

    /// The index store this context's scans read, when one is attached.
    #[inline]
    pub fn binary_store(&self) -> Option<&Arc<BinaryIndexStore>> {
        self.terms.store()
    }

    /// The dictionary novelty ids past the store's are read through.
    #[inline]
    pub fn dict_novelty(&self) -> Option<&Arc<DictNovelty>> {
        self.terms.dict_novelty()
    }

    /// Read no index from here on: scans take `range_with_overlay()`.
    pub fn drop_binary_store(&mut self) {
        self.terms.drop_index();
    }

    /// The namespace table this context's `Sid`s are read through: the
    /// active snapshot's. A context reading a write in flight reads it
    /// through the snapshot as the write sees it
    /// ([`LedgerSnapshot::with_uncommitted_namespaces`]).
    #[inline]
    pub fn namespaces(&self) -> &fluree_db_core::NamespaceTable {
        self.terms.namespaces()
    }

    /// Encode an IRI to a SID using this context's namespace table
    /// ([`LedgerSnapshot::encode_iri`]).
    pub fn encode_iri(&self, iri: &str) -> Option<Sid> {
        Some(self.namespaces().encode_iri(iri))
    }

    /// Encode an IRI to a SID, returning `None` if no registered namespace
    /// prefix matches (does NOT fall back to the EMPTY namespace).
    ///
    /// Use this for runtime IRI resolution where unknown namespaces should
    /// remain as IRI strings rather than silently mapping to namespace 0.
    pub fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        self.namespaces().encode_iri_strict(iri)
    }

    /// Decode a SID to an IRI using this context's namespace table
    pub fn decode_sid(&self, sid: &Sid) -> Option<String> {
        self.namespaces().decode_sid(sid)
    }

    /// The binding of an IRI no scan read from a flake, such as a graph's
    /// name. Where one ledger answers the query it is that ledger's `Sid`,
    /// the form a triple binds the same IRI in, so the two meet at every
    /// equality surface with or without an index. Across ledgers no one
    /// table encodes it, and it stays the IRI.
    pub fn iri_binding(&self, iri: &Arc<str>) -> crate::binding::Binding {
        use crate::binding::Binding;
        if self.binds_iris_unencoded() {
            Binding::Iri(Arc::clone(iri))
        } else {
            Binding::sid(self.namespaces().encode_iri(iri))
        }
    }

    /// Whether an IRI the query itself writes (a `VALUES` cell, a `BIND`) must
    /// carry its ledger as scanned ones do: a `Sid` never equals an `IriMatch`,
    /// so one left plain meets no scanned row, and is a second group beside it.
    /// Scans stamp inside a body over another ledger
    /// ([`Self::scan_provenance_ledger`]), and in every scope of a dataset that
    /// spans ledgers but one that holds the primary ledger's own terms
    /// ([`Self::holds_primary_terms`]), where a written IRI is a `Sid` as a
    /// scanned one is.
    #[inline]
    pub(crate) fn stamps_written_iris(&self) -> bool {
        self.scan_provenance_ledger.is_some() || !self.holds_primary_terms()
    }

    /// Whether scans in this scope bind a subject as the primary ledger's
    /// plain `Sid` rather than as an `IriMatch`: the scopes that do not stamp
    /// ([`Self::stamps_written_iris`]). Only there does the `Sid` of a search
    /// hit's `IriMatch` stand for its IRI; in a dataset that spans ledgers it
    /// is another ledger's coding.
    #[inline]
    pub(crate) fn scans_bind_sids(&self) -> bool {
        !self.stamps_written_iris()
    }

    /// Whether several ledgers answer the query, so no one table encodes an
    /// IRI for all of them.
    fn binds_iris_unencoded(&self) -> bool {
        self.is_multi_ledger() || self.dataset.is_some_and(DataSet::spans_multiple_ledgers)
    }

    /// Check if we're in multi-ledger (dataset) mode.
    ///
    /// Returns `true` only when the currently active query scope spans more than
    /// one distinct ledger ID. This is a cached value computed at construction
    /// time, so it is free to call per-row.
    #[inline]
    pub fn is_multi_ledger(&self) -> bool {
        self.multi_ledger
    }

    /// Whether this is a history-range query over `[from_t, to_t]`.
    ///
    /// Equivalent to the plan's `TemporalMode::History`: both are derived
    /// from the same `history_time_range()` at the dataset layer, and nothing
    /// else sets `from_t`. Fast paths that read current leaflet state and
    /// emit one row per fact must decline here — a history range needs every
    /// assert and retract event in the window with its `t` and `op`, which
    /// only the scan's history mode produces.
    #[inline]
    pub fn is_history_range(&self) -> bool {
        self.from_t.is_some()
    }

    /// Compute the multi-ledger flag from dataset + active_graph state.
    ///
    /// A dataset wrapper alone is not enough: single-ledger `FROM` queries
    /// still need binary-store-backed late materialization and should behave like
    /// normal single-ledger execution.
    fn compute_multi_ledger(dataset: Option<&DataSet<'_>>, active_graph: &ActiveGraph) -> bool {
        let Some(ds) = dataset else {
            return false;
        };
        let graphs: Vec<_> = match active_graph {
            ActiveGraph::Default => ds.default_graphs().iter().collect(),
            ActiveGraph::Named(iri) => ds.named_graph(iri).into_iter().collect(),
        };
        let Some(first) = graphs.first() else {
            return false;
        };
        graphs
            .iter()
            .skip(1)
            .any(|graph| graph.ledger_id.as_ref() != first.ledger_id.as_ref())
    }

    /// Decode a SID to an IRI using a specific ledger's namespace table
    ///
    /// Used in multi-ledger mode to decode SIDs from the correct ledger.
    /// Falls back to the primary db if the ledger is not found.
    pub fn decode_sid_in_ledger(&self, sid: &Sid, ledger_id: &str) -> Option<String> {
        if let Some(ds) = &self.dataset {
            // Search all graphs (default and named) by ledger_id
            if let Some(graph) = ds.find_by_ledger_id(ledger_id) {
                return graph.snapshot.decode_sid(sid);
            }
        }
        // Fallback to primary db
        self.decode_sid(sid)
    }

    /// Encode an IRI to a SID using a specific ledger's namespace table
    ///
    /// Used in multi-ledger mode when re-encoding an IRI for a target ledger.
    /// This is needed when an IriMatch from one ledger needs to be used in
    /// a scan against a different ledger.
    pub fn encode_iri_in_ledger(&self, iri: &str, ledger_id: &str) -> Option<Sid> {
        if let Some(ds) = &self.dataset {
            // Search all graphs (default and named) by ledger_id
            if let Some(graph) = ds.find_by_ledger_id(ledger_id) {
                return graph.snapshot.encode_iri(iri);
            }
        }
        // Fallback to primary db
        self.encode_iri(iri)
    }

    /// Get the ledger ID for the currently active graph (if in dataset mode)
    ///
    /// Returns the ledger ID when a single named graph is active,
    /// or None for single-db mode or when multiple default graphs are active.
    pub fn active_ledger_id(&self) -> Option<&str> {
        match (&self.dataset, &self.active_graph) {
            (Some(ds), ActiveGraph::Named(iri)) => {
                ds.named_graph(iri).map(|g| g.ledger_id.as_ref())
            }
            _ => None,
        }
    }

    /// The dataset the query named with `FROM` / `FROM NAMED`, if any.
    ///
    /// `None` for a union default graph (see [`DataSet::implicit`]), which is
    /// scanned as a dataset but otherwise stands where no dataset would:
    /// consult this, not `dataset`, for anything that depends on how the query
    /// addressed its graphs rather than on which graphs a pattern scans.
    pub fn explicit_dataset(&self) -> Option<&'a DataSet<'a>> {
        self.dataset.filter(|ds| ds.is_explicit())
    }

    /// Attach a dataset to this execution context for multi-graph queries
    pub fn with_dataset(mut self, dataset: &'a DataSet<'a>) -> Self {
        self.multi_ledger = Self::compute_multi_ledger(Some(dataset), &self.active_graph);
        self.dataset = Some(dataset);
        self.term_view_once = TermViewMemo::default();
        self.capture_query_policy();
        self
    }

    /// Get active graphs for scanning
    ///
    /// Returns `Single` when no dataset is present (callers should use `ctx.active_snapshot`),
    /// or `Many` with the active graph(s) from the dataset.
    ///
    /// Returns `Single` when no dataset is present, or `Many` with the relevant graph references to iterate over.
    pub fn active_graphs(&self) -> ActiveGraphs<'a, '_> {
        match (&self.dataset, &self.active_graph) {
            (None, _) => ActiveGraphs::Single,
            (Some(ds), ActiveGraph::Default) => {
                ActiveGraphs::Many(ds.default_graphs().iter().collect())
            }
            (Some(ds), ActiveGraph::Named(iri)) => {
                ActiveGraphs::Many(ds.named_graph(iri).into_iter().collect())
            }
        }
    }

    /// The graphs a property path or shortest path traverses as one graph.
    ///
    /// That is the single active graph, or every member of a multi-graph
    /// default graph drawn from one ledger: a union default graph, or `FROM`
    /// naming several graphs of a ledger. Graphs of one ledger share its
    /// namespace table, so a node reached in one member is the same node in
    /// the next and a path continues across them. A default graph spanning
    /// ledgers is refused, since their SIDs are not comparable.
    pub fn path_graphs(&self) -> Result<Vec<PathGraph<'a>>, QueryError> {
        match self.active_graphs() {
            ActiveGraphs::Single => Ok(vec![PathGraph {
                snapshot: self.active_snapshot,
                overlay: self.overlay(),
                to_t: self.to_t,
                g_id: self.binary_g_id,
                policy_enforcer: self.policy_enforcer.clone(),
            }]),
            ActiveGraphs::Many(_) if self.is_multi_ledger() => Err(QueryError::InvalidQuery(
                "Property paths over a default graph spanning ledgers are not supported; \
                 use GRAPH to select a single graph"
                    .to_string(),
            )),
            ActiveGraphs::Many(graphs) => Ok(graphs
                .into_iter()
                .map(|g| PathGraph {
                    snapshot: g.snapshot,
                    overlay: g.overlay,
                    to_t: g.to_t,
                    g_id: g.g_id,
                    policy_enforcer: self.member_policy(g).cloned(),
                })
                .collect()),
        }
    }

    /// The snapshot a path traversal encodes its endpoints against. The graphs
    /// of [`Self::path_graphs`] share one ledger's namespace table, so any of
    /// them serves.
    pub fn path_snapshot(&self) -> Result<&'a LedgerSnapshot, QueryError> {
        if self.dataset.is_none() {
            return Ok(self.active_snapshot);
        }
        Ok(self
            .path_graphs()?
            .first()
            .map_or(self.active_snapshot, |g| g.snapshot))
    }

    /// True when the active scope resolves to exactly one graph and that
    /// graph carries no novelty overlay (never had one, drained by an index
    /// swap, or holding rows only for other graphs).
    ///
    /// The batched join/probe helpers (`flush_batched_*_binary`,
    /// `batched_subject_probe_binary`, `batched_subject_star_spot`) read base
    /// leaflets directly and never merge overlay flakes, so they silently drop
    /// novelty asserts and resurrect novelty-retracted rows. Every batched
    /// leaflet-probe path must check this and fall back to the per-row scan
    /// (whose binary cursor merges the overlay) when it returns `false`.
    pub fn overlay_free_single_graph(&self) -> bool {
        fn overlay_free(overlay: &dyn OverlayProvider, g_id: GraphId) -> bool {
            overlay.epoch() == 0
                || overlay.is_effectively_empty()
                || overlay.overlay_flake_count(g_id) == Some(0)
        }
        if !self.reads_exactly_one_graph() {
            return false;
        }
        match self.active_graphs() {
            ActiveGraphs::Single => overlay_free(self.overlay(), self.binary_g_id),
            ActiveGraphs::Many(graphs) => graphs
                .first()
                .is_some_and(|g| overlay_free(g.overlay, g.g_id)),
        }
    }

    /// How many graphs this scope's active graph reads ([`ScopeKind::of`]),
    /// which the planner's [`PlanningContext::index_scope_kind`] answers too,
    /// so a lane the planner admits is a lane the runtime admits.
    ///
    /// [`PlanningContext::index_scope_kind`]: crate::temporal_mode::PlanningContext::index_scope_kind
    pub fn scope_kind(&self) -> ScopeKind {
        ScopeKind::of(&self.active_graph, self.dataset)
    }

    /// Whether this scope reads exactly one graph ([`ScopeKind::One`]): no
    /// dataset, or a dataset whose active graph is one graph (a named graph,
    /// or a default graph of one). A default graph of several graphs, of one
    /// ledger or of several, reads several; `FROM NAMED` alone, a default
    /// graph of none, reads none.
    ///
    /// The structural half of [`Self::index_scope`], for a single-graph lane
    /// that needs no index (the partitioned GROUP BY) or that discharges the
    /// view policy per predicate itself (the batched probe lanes). A lane that
    /// reads the index takes its graph from [`Self::index_scope`] instead.
    pub fn reads_exactly_one_graph(&self) -> bool {
        self.scope_kind() == ScopeKind::One
    }

    /// Whether this scope reads exactly one graph through its binary index
    /// ([`ScopeKind::reads_one_graph_index`]: one graph, a store attached, and
    /// bindings in the terms of the store's ledger,
    /// [`Self::holds_primary_terms`]), which the planner answers too.
    /// Individual call sites may layer additional conditions (e.g.
    /// `to_t >= base_t`).
    pub fn has_binary_store(&self) -> bool {
        self.scope_kind().reads_one_graph_index(
            self.terms.store().is_some(),
            crate::index_scope::ScopeTerms::of(self.holds_primary_terms()),
        )
    }

    /// Whether a namespace-neutral term (an `IriMatch`) that reaches this
    /// scope is brought into the primary ledger's terms
    /// (`dataset_operator::ScopeEntry`): a scope that holds them
    /// ([`Self::holds_primary_terms`]) in a dataset that spans ledgers. A
    /// producer of such terms there (a search hit, a `GRAPH` or `SERVICE`
    /// body over another ledger) hands them on that way.
    pub fn takes_neutral_terms_home(&self) -> bool {
        self.dataset.is_some_and(DataSet::spans_multiple_ledgers) && self.holds_primary_terms()
    }

    /// The context an index lane of this scope reads its one graph through,
    /// when the scope is namespace-neutral (`scan_provenance_ledger`: a
    /// `GRAPH` body over another ledger of a dataset that spans ledgers) and
    /// that graph has a store of its own: the graph's own context, as its
    /// scans read it (`with_graph_ref`), decoding what it reads. A lane that
    /// reads through it keys a carried term by its IRI and stamps what it
    /// binds with the scope's ledger before the scope sees it.
    ///
    /// `None` elsewhere, a history range included, so a lane there reads
    /// through this context or not at all.
    pub(crate) fn neutral_member_ctx(&self) -> Option<ExecutionContext<'a>> {
        if self.scan_provenance_ledger.is_none()
            || self.binary_store().is_some()
            || self.is_history_range()
        {
            return None;
        }
        let ActiveGraphs::Many(graphs) = self.active_graphs() else {
            return None;
        };
        let [graph] = graphs.as_slice() else {
            return None;
        };
        crate::term_source::binary_range_provider(graph.snapshot)?;
        let mut member = self.with_graph_ref(graph);
        member.eager_materialization = true;
        Some(member)
    }

    /// `self` reading through the memo caches `kept` holds, when they were
    /// filled through a context over the same graph at the same `t`
    /// ([`MemberCaches`]); otherwise `kept` takes `self`'s, empty as
    /// [`Self::with_graph_ref`] starts them. An operator that derives a
    /// member's context per call ([`Self::neutral_member_ctx`]) keeps them,
    /// so the member's constants resolve, and its overlay translates, once
    /// rather than once per call.
    pub(crate) fn keeping_caches(mut self, kept: &mut Option<MemberCaches>) -> Self {
        let key = MemberCaches::key_of(&self);
        match kept {
            Some(caches) if caches.key == key => {
                self.const_sid_cache = Arc::clone(&caches.const_sid);
                self.lang_tag_cache = Arc::clone(&caches.lang_tag);
                self.subject_iri_cache = Arc::clone(&caches.subject_iri);
                self.overlay_ops_cache = Arc::clone(&caches.overlay_ops);
                self.translated_overlay_cache = Arc::clone(&caches.translated_overlay);
            }
            _ => {
                *kept = Some(MemberCaches {
                    key,
                    const_sid: Arc::clone(&self.const_sid_cache),
                    lang_tag: Arc::clone(&self.lang_tag_cache),
                    subject_iri: Arc::clone(&self.subject_iri_cache),
                    overlay_ops: Arc::clone(&self.overlay_ops_cache),
                    translated_overlay: Arc::clone(&self.translated_overlay_cache),
                });
            }
        }
        self
    }

    /// Whether this scope's bindings are the primary ledger's own terms: its
    /// `Sid`s, and the ids of the store this context reads it through. The
    /// other form is namespace-neutral: every reference an `IriMatch`, which
    /// carries its IRI and the ledger it came from.
    ///
    /// Always outside a dataset that spans ledgers. Inside one, a scope holds
    /// the primary's terms when it reads only graphs of the primary's ledger,
    /// through the primary's store, and no enclosing scope made it neutral
    /// (`scan_provenance_ledger`, armed by every `GRAPH` body of such a
    /// dataset and by a `SERVICE` body over another ledger): the default
    /// graph of such a dataset when it is the primary ledger's alone, which
    /// the query path then gives the primary's store. Patterns and
    /// expressions are coded in the primary's terms, so no other ledger's
    /// scope can hold its own: a scope over another ledger is neutral, its
    /// rows are stamped on the way in (`dataset_operator::stamp_seed_row`)
    /// and brought back into these terms on the way out
    /// (`dataset_operator::ScopeEntry`).
    pub fn holds_primary_terms(&self) -> bool {
        let Some(ds) = self.dataset else {
            return true;
        };
        if !ds.spans_multiple_ledgers() {
            return true;
        }
        if self.scan_provenance_ledger.is_some() || self.binary_store().is_none() {
            return false;
        }
        let primary = self.original_snapshot.ledger_id.as_str();
        let of_primary = |g: &crate::dataset::GraphRef<'_>| g.ledger_id.as_ref() == primary;
        match &self.active_graph {
            ActiveGraph::Default => {
                let members = ds.default_graphs();
                !members.is_empty() && members.iter().all(of_primary)
            }
            ActiveGraph::Named(iri) => ds.named_graph(iri).is_some_and(of_primary),
        }
    }

    /// What this scope reads through the ledger's binary index, or `None`
    /// where no index lane may run: no store attached, a scope whose bindings
    /// are not the store's ledger's terms ([`Self::holds_primary_terms`]: a
    /// scope over another ledger of a dataset that spans ledgers), a history range, a view policy that filters, or a default
    /// graph whose members are not all read through this context's store and
    /// dictionary novelty, or not all in trees of their own (pooled).
    ///
    /// - [`IndexScope::One`]: the graph `binary_g_id` names, at this
    ///   context's overlay and `t`, as every single-graph lane has read it.
    /// - [`IndexScope::Union`]: each member of the default graph, at its own
    ///   overlay and `t`.
    /// - [`IndexScope::Empty`]: a default graph of none.
    ///
    /// A lane that reads the index gets its graph here and matches on the
    /// result; a lane that reads one graph declines every arm but `One`.
    pub fn index_scope(&self) -> Option<IndexScope<'_>> {
        if !self.allow_unfiltered() {
            return None;
        }
        self.index_scope_policy_cleared()
    }

    /// [`Self::index_scope`] with the view policy **already discharged by the
    /// caller**: use only after the policy gate for every predicate the lane
    /// reads returned `Allow` (`cursor_fast_path_for_predicate`,
    /// `policy_lane_for_predicates`).
    pub fn index_scope_policy_cleared(&self) -> Option<IndexScope<'_>> {
        let store = self.terms.store()?;
        if self.is_history_range() {
            return None;
        }
        match self.scope_kind() {
            ScopeKind::One => {
                if !self.holds_primary_terms() {
                    return None;
                }
                Some(IndexScope::One(IndexMember::new(
                    store,
                    self.binary_g_id,
                    self.overlay(),
                    self.to_t,
                )))
            }
            // The members' ids are comparable only if every member reads this
            // store's dictionaries and this dictionary novelty; a dataset
            // shares them per ledger and time (`LedgerLoads`, fluree-db-api).
            // The union lanes read each member's own tree, which a pooled
            // graph does not have: they would read one as empty.
            ScopeKind::Union => {
                let dict_novelty = self.terms.dict_novelty()?;
                let members = self
                    .dataset?
                    .default_graphs()
                    .iter()
                    .map(|g| {
                        let provider = binary_range_provider(g.snapshot)?;
                        (Arc::ptr_eq(provider.store(), store)
                            && Arc::ptr_eq(provider.dict_novelty(), dict_novelty)
                            && !store.is_pooled(g.g_id))
                        .then(|| IndexMember::new(store, g.g_id, g.overlay, g.to_t))
                    })
                    .collect::<Option<_>>()?;
                MemberSet::new(store, members).map(IndexScope::Union)
            }
            ScopeKind::Empty => Some(IndexScope::Empty),
            ScopeKind::None => None,
        }
    }

    /// The view of the one graph this scope reads through the binary index
    /// ([`Self::has_binary_store`]): its terms, and its own rows' values by
    /// `o_type`. `None` over a default graph of several graphs, which has no
    /// one graph; a reader that only decodes bindings takes
    /// [`Self::term_view`] instead.
    ///
    /// Callers should grab this once at operator construction and store it —
    /// not call it in tight loops (each call clones an Arc).
    pub fn one_graph_view(&self) -> Option<BinaryGraphView> {
        if !self.has_binary_store() {
            return None;
        }
        let view = self
            .terms
            .graph_view(self.binary_g_id)?
            .with_tracker(self.tracker.clone())
            .with_key_read_errors(Arc::clone(&self.key_read_errors))
            .with_shard_pins(Arc::clone(&self.vector_shard_pins));
        Some(view)
    }

    /// The decoder for this scope's encoded bindings: its store's terms,
    /// which are the same in every graph of the store, and each arena
    /// literal through the graph it carries. `Some` wherever this scope's
    /// encoded bindings name one store's ids: one graph read through the
    /// index, or a default graph whose members are all read through this
    /// context's store and dictionary novelty ([`IndexScope::Union`]).
    ///
    /// It has no graph, so it cannot read any graph's index; a reader of one
    /// graph takes [`Self::one_graph_view`].
    pub fn term_view(&self) -> Option<TermView> {
        let union = || {
            matches!(
                self.index_scope_policy_cleared(),
                Some(IndexScope::Union(_))
            )
        };
        if !self.has_binary_store() && !union() {
            return None;
        }
        // Keys built through it record the reads they can't return in the
        // query's slot, which the operators that key rows check, and pin the
        // shards their comparisons read in the query's pins.
        let terms = self
            .terms
            .term_view()?
            .with_tracker(self.tracker.clone())
            .with_key_read_errors(Arc::clone(&self.key_read_errors))
            .with_shard_pins(Arc::clone(&self.vector_shard_pins));
        Some(terms)
    }

    /// [`Self::term_view`], or where the scope has none, the store's terms
    /// through this context's dictionary novelty: for a reader that holds a
    /// subject id of this context's store whatever graphs are active (a path
    /// endpoint). `None` with no store.
    pub(crate) fn store_term_view(&self) -> Option<TermView> {
        self.term_view()
            .or_else(|| Some(self.terms.term_view()?.with_tracker(self.tracker.clone())))
    }

    /// `f` over this scope's decoder ([`Self::term_view`]), built once per
    /// context: for a caller that decodes one value at a time, where building
    /// it per value would cost more than the decode under a union. `None`
    /// where [`Self::term_view`] is.
    pub fn with_term_view<R>(&self, f: impl FnOnce(&TermView) -> R) -> Option<R> {
        let key = self.term_view_key();
        let (built_for, terms) = self
            .term_view_once
            .0
            .get_or_init(|| (key, self.term_view()));
        if *built_for == key {
            return terms.as_ref().map(f);
        }
        self.term_view().as_ref().map(f)
    }

    /// The store and dictionary novelty [`Self::term_view`] reads, by address.
    fn term_view_key(&self) -> TermViewKey {
        self.terms.id_key()
    }

    /// Decode an `EncodedLit` binding value using DictNovelty-aware routing.
    ///
    /// Thin wrapper around [`BinaryGraphView::decode_value_from_kind`] which
    /// handles watermark routing automatically when `dict_novelty` is present.
    ///
    /// `arena_g_id` is the binding's own: the graph an arena-backed literal's
    /// handle indexes ([`BinaryGraphView::decode_value_from_kind`]).
    ///
    /// Returns `None` if no binary store is attached.
    #[allow(clippy::too_many_arguments)]
    pub fn decode_encoded_value(
        &self,
        o_kind: u8,
        o_key: u64,
        p_id: u32,
        dt_id: u16,
        lang_id: u16,
        arena_g_id: GraphId,
    ) -> Option<std::io::Result<fluree_db_core::FlakeValue>> {
        use fluree_db_core::ids::DatatypeDictId;
        use fluree_db_core::value_id::{ObjKey, ObjKind};
        use fluree_db_core::FlakeValue;
        // Inline numerics are self-contained in `o_key` — decode them directly
        // rather than building a fresh BinaryGraphView per call (a per-row cost
        // when filters/arithmetic touch encoded numeric literals). Gated on the
        // standard integer/double dt_ids; other shapes (e.g. an integer-valued
        // double stored as NUM_INT by novelty) fall through to the view path.
        let okind = ObjKind::from_u8(o_kind);
        if okind == ObjKind::NUM_INT
            && (dt_id == DatatypeDictId::INTEGER.as_u16() || dt_id == DatatypeDictId::LONG.as_u16())
        {
            return Some(Ok(FlakeValue::Long(ObjKey::from_u64(o_key).decode_i64())));
        }
        if okind == ObjKind::NUM_F64
            && (dt_id == DatatypeDictId::DOUBLE.as_u16() || dt_id == DatatypeDictId::FLOAT.as_u16())
        {
            return Some(Ok(FlakeValue::Double(ObjKey::from_u64(o_key).decode_f64())));
        }
        self.with_term_view(|gv| {
            gv.decode_value_from_kind(o_kind, o_key, p_id, dt_id, lang_id, arena_g_id)
        })
    }

    /// Resolve a binding-level `lang_id` to its language tag, memoized per
    /// query (see [`LangTagCache`]). Returns `None` for `lang_id == 0` and for
    /// an id the persisted store cannot resolve. Overlay-ephemeral lang ids
    /// (`DictOverlay::assign_lang_id`) are scan-internal and do not escape
    /// into eval-visible bindings today — any novelty drops scans to the
    /// non-late-materialized `Lit` path (pinned by
    /// `sparql_stored_lang_equality_with_post_index_novelty`) — so callers
    /// that checked `lang_id != 0` must treat a `None` here as an
    /// UNRESOLVABLE tag (unknown value), never as "no tag".
    pub fn lang_tag_for_id(&self, lang_id: u16) -> Option<Arc<str>> {
        if lang_id == 0 {
            return None;
        }
        if let Some(hit) = self
            .lang_tag_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&lang_id)
        {
            return hit.clone();
        }
        let resolved: Option<Arc<str>> = self
            .terms
            .store()
            .and_then(|s| s.decode_meta(lang_id, fluree_db_core::list_index::NONE))
            .and_then(|m| m.lang)
            .map(Arc::from);
        self.lang_tag_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(lang_id, resolved.clone());
        resolved
    }

    /// `STR()` of a late-materialized subject, resolved once per distinct id
    /// per query. A self-join over a hub evaluates `str(?a) > str(?b)` tens of
    /// millions of times over a few thousand distinct subjects (StarBench
    /// S10: 34M decodes of ~33k values were 7.6 s of an 8.8 s query), and each
    /// evaluation walked the dictionary and formatted the prefix again.
    /// `resolve` runs unlocked on a miss; a `None` from it is not memoized so
    /// the caller's slow path can report it. Without a binary store there is
    /// nothing late-materialized to memoize.
    pub fn subject_iri_str_memo(
        &self,
        s_id: u64,
        resolve: impl FnOnce() -> Option<Arc<str>>,
    ) -> Option<Arc<str>> {
        let store_id = self.terms.store()?.store_id();
        memoize_subject_iri(&self.subject_iri_cache, (store_id, s_id), resolve)
    }

    /// Whether this context reads the index store the query was given, whose
    /// arenas the provider maps ([`Self::fulltext_providers`],
    /// [`Self::spatial_providers`]) hold under that store's predicate ids. A
    /// context derived for a graph read through another store (the ledger at
    /// another time) does not.
    pub(crate) fn reads_query_store(&self) -> bool {
        std::ptr::eq(self.active_snapshot, self.original_snapshot)
            || match (
                self.terms.store(),
                binary_range_provider(self.original_snapshot),
            ) {
                (Some(store), Some(provider)) => Arc::ptr_eq(store, provider.store()),
                (None, None) => true,
                _ => false,
            }
    }

    /// The full-text arena of `(g_id, p_id, lang_id)` in the store this
    /// context reads: the query's map for the store it was built from, else
    /// the store's own.
    pub(crate) fn fulltext_arena(
        &self,
        g_id: GraphId,
        p_id: u32,
        lang_id: u16,
    ) -> Option<&Arc<FulltextArena>> {
        if self.reads_query_store() {
            self.fulltext_providers?.get(&(g_id, p_id, lang_id))
        } else {
            self.terms.store()?.fulltext_arena(g_id, p_id, lang_id)
        }
    }

    /// The language id of `"en"` in the store this context reads
    /// ([`Self::english_lang_id`] is the query's store's).
    pub(crate) fn fulltext_english_lang_id(&self) -> Option<u16> {
        if self.reads_query_store() {
            self.english_lang_id
        } else {
            self.terms.store()?.resolve_lang_id("en")
        }
    }

    /// Resolve a subject ID to an IRI, using DictNovelty-aware routing.
    ///
    /// Thin wrapper around [`BinaryGraphView::resolve_subject_iri`] which
    /// handles watermark routing automatically when `dict_novelty` is present.
    ///
    /// Returns `None` if no binary store is attached.
    pub fn resolve_subject_iri(&self, s_id: u64) -> Option<std::io::Result<String>> {
        self.with_term_view(|gv| gv.resolve_subject_iri(s_id))
    }

    /// Get the default graphs slice without allocation (for scan hot path).
    ///
    /// Returns `Some(&[GraphRef])` if in dataset mode with default graph active,
    /// `None` otherwise (single-db mode or named graph active).
    ///
    /// Use this instead of `active_graphs()` in tight loops to avoid Vec allocation.
    pub fn default_graphs_slice(&self) -> Option<&[crate::dataset::GraphRef<'a>]> {
        match (&self.dataset, &self.active_graph) {
            (Some(ds), ActiveGraph::Default) => Some(ds.default_graphs()),
            _ => None,
        }
    }

    /// Whether `iri` names a graph read from a snapshot: one the ledger of a
    /// query with no dataset registers, a dataset member (or member alias) no
    /// provider reads ([`GraphRef::may_be_mapped`]), or, with no dataset, a
    /// native primary's default graph by its own address.
    /// Such a graph is never asked about as a graph source, even when its IRI
    /// spells one's address.
    pub fn graph_is_native(&self, iri: &str) -> bool {
        self.single_db_user_graph_id(iri).is_some()
            || match self.dataset {
                Some(ds) => ds
                    .named_graph(iri)
                    .is_some_and(|graph| !graph.may_be_mapped()),
                None => {
                    self.primary_kind == MemberKind::Native
                        && self.single_db_names_default_graph(iri)
                }
            }
    }

    /// The id a graph source's readers ask the provider with for the graph
    /// `name` names. A dataset member is read by its own identity: the source
    /// its view was loaded from, whose pin the query pushed under that id, so
    /// every name the dataset gives it (a pinned address, a `urn:fluree:`
    /// spelling, an alias) reads the same source. With no dataset, a name that
    /// spells a source's address at head is read by the source's id; any other
    /// name is its own key.
    pub fn source_id_for(&self, name: &Arc<str>) -> Arc<str> {
        if let Some(ds) = self.explicit_dataset() {
            if let Some(graph) = ds.named_graph(name).filter(|g| g.may_be_mapped()) {
                return Arc::clone(&graph.ledger_id);
            }
            return Arc::clone(name);
        }
        match crate::dataset::addressed_source(name) {
            Some((id, false)) => Arc::from(id.as_str()),
            _ => Arc::clone(name),
        }
    }

    /// What `GRAPH <iri>` reads in this single-ledger view
    /// ([`single_ledger_graph`]). `None` when the query names a dataset, whose
    /// members are the named graphs (a union default graph names graphs as no
    /// dataset does).
    fn single_db_graph(&self, iri: &str) -> Option<SingleLedgerGraph> {
        if self.explicit_dataset().is_some() {
            return None;
        }
        Some(single_ledger_graph(self.active_snapshot, self.to_t, iri))
    }

    /// Resolve a `GRAPH <iri>` to a user-registered named graph's `g_id`, or
    /// `None` when the query names a dataset (`FROM` / `FROM NAMED`), the IRI
    /// names no graph, or it names a reserved system graph or the default graph
    /// (the ledger's own address, even if a registered graph shares the text).
    ///
    /// A graph dropped as of `to_t` names no graph here either, as one that
    /// was never written does not.
    pub fn single_db_user_graph_id(&self, iri: &str) -> Option<GraphId> {
        match self.single_db_graph(iri)? {
            SingleLedgerGraph::User(g_id) => Some(g_id),
            _ => None,
        }
    }

    /// Refuse a `GRAPH <iri>` naming a user graph that a commit after `to_t`
    /// dropped: the query asks what the graph held then, which the drop took,
    /// and reading that as an empty graph would answer something else.
    pub fn refuse_dropped_graph(&self, iri: &str) -> crate::error::Result<()> {
        if !self.active_snapshot.graph_registry.has_drops() {
            return Ok(());
        }
        match self.single_db_graph(iri) {
            Some(SingleLedgerGraph::DroppedAfter { floor, .. }) => {
                Err(crate::error::QueryError::GraphDropped {
                    graph: iri.to_string(),
                    floor,
                    t: self.to_t,
                })
            }
            _ => Ok(()),
        }
    }

    /// Whether `GRAPH <iri>` names this single-ledger view's default graph:
    /// the ledger's own address, in any spelling.
    pub fn single_db_names_default_graph(&self, iri: &str) -> bool {
        matches!(self.single_db_graph(iri), Some(SingleLedgerGraph::Default))
    }

    /// User-registered named graphs of the active snapshot, for `GRAPH ?g`
    /// discovery, each under the name that reads it back
    /// ([`TargetLedger::enumeration_name`](fluree_db_core::TargetLedger::enumeration_name)):
    /// its IRI, or `L#<iri>` for a graph registered under the ledger's own
    /// address. Excludes the default and reserved system graphs, and a graph
    /// no name reads back; empty when the query names a dataset.
    ///
    /// Each comes with the binding of its name ([`Self::iri_binding`]). The
    /// snapshot keeps the names and their `Sid`s
    /// ([`LedgerSnapshot::user_graph_names`]), so listing the graphs encodes
    /// nothing unless this context reads terms through another table.
    pub fn single_db_user_graphs(&self) -> Vec<UserGraph> {
        if self.explicit_dataset().is_some() {
            return Vec::new();
        }
        let names = self.active_snapshot.user_graph_names();
        let registry = &self.active_snapshot.graph_registry;
        let snapshot_encodes = self.namespaces().id() == names.table();
        names
            .iter()
            .filter(|graph| registry.visible_at(graph.g_id, self.to_t))
            .map(|graph| UserGraph {
                g_id: graph.g_id,
                binding: if snapshot_encodes && !self.binds_iris_unencoded() {
                    crate::binding::Binding::sid(graph.sid.clone())
                } else {
                    self.iri_binding(&graph.name)
                },
                iri: Arc::clone(&graph.name),
            })
            .collect()
    }

    /// The names of [`Self::single_db_user_graphs`].
    pub fn single_db_user_graph_iris(&self) -> Vec<Arc<str>> {
        self.single_db_user_graphs()
            .into_iter()
            .map(|graph| graph.iri)
            .collect()
    }

    /// Create a new context with a specific named graph active
    ///
    /// This is cheap: just creates a new context with a different `active_graph` enum.
    /// Used by `GraphOperator` to switch graph context during GRAPH pattern execution.
    ///
    /// A read inside the scope applies the policy that governs the graph it
    /// names, resolved here, once, so every reader of this context sees it, at
    /// any scope depth. A dataset member's comes from the resolver the generic
    /// per-member scan uses (`member_policy`); a graph of the ledger outside a
    /// dataset from `ledger_graph_policy`. In a dataset a graph that is not a
    /// member keeps this context's, and no single-graph reader reads it
    /// ([`ScopeKind::None`]).
    ///
    /// A member is also read at its own `t`, through its own snapshot,
    /// novelty and index, not the enclosing context's ([`Self::graph_state`]),
    /// so a lane that reads this context's index and the generic per-member
    /// scan read one state. The exception is a dataset that spans ledgers:
    /// its scopes have no index and read every graph through per-member
    /// contexts, and this one stays the context the query's terms are spelled
    /// in, which is the primary ledger's.
    pub fn with_active_graph(&self, iri: Arc<str>) -> Self {
        let member = self.dataset.and_then(|ds| ds.named_graph(&iri));
        if let Some(graph) = member {
            if !self.reads_state_of(graph) {
                return self.scope_reading(iri, graph);
            }
        }
        self.scope_over(iri, member)
    }

    /// [`Self::with_active_graph`] over `graph`, a member read at another
    /// state than this context's: its own, with memos of its own, since
    /// theirs leave out the store, the novelty and the `t`. The query keeps
    /// one set per member state ([`MemberStateMemos`]), so deriving the scope
    /// again for each parent row or batch reuses them. Apart from the common
    /// scope, so a scope over what this context already reads runs no more
    /// than it did.
    ///
    /// In a dataset that spans ledgers the scope stays in the query's terms,
    /// as its graphs are read through per-member contexts.
    #[inline(never)]
    fn scope_reading(&self, iri: Arc<str>, graph: &GraphRef<'a>) -> Self {
        let mut scope = self.scope_over(iri, Some(graph));
        if self.dataset.is_some_and(DataSet::spans_multiple_ledgers) {
            return scope;
        }
        let state = Self::graph_state(graph);
        scope.active_snapshot = state.snapshot;
        scope.overlay = Some(state.overlay);
        scope.to_t = state.to_t;
        scope.terms = state.terms;
        scope.runtime_small_dicts = state.runtime_small_dicts;
        let key = (
            std::ptr::from_ref(state.snapshot) as usize,
            std::ptr::from_ref(state.overlay).cast::<()>() as usize,
            state.to_t,
        );
        let memos = self
            .member_state_memos
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(key)
            .or_default()
            .clone();
        scope.const_sid_cache = memos.const_sid_cache;
        scope.lang_tag_cache = memos.lang_tag_cache;
        scope.subject_iri_cache = memos.subject_iri_cache;
        scope.overlay_ops_cache = memos.overlay_ops_cache;
        scope.translated_overlay_cache = memos.translated_overlay_cache;
        scope
    }

    /// The scope over `iri` (dataset member `member`, if it is one) that
    /// reads through this context's own state.
    #[inline(always)]
    fn scope_over(&self, iri: Arc<str>, member: Option<&GraphRef<'a>>) -> Self {
        // Route binary scans to the active graph's g_id: an explicit FROM NAMED
        // entry, else a registered user graph (single-db), else inherit (the
        // ledger alias addresses the default graph).
        let binary_g_id = member
            .map(|g| g.g_id)
            .or_else(|| self.single_db_user_graph_id(&iri))
            .unwrap_or(self.binary_g_id);
        let (policy_enforcer, policy_source) = match member {
            Some(graph) => (
                self.member_policy(graph).cloned(),
                self.member_policy_source(graph),
            ),
            None => self.ledger_graph_policy(binary_g_id),
        };
        let active_graph = ActiveGraph::Named(iri);
        let multi_ledger = Self::compute_multi_ledger(self.dataset, &active_graph);
        Self {
            active_snapshot: self.active_snapshot,
            vars: self.vars,
            to_t: self.to_t,
            from_t: self.from_t,
            overlay: self.overlay,
            batch_size: self.batch_size,
            policy_enforcer,
            policy_source,
            graph_policies: self.graph_policies.clone(),
            query_policy: self.query_policy.clone(),
            bm25_provider: self.bm25_provider,
            bm25_search_provider: self.bm25_search_provider,
            vector_provider: self.vector_provider,
            r2rml_provider: self.r2rml_provider,
            r2rml_table_provider: self.r2rml_table_provider,
            dataset: self.dataset,
            active_graph,
            tracker: self.tracker.clone(),
            cancellation: self.cancellation.clone(),
            key_read_errors: Arc::clone(&self.key_read_errors),
            vector_shard_pins: Arc::clone(&self.vector_shard_pins),
            strict_bind_errors: self.strict_bind_errors,
            include_system_facts: self.include_system_facts,
            cypher_vocab: self.cypher_vocab.clone(),
            evaluation_time: self.evaluation_time.clone(),
            trust_fk_refs: self.trust_fk_refs,
            deterministic_scans: self.deterministic_scans,
            path_pair_limit: self.path_pair_limit,
            terms: self.terms.clone(),
            binary_g_id,
            runtime_small_dicts: self.runtime_small_dicts,
            spatial_providers: self.spatial_providers,
            fulltext_providers: self.fulltext_providers,
            english_lang_id: self.english_lang_id,
            remote_service: self.remote_service,
            r2rml_graph_ids: self.r2rml_graph_ids.clone(),
            primary_kind: self.primary_kind,
            multi_ledger,
            eager_materialization: self.eager_materialization,
            reasoning_active: self.reasoning_active,
            reasoning_ops: self.reasoning_ops.clone(),
            original_snapshot: self.original_snapshot,
            scan_provenance_ledger: self.scan_provenance_ledger.clone(),
            const_sid_cache: self.const_sid_cache.clone(),
            lang_tag_cache: self.lang_tag_cache.clone(),
            subject_iri_cache: self.subject_iri_cache.clone(),
            term_view_once: TermViewMemo::default(),
            r2rml_parent_memo: self.r2rml_parent_memo.clone(),
            overlay_ops_cache: self.overlay_ops_cache.clone(),
            translated_overlay_cache: self.translated_overlay_cache.clone(),
            member_state_memos: self.member_state_memos.clone(),
        }
    }

    /// Whether this context already reads what `graph` is read through: the
    /// ledger at one `t`, one novelty, and one set of ids. Two graphs of a
    /// ledger loaded together do, though a named graph's view has its own copy
    /// of the snapshot.
    #[inline(always)]
    fn reads_state_of(&self, graph: &GraphRef<'a>) -> bool {
        self.to_t == graph.to_t
            && self
                .overlay
                .is_some_and(|overlay| std::ptr::addr_eq(overlay, graph.overlay))
            && (std::ptr::eq(self.active_snapshot, graph.snapshot)
                || self.reads_copy_of(graph.snapshot))
    }

    /// Whether `snapshot`, a copy of a snapshot that is not this context's
    /// own, reads the same ledger through the same ids.
    #[inline(never)]
    fn reads_copy_of(&self, snapshot: &LedgerSnapshot) -> bool {
        self.active_snapshot.ledger_id == snapshot.ledger_id
            && self.terms.shares_ids_with_snapshot(snapshot)
    }

    /// What `graph` is read through. The one place a derived context takes it
    /// from, for a `GRAPH` scope ([`Self::with_active_graph`]) and a
    /// per-member context ([`Self::with_graph_ref`]) alike.
    fn graph_state(graph: &GraphRef<'a>) -> GraphState<'a> {
        GraphState {
            snapshot: graph.snapshot,
            overlay: graph.overlay,
            to_t: graph.to_t,
            terms: TermSource::of(graph.snapshot),
            runtime_small_dicts: Self::extract_runtime_small_dicts(graph.snapshot),
        }
    }

    /// Create a new context targeting a specific graph reference
    ///
    /// Used by SERVICE operator to execute patterns against a specific ledger.
    /// The new context uses the graph's db, overlay, and to_t settings.
    pub fn with_graph_ref(&self, graph: &GraphRef<'a>) -> Self {
        let GraphState {
            snapshot,
            overlay,
            to_t,
            terms,
            runtime_small_dicts,
        } = Self::graph_state(graph);
        // An id names a term in one store and one dictionary novelty. A graph
        // read through others than this context's (the ledger at another
        // time) binds ids this context's readers cannot decode, so its scans
        // decode.
        let foreign_terms = terms.store().is_some() && !terms.shares_ids_with(&self.terms);
        let policy_enforcer = self.member_policy(graph).cloned();
        let policy_source = self.member_policy_source(graph);
        // A per-graph context represents a single specific graph — NOT a
        // dataset. Clear the dataset and multi_ledger flag so inner operators
        // (BinaryScanOperator, etc.) take the single-graph path. Provenance
        // stamping is the DatasetOperator's responsibility, not the inner
        // scan's.
        Self {
            active_snapshot: snapshot,
            vars: self.vars,
            to_t,
            from_t: self.from_t,
            overlay: Some(overlay),
            batch_size: self.batch_size,
            policy_enforcer,
            policy_source,
            graph_policies: None,
            query_policy: self.query_policy.clone(),
            bm25_provider: self.bm25_provider,
            bm25_search_provider: self.bm25_search_provider,
            vector_provider: self.vector_provider,
            r2rml_provider: self.r2rml_provider,
            r2rml_table_provider: self.r2rml_table_provider,
            dataset: None,
            active_graph: ActiveGraph::Default,
            tracker: self.tracker.clone(),
            cancellation: self.cancellation.clone(),
            key_read_errors: Arc::clone(&self.key_read_errors),
            vector_shard_pins: Arc::clone(&self.vector_shard_pins),
            strict_bind_errors: self.strict_bind_errors,
            include_system_facts: self.include_system_facts,
            cypher_vocab: self.cypher_vocab.clone(),
            evaluation_time: self.evaluation_time.clone(),
            trust_fk_refs: self.trust_fk_refs,
            deterministic_scans: self.deterministic_scans,
            path_pair_limit: self.path_pair_limit,
            terms,
            binary_g_id: graph.g_id,
            runtime_small_dicts,
            spatial_providers: self.spatial_providers,
            fulltext_providers: self.fulltext_providers,
            english_lang_id: self.english_lang_id,
            remote_service: self.remote_service,
            r2rml_graph_ids: self.r2rml_graph_ids.clone(),
            primary_kind: self.primary_kind,
            multi_ledger: false,
            eager_materialization: self.eager_materialization || foreign_terms,
            reasoning_active: self.reasoning_active,
            reasoning_ops: self.reasoning_ops.clone(),
            original_snapshot: self.original_snapshot,
            // A fresh per-graph scope: dataset members are stamped at the
            // member boundary by their owning `DatasetOperator`, and the
            // cross-ledger SERVICE path re-arms this explicitly on the
            // context it builds (`service.rs`).
            scan_provenance_ledger: None,
            // This per-graph context switches to `graph`'s own store/snapshot
            // (see `binary_store`/`active_snapshot` above) while clearing
            // `multi_ledger`, so the single-ledger const→s_id fast path DOES run
            // here — against a different store than the parent. A fresh
            // `const_sid_cache` is mandatory: its key is the const IRI ALONE
            // (store-implicit), so sharing the parent's would alias an s_id
            // resolved in one graph/store into another.
            const_sid_cache: ConstSidCache::default(),
            lang_tag_cache: LangTagCache::default(),
            subject_iri_cache: SubjectIriCache::default(),
            term_view_once: TermViewMemo::default(),
            // The R2RML parent-lookup memo, by contrast, is SAFE to share here
            // (F19): its key carries `graph_source_id` + `as_of_t`
            // (`R2rmlParentMemoKey`, r2rml/operator.rs), so a lookup cached under
            // one graph source can never be served for another — the store switch
            // that forces a fresh `const_sid_cache` cannot alias the memo. Sharing
            // lets PR-8b's query-scoped memo survive a correlated inner-join
            // rebuilt across a `with_graph_ref` boundary (SERVICE / multi-source
            // default R2RML), the one path `with_active_graph`'s clone doesn't
            // cover. (`with_active_graph` shares BOTH while it reads what this
            // context does.)
            r2rml_parent_memo: self.r2rml_parent_memo.clone(),
            overlay_ops_cache: SharedOverlayOpsCache::default(),
            translated_overlay_cache: TranslatedOverlayCache::default(),
            member_state_memos: self.member_state_memos.clone(),
        }
    }

    /// The store of a snapshot's range provider, when it has one.
    pub(crate) fn extract_binary_store(snapshot: &LedgerSnapshot) -> Option<Arc<BinaryIndexStore>> {
        binary_range_provider(snapshot).map(|brp| Arc::clone(brp.store()))
    }

    /// The dictionary novelty of a snapshot's range provider, when it has one.
    pub(crate) fn extract_dict_novelty(snapshot: &LedgerSnapshot) -> Option<Arc<DictNovelty>> {
        binary_range_provider(snapshot).map(|brp| Arc::clone(brp.dict_novelty()))
    }

    /// Extract `RuntimeSmallDicts` from a snapshot's `RangeProvider` via downcast.
    pub(crate) fn extract_runtime_small_dicts(
        snapshot: &'a LedgerSnapshot,
    ) -> Option<&'a RuntimeSmallDicts> {
        binary_range_provider(snapshot).map(|brp| brp.runtime_small_dicts().as_ref())
    }

    /// Attach a binary columnar index store for fast local-file scans.
    ///
    /// When set, `BinaryScanOperator` uses the binary cursor path instead of
    /// the `range_with_overlay` fallback for reading from binary columnar indexes.
    pub fn with_binary_store(mut self, store: Arc<BinaryIndexStore>, g_id: GraphId) -> Self {
        self.terms = self.terms.with_store(store);
        self.term_view_once = TermViewMemo::default();
        self.binary_g_id = g_id;
        // Store identity is part of the overlay-ops cache binding.
        self.overlay_ops_cache = SharedOverlayOpsCache::default();
        self.translated_overlay_cache = TranslatedOverlayCache::default();
        self
    }

    /// Attach a dictionary novelty layer for binary scan subject/string lookups.
    pub fn with_dict_novelty(mut self, dict_novelty: Arc<DictNovelty>) -> Self {
        self.terms = self.terms.with_dict_novelty(dict_novelty);
        self.term_view_once = TermViewMemo::default();
        // Dict-novelty identity is part of the overlay-ops cache binding.
        self.overlay_ops_cache = SharedOverlayOpsCache::default();
        self.translated_overlay_cache = TranslatedOverlayCache::default();
        self
    }

    /// Attach runtime predicate/datatype IDs carried by the db value.
    pub fn with_runtime_small_dicts(mut self, runtime_small_dicts: &'a RuntimeSmallDicts) -> Self {
        self.runtime_small_dicts = Some(runtime_small_dicts);
        // Small-dict identity is part of the overlay-ops cache binding.
        self.overlay_ops_cache = SharedOverlayOpsCache::default();
        self.translated_overlay_cache = TranslatedOverlayCache::default();
        self
    }

    /// Force eager materialization of binary-scan bindings.
    pub fn with_eager_materialization(mut self) -> Self {
        self.eager_materialization = true;
        self
    }

    /// See [`reasoning_ops`](Self::reasoning_ops).
    pub fn with_reasoning_ops(mut self, ops: crate::reasoning_ops::ReasoningOpsHandle) -> Self {
        self.reasoning_ops = Some(ops);
        self
    }

    /// Mark that a reasoning/entailment mode is active for this query.
    ///
    /// See [`reasoning_active`](Self::reasoning_active). Used by the R2RML
    /// rewriter to refuse an exact-class wildcard fusion that could drop a
    /// subclass-entailed subject.
    pub fn with_reasoning_active(mut self, active: bool) -> Self {
        self.reasoning_active = active;
        self
    }

    /// Set the graph ID for range queries.
    ///
    /// This sets `binary_g_id` independently of `binary_store`, which is needed
    /// for the `range_with_overlay()` fallback path in `BinaryScanOperator` where
    /// the graph ID must reach the range provider even without a local binary store.
    pub fn with_graph_id(mut self, g_id: GraphId) -> Self {
        self.binary_g_id = g_id;
        self
    }
}

/// The memo behind [`ExecutionContext::subject_iri_str_memo`], keyed by
/// `(store id, subject id)`. A hit skips `resolve`; a miss runs it unlocked
/// and stores what it returns; a `None` is not stored. Bounded by clearing
/// rather than evicting.
fn memoize_subject_iri(
    cache: &SubjectIriCache,
    key: (u64, u64),
    resolve: impl FnOnce() -> Option<Arc<str>>,
) -> Option<Arc<str>> {
    const MAX_ENTRIES: usize = 1 << 18;
    if let Some(hit) = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
    {
        return Some(hit.clone());
    }
    let resolved = resolve()?;
    let mut cache = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if cache.len() >= MAX_ENTRIES {
        cache.clear();
    }
    cache.insert(key, resolved.clone());
    Some(resolved)
}

#[cfg(test)]
mod subject_iri_memo_tests {
    use super::{memoize_subject_iri, SubjectIriCache};
    use std::cell::Cell;
    use std::sync::Arc;

    #[test]
    fn resolves_each_store_subject_once_and_never_memoizes_a_miss() {
        let cache = SubjectIriCache::default();
        let calls = Cell::new(0);
        let resolve = |iri: Option<&str>| {
            calls.set(calls.get() + 1);
            iri.map(Arc::from)
        };
        let alice = Some("http://example.org/alice");

        assert_eq!(
            memoize_subject_iri(&cache, (1, 7), || resolve(alice)).as_deref(),
            alice
        );
        assert_eq!(
            memoize_subject_iri(&cache, (1, 7), || resolve(Some("stale"))).as_deref(),
            alice,
            "a hit returns the stored IRI without resolving"
        );
        assert_eq!(calls.get(), 1);

        // A dataset's ledgers reuse subject ids for different nodes.
        let bob = Some("http://example.org/bob");
        assert_eq!(
            memoize_subject_iri(&cache, (2, 7), || resolve(bob)).as_deref(),
            bob
        );
        assert_eq!(calls.get(), 2);

        // A failed resolve is not stored, so the next call resolves again.
        assert_eq!(memoize_subject_iri(&cache, (1, 8), || resolve(None)), None);
        assert_eq!(
            memoize_subject_iri(&cache, (1, 8), || resolve(alice)).as_deref(),
            alice
        );
        assert_eq!(calls.get(), 4);
    }
}

/// Well-known datatype SIDs
///
/// These are common XSD datatypes used in Fluree.
///
/// Also provides fast datatype family equivalence checking for the scan loop.
/// Integer family: xsd:integer, xsd:long, xsd:int, xsd:short, xsd:byte
/// Float family: xsd:double, xsd:float
#[derive(Debug, Clone)]
pub struct WellKnownDatatypes {
    /// xsd:string (namespace code 2)
    pub xsd_string: Sid,
    /// xsd:long (namespace code 2)
    pub xsd_long: Sid,
    /// xsd:integer (namespace code 2) - arbitrary precision integer
    pub xsd_integer: Sid,
    /// xsd:int (namespace code 2) - 32-bit integer
    pub xsd_int: Sid,
    /// xsd:short (namespace code 2) - 16-bit integer
    pub xsd_short: Sid,
    /// xsd:byte (namespace code 2) - 8-bit integer
    pub xsd_byte: Sid,
    /// xsd:double (namespace code 2)
    pub xsd_double: Sid,
    /// xsd:float (namespace code 2) - 32-bit float
    pub xsd_float: Sid,
    /// xsd:decimal (namespace code 2) - arbitrary precision decimal
    pub xsd_decimal: Sid,
    /// xsd:boolean (namespace code 2)
    pub xsd_boolean: Sid,
    /// xsd:dateTime (namespace code 2)
    pub xsd_datetime: Sid,
    /// xsd:date (namespace code 2)
    pub xsd_date: Sid,
    /// xsd:time (namespace code 2)
    pub xsd_time: Sid,
    /// xsd:gYear
    pub xsd_g_year: Sid,
    /// xsd:gYearMonth
    pub xsd_g_year_month: Sid,
    /// xsd:gMonth
    pub xsd_g_month: Sid,
    /// xsd:gDay
    pub xsd_g_day: Sid,
    /// xsd:gMonthDay
    pub xsd_g_month_day: Sid,
    /// xsd:duration
    pub xsd_duration: Sid,
    /// xsd:dayTimeDuration
    pub xsd_day_time_duration: Sid,
    /// xsd:yearMonthDuration
    pub xsd_year_month_duration: Sid,
    /// $id (reference type) - returned by DATATYPE() for IRIs
    pub id_type: Sid,
    /// fluree:embeddingVector (https://ns.flur.ee/db#embeddingVector)
    pub fluree_vector: Sid,
    /// rdf:JSON (@json datatype)
    pub rdf_json: Sid,
    /// rdf:langString (datatype of lang-tagged literals)
    pub rdf_lang_string: Sid,
    /// fluree:fullText (@fulltext datatype)
    pub fluree_full_text: Sid,
    /// geo:wktLiteral (http://www.opengis.net/ont/geosparql#wktLiteral)
    pub geo_wkt_literal: Sid,
}

impl Default for WellKnownDatatypes {
    fn default() -> Self {
        Self::new()
    }
}

impl WellKnownDatatypes {
    /// Create with standard Fluree namespace codes
    pub fn new() -> Self {
        Self {
            xsd_string: Sid::new(XSD, xsd_names::STRING),
            xsd_long: Sid::new(XSD, xsd_names::LONG),
            xsd_integer: Sid::new(XSD, xsd_names::INTEGER),
            xsd_int: Sid::new(XSD, xsd_names::INT),
            xsd_short: Sid::new(XSD, xsd_names::SHORT),
            xsd_byte: Sid::new(XSD, xsd_names::BYTE),
            xsd_double: Sid::new(XSD, xsd_names::DOUBLE),
            xsd_float: Sid::new(XSD, xsd_names::FLOAT),
            xsd_decimal: Sid::new(XSD, xsd_names::DECIMAL),
            xsd_boolean: Sid::new(XSD, xsd_names::BOOLEAN),
            xsd_datetime: Sid::new(XSD, xsd_names::DATE_TIME),
            xsd_date: Sid::new(XSD, xsd_names::DATE),
            xsd_time: Sid::new(XSD, xsd_names::TIME),
            xsd_g_year: Sid::new(XSD, xsd_names::G_YEAR),
            xsd_g_year_month: Sid::new(XSD, xsd_names::G_YEAR_MONTH),
            xsd_g_month: Sid::new(XSD, xsd_names::G_MONTH),
            xsd_g_day: Sid::new(XSD, xsd_names::G_DAY),
            xsd_g_month_day: Sid::new(XSD, xsd_names::G_MONTH_DAY),
            xsd_duration: Sid::new(XSD, xsd_names::DURATION),
            xsd_day_time_duration: Sid::new(XSD, xsd_names::DAY_TIME_DURATION),
            xsd_year_month_duration: Sid::new(XSD, xsd_names::YEAR_MONTH_DURATION),
            id_type: Sid::new(JSON_LD, "id"),
            fluree_vector: Sid::new(FLUREE_DB, "embeddingVector"),
            rdf_json: Sid::new(RDF, "JSON"),
            rdf_lang_string: Sid::new(RDF, "langString"),
            fluree_full_text: Sid::new(FLUREE_DB, "fullText"),
            geo_wkt_literal: Sid::new(OGC_GEO, geo_names::WKT_LITERAL),
        }
    }

    /// Check if a SID is in the integer family (xsd:integer, long, int, short, byte)
    #[inline]
    pub fn is_integer_family(&self, sid: &Sid) -> bool {
        *sid == self.xsd_integer
            || *sid == self.xsd_long
            || *sid == self.xsd_int
            || *sid == self.xsd_short
            || *sid == self.xsd_byte
    }

    /// Check if a SID is in the float family (xsd:double, float)
    #[inline]
    pub fn is_float_family(&self, sid: &Sid) -> bool {
        *sid == self.xsd_double || *sid == self.xsd_float
    }

    /// Check if two SIDs are equivalent for datatype matching
    ///
    /// Two datatypes are equivalent if:
    /// 1. They are exactly equal, OR
    /// 2. They are both in the integer family (xsd:integer ≈ xsd:int ≈ xsd:long ≈ xsd:short ≈ xsd:byte)
    /// 3. They are both in the float family (xsd:double ≈ xsd:float)
    ///
    /// This is a **fast SID-based check** (no string comparisons) for use in the scan hot path.
    #[inline]
    pub fn datatypes_equivalent(&self, a: &Sid, b: &Sid) -> bool {
        // Fast path: exact match
        if a == b {
            return true;
        }
        // Integer family equivalence
        if self.is_integer_family(a) && self.is_integer_family(b) {
            return true;
        }
        // Float family equivalence
        if self.is_float_family(a) && self.is_float_family(b) {
            return true;
        }
        false
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;
    use crate::binding::Binding;
    use crate::error::QueryError;
    use crate::var_registry::VarRegistry;
    use fluree_db_core::{LedgerSnapshot, QueryCancellation};

    /// F-AUD-3 site D: the per-binding estimate must never be below the true stack
    /// size of a `Binding` (the 64→88 fix). Deriving it from `size_of` makes the
    /// `>=` hold by construction; the equality canary documents the 88-byte size
    /// (binding.rs:14-17) and fails loudly if the enum grows so the estimate is
    /// re-examined for the heap it still omits.
    #[test]
    fn binding_est_bytes_is_at_least_binding_stack_size() {
        // Derived from the type, so it equals the stack size and can never silently
        // under-count it the way the previous hardcoded 64 did. The 88 canary
        // documents binding.rs:14-17 and fails loudly if the enum grows (prompting a
        // re-look at the heap the estimate still omits). The `>= size_of` invariant
        // itself is a compile-time `const _` assertion next to the constant.
        assert_eq!(BINDING_EST_BYTES, std::mem::size_of::<Binding>());
        assert_eq!(
            std::mem::size_of::<Binding>(),
            88,
            "binding.rs:14-17 documents size_of::<Binding>() == 88"
        );
    }

    /// F-AUD-3 site C: the ceiling divides the full budget and floors the divisor
    /// at 1, so `div == 1` (the default) is byte-for-byte the full budget.
    #[test]
    fn per_query_ceiling_divides_and_floors() {
        let full = 8usize << 30; // 8 GiB
        assert_eq!(
            per_query_memory_ceiling(full, 1),
            full,
            "div=1 → full budget"
        );
        assert_eq!(
            per_query_memory_ceiling(full, 4),
            2usize << 30,
            "div=4 → quarter"
        );
        assert_eq!(per_query_memory_ceiling(full, 0), full, "div=0 floors to 1");
    }

    /// F-AUD-3 site C: two concurrent queries pinned to a shared (divided) ceiling
    /// each trip at their divided budget — neither can consume the full budget the
    /// way today's undivided per-query counter allows (V2 §3 over-admission).
    #[test]
    fn shared_ceiling_trips_each_query_at_its_divided_budget() {
        let full = 8usize << 30;
        let ceiling = per_query_memory_ceiling(full, 2); // 4 GiB each
        assert_eq!(ceiling, 4usize << 30);

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        // Two independent queries, each pinned to the divided ceiling as the runner
        // attach point does under FLUREE_QUERY_BUDGET_SHARE_DIV=2.
        for _ in 0..2 {
            let cancel = QueryCancellation::new();
            cancel.set_memory_limit(ceiling);
            let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancel);
            // Recording just over the DIVIDED ceiling trips, though it is well under
            // the full 8 GiB budget an undivided query would compare against.
            ctx.record_alloc(ceiling + 1);
            match ctx.checkpoint() {
                Err(QueryError::MemoryBudgetExceeded {
                    used_bytes,
                    budget_bytes,
                }) => {
                    assert_eq!(
                        budget_bytes, ceiling,
                        "enforced ceiling is the divided budget"
                    );
                    assert_eq!(used_bytes, ceiling + 1);
                }
                other => {
                    panic!("expected MemoryBudgetExceeded at the divided ceiling, got {other:?}")
                }
            }
        }
    }
}

#[cfg(test)]
mod dataset_scope_tests {
    use super::*;
    use fluree_db_core::NoOverlay;

    const G1: &str = "http://example.org/g1";

    /// A listed user graph carries the binding its name has in this context
    /// and the id its name resolves to, whether the context reads terms
    /// through the snapshot's table or through one a write staged on it.
    #[test]
    fn a_listed_user_graph_binds_as_its_name_does() {
        const FRESH: &str = "http://fresh.example/";
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        snapshot
            .graph_registry
            .apply_delta([G1, "http://fresh.example/g2"]);
        let vars = VarRegistry::new();
        let sid_of = |binding: &crate::binding::Binding| match binding {
            crate::binding::Binding::Sid { sid, .. } => sid.clone(),
            other => panic!("a graph name on one ledger binds as a Sid, got {other:?}"),
        };
        let agrees = |ctx: &ExecutionContext<'_>| {
            let graphs = ctx.single_db_user_graphs();
            assert_eq!(graphs.len(), 2);
            for graph in &graphs {
                assert_eq!(
                    sid_of(&graph.binding),
                    sid_of(&ctx.iri_binding(&graph.iri)),
                    "{}",
                    graph.iri
                );
                assert_eq!(ctx.single_db_user_graph_id(&graph.iri), Some(graph.g_id));
            }
            graphs
        };

        let ctx = ExecutionContext::new(&snapshot, &vars);
        agrees(&ctx);

        let code = fluree_vocab::namespaces::USER_START + 7;
        let mut staged = snapshot.namespaces().clone();
        assert!(staged.insert(code, FRESH).unwrap());
        let staged = snapshot.with_uncommitted_namespaces(&staged).unwrap();
        let staged_ctx = ExecutionContext::new(&staged, &vars);
        let graphs = agrees(&staged_ctx);
        assert!(
            graphs
                .iter()
                .any(|graph| sid_of(&graph.binding) == Sid::new(code, "g2")),
            "a name in the staged namespace is encoded under it"
        );
    }

    /// A union default graph is scanned as a dataset but names graphs as a
    /// single ledger does: a named graph resolves through the ledger's
    /// registry, as with no dataset at all. A dataset the query named scopes
    /// the names to its own `FROM NAMED` instead.
    #[test]
    fn an_implicit_dataset_names_graphs_as_a_single_ledger_does() {
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        let g1 = snapshot.graph_registry.apply_delta([G1])[0].0;
        let vars = VarRegistry::new();
        let graph = |g_id| GraphRef::new(&snapshot, g_id, &NoOverlay, 0, Arc::from("test:main"));
        let implicit = DataSet::new()
            .implicit()
            .with_default_graph(graph(0))
            .with_default_graph(graph(g1));
        let named = DataSet::new()
            .with_default_graph(graph(0))
            .with_default_graph(graph(g1));

        let union = ExecutionContext::new(&snapshot, &vars).with_dataset(&implicit);
        assert!(union.dataset.is_some() && union.explicit_dataset().is_none());
        assert_eq!(union.single_db_user_graph_id(G1), Some(g1));
        assert_eq!(
            union.single_db_user_graph_iris(),
            vec![Arc::<str>::from(G1)]
        );

        let from = ExecutionContext::new(&snapshot, &vars).with_dataset(&named);
        assert!(from.explicit_dataset().is_some());
        assert_eq!(from.single_db_user_graph_id(G1), None);
        assert!(from.single_db_user_graph_iris().is_empty());
    }

    /// Only a member that may be a graph source's data is asked about as one:
    /// the default graph of a kind that leaves it open. Any other graph a
    /// caller loaded, whatever its kind, is read from its snapshot.
    #[test]
    fn only_a_default_graph_of_an_open_kind_may_be_mapped() {
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        let g1 = snapshot.graph_registry.apply_delta([G1])[0].0;
        let vars = VarRegistry::new();
        let graph = |g_id, kind| {
            GraphRef::new(&snapshot, g_id, &NoOverlay, 0, Arc::from("test:main")).with_kind(kind)
        };
        let dataset = DataSet::new()
            .with_named_graph("unclassified", graph(0, MemberKind::Unclassified))
            .with_named_graph("source", graph(0, MemberKind::GraphSource))
            .with_named_graph("unclassified-g1", graph(g1, MemberKind::Unclassified))
            .with_named_graph("source-g1", graph(g1, MemberKind::GraphSource))
            .with_named_graph("beside", graph(0, MemberKind::SourceSystemGraph))
            .with_named_graph("native", graph(0, MemberKind::Native));
        let ctx = ExecutionContext::new(&snapshot, &vars).with_dataset(&dataset);
        let native: Vec<bool> = [
            "unclassified",
            "source",
            "unclassified-g1",
            "source-g1",
            "beside",
            "native",
        ]
        .iter()
        .map(|name| ctx.graph_is_native(name))
        .collect();
        assert_eq!(native, [false, false, true, true, true, true]);
    }

    /// A path traverses every graph of a one-ledger default graph, and refuses
    /// one spanning ledgers, whose SIDs are not comparable.
    #[test]
    fn path_graphs_span_one_ledger_only() {
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        let g1 = snapshot.graph_registry.apply_delta([G1])[0].0;
        let vars = VarRegistry::new();
        let graph =
            |g_id, ledger: &str| GraphRef::new(&snapshot, g_id, &NoOverlay, 0, Arc::from(ledger));

        let one_ledger = DataSet::new()
            .with_default_graph(graph(0, "test:main"))
            .with_default_graph(graph(g1, "test:main"));
        let ctx = ExecutionContext::new(&snapshot, &vars).with_dataset(&one_ledger);
        let g_ids: Vec<GraphId> = ctx.path_graphs().unwrap().iter().map(|g| g.g_id).collect();
        assert_eq!(g_ids, vec![0, g1]);

        let two_ledgers = DataSet::new()
            .with_default_graph(graph(0, "test:main"))
            .with_default_graph(graph(0, "other:main"));
        let ctx = ExecutionContext::new(&snapshot, &vars).with_dataset(&two_ledgers);
        assert!(ctx.path_graphs().is_err());
    }
}

#[cfg(test)]
mod term_view_once_tests {
    use super::*;
    use crate::var_registry::VarRegistry;
    use fluree_db_core::dict_novelty::DictNovelty;
    use fluree_db_core::LedgerSnapshot;

    /// The decoder built once per context is the one a later call gets, until
    /// the store or dictionary novelty it read changes: then a call reads the
    /// new ones, and none at all once the store is gone.
    #[test]
    fn a_context_keeps_its_decoder_until_its_store_changes() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let store = Arc::new(BinaryIndexStore::empty());
        let first_novelty = Arc::new(DictNovelty::new_uninitialized());
        let mut ctx = ExecutionContext::new(&snapshot, &vars)
            .with_binary_store(Arc::clone(&store), 0)
            .with_dict_novelty(Arc::clone(&first_novelty));
        let built = |ctx: &ExecutionContext<'_>| {
            ctx.with_term_view(|terms| std::ptr::from_ref(terms) as usize)
        };
        let first = built(&ctx).expect("a decoder");
        assert_eq!(built(&ctx), Some(first), "built once");
        assert_eq!(
            ctx.term_view_once.0.get().map(|(key, _)| *key),
            Some(ctx.term_view_key())
        );

        // A dictionary novelty set after the decoder was built.
        ctx.terms = ctx
            .terms
            .clone()
            .with_dict_novelty(Arc::new(DictNovelty::new_uninitialized()));
        let key = ctx.term_view_key();
        assert_ne!(ctx.term_view_once.0.get().map(|(k, _)| *k), Some(key));
        assert!(
            ctx.with_term_view(|terms| {
                terms
                    .dict_novelty()
                    .zip(ctx.dict_novelty())
                    .is_some_and(|(read, set)| Arc::ptr_eq(read, set))
            })
            .expect("a decoder"),
            "reads the context's dictionary novelty"
        );

        // A store dropped after it was built (the range fallback does).
        ctx.drop_binary_store();
        assert!(built(&ctx).is_none(), "no store, no decoder");
    }
}

#[cfg(test)]
mod graph_scope_state_tests {
    use super::*;
    use crate::binary_range::BinaryRangeProvider;
    use crate::object_binding::ScopeCrossing;
    use fluree_db_novelty::Novelty;

    const SAME: &str = "http://example.org/same";
    const PINNED: &str = "http://example.org/pinned";
    const OTHER: &str = "http://example.org/other";

    /// `ledger` read through a store, dictionary novelty and runtime
    /// dictionaries of its own, as a load of it at one time is.
    fn loaded(ledger: &str) -> LedgerSnapshot {
        let mut snapshot = LedgerSnapshot::genesis(ledger);
        snapshot.range_provider = Some(Arc::new(BinaryRangeProvider::new(
            Arc::new(BinaryIndexStore::empty()),
            Arc::new(DictNovelty::new_genesis()),
            Arc::new(RuntimeSmallDicts::default()),
            snapshot.shared_namespaces(),
        )));
        snapshot
    }

    /// The scope reads `snapshot` with `overlay` at `to_t`, and the index a
    /// lane takes from it is the same graph's, at the same `t`.
    fn assert_reads(
        scope: &ExecutionContext<'_>,
        snapshot: &LedgerSnapshot,
        overlay: &dyn OverlayProvider,
        to_t: i64,
        what: &str,
    ) {
        let provider = binary_range_provider(snapshot).expect("provider");
        assert!(
            scope.terms.shares_ids_with_snapshot(snapshot),
            "{what}: ids"
        );
        assert!(
            std::ptr::addr_eq(scope.overlay(), overlay),
            "{what}: novelty"
        );
        assert_eq!(scope.to_t, to_t, "{what}: t");
        assert!(
            scope
                .runtime_small_dicts
                .is_some_and(|dicts| std::ptr::eq(dicts, provider.runtime_small_dicts().as_ref())),
            "{what}: runtime dictionaries"
        );
        let Some(IndexScope::One(member)) = scope.index_scope() else {
            panic!("{what}: one graph's index");
        };
        assert!(Arc::ptr_eq(member.store(), provider.store()), "{what}");
        assert!(std::ptr::addr_eq(member.overlay(), overlay), "{what}");
        assert_eq!(member.to_t(), to_t, "{what}");
    }

    /// A `GRAPH` scope takes the whole read state of the member it names, as
    /// the per-member context does, at any depth; a member read through what
    /// the context already reads leaves it, memos included, as it is.
    #[test]
    fn a_graph_scope_takes_its_members_read_state() {
        let (head, pinned) = (loaded("test:main"), loaded("test:main"));
        // A named graph's view has its own copy of the snapshot it selects from.
        let head_copy = head.clone();
        let (head_novelty, pinned_novelty) = (Novelty::new(2), Novelty::new(1));
        let vars = VarRegistry::new();
        let dataset = DataSet::new()
            .with_default_graph(GraphRef::new(&head, 0, &head_novelty, 2, "test:main"))
            .with_named_graph(
                SAME,
                GraphRef::new(&head_copy, 3, &head_novelty, 2, "test:main"),
            )
            .with_named_graph(
                PINNED,
                GraphRef::new(&pinned, 0, &pinned_novelty, 1, "test:main"),
            );
        let ctx =
            ExecutionContext::from_graph_db_ref(GraphDbRef::new(&head, 0, &head_novelty, 2), &vars)
                .with_dataset(&dataset);
        let memos = |a: &ExecutionContext<'_>, b: &ExecutionContext<'_>| {
            [
                Arc::ptr_eq(&a.const_sid_cache, &b.const_sid_cache),
                Arc::ptr_eq(&a.lang_tag_cache, &b.lang_tag_cache),
                Arc::ptr_eq(&a.subject_iri_cache, &b.subject_iri_cache),
                Arc::ptr_eq(&a.overlay_ops_cache, &b.overlay_ops_cache),
                Arc::ptr_eq(&a.translated_overlay_cache, &b.translated_overlay_cache),
            ]
        };

        let same = ctx.with_active_graph(Arc::from(SAME));
        assert_reads(&same, &head, &head_novelty, 2, "the same state");
        assert!(
            std::ptr::eq(same.active_snapshot, ctx.active_snapshot),
            "the context's snapshot stands for the member's copy of it"
        );
        assert_eq!(same.binary_g_id, 3);
        assert_eq!(memos(&same, &ctx), [true; 5], "its memos are kept");
        assert!(
            ctx.reads_query_store() && same.reads_query_store(),
            "the query's arenas and spatial providers index this store"
        );

        let scope = ctx.with_active_graph(Arc::from(PINNED));
        assert_reads(&scope, &pinned, &pinned_novelty, 1, "a pinned member");
        assert!(std::ptr::eq(scope.active_snapshot, &pinned));
        assert!(
            !scope.reads_query_store(),
            "the query's arenas and spatial providers index another store"
        );
        assert_eq!(
            memos(&scope, &ctx),
            [false; 5],
            "what the context resolved at its own `t` is not read at the member's"
        );
        assert_eq!(
            memos(&ctx.with_active_graph(Arc::from(PINNED)), &scope),
            [true; 5],
            "the scope derived again, as for the next parent row, keeps its memos"
        );
        assert_eq!(
            memos(&same.with_active_graph(Arc::from(PINNED)), &scope),
            [true; 5],
            "so does the scope derived from another context of the query"
        );
        let member = dataset.named_graph(PINNED).expect("member");
        let per_member = ctx.with_graph_ref(member);
        assert_reads(&per_member, &pinned, &pinned_novelty, 1, "per member");
        assert!(std::ptr::eq(per_member.active_snapshot, &pinned));

        let nested = scope.with_active_graph(Arc::from(SAME));
        assert_reads(&nested, &head, &head_novelty, 2, "nested in a pinned scope");
        let nested = same.with_active_graph(Arc::from(PINNED));
        assert_reads(
            &nested,
            &pinned,
            &pinned_novelty,
            1,
            "a pinned scope nested",
        );

        // A name that is no member keeps the context, which reads no graph.
        let absent = scope.with_active_graph(Arc::from(OTHER));
        assert!(absent.index_scope().is_none());
    }

    /// Ids cross between a context and a scope only where both read them in
    /// one store and dictionary novelty; otherwise they are decoded both ways.
    #[test]
    fn ids_do_not_cross_into_another_read_state() {
        let (head, pinned) = (loaded("test:main"), loaded("test:main"));
        let novelty = Novelty::new(2);
        let vars = VarRegistry::new();
        let dataset = DataSet::new()
            .with_default_graph(GraphRef::new(&head, 0, &novelty, 2, "test:main"))
            .with_named_graph(SAME, GraphRef::new(&head, 3, &novelty, 2, "test:main"))
            .with_named_graph(PINNED, GraphRef::new(&pinned, 0, &novelty, 1, "test:main"));
        let ctx =
            ExecutionContext::from_graph_db_ref(GraphDbRef::new(&head, 0, &novelty, 2), &vars)
                .with_dataset(&dataset);
        let id = || crate::binding::Binding::encoded_sid(7);
        // Over an empty store a decoder fails rather than passing the id on.
        let passes = |outer: &ExecutionContext<'_>, scope: &ExecutionContext<'_>| {
            let crossing = ScopeCrossing::between(outer, scope);
            (
                crossing.enter(&mut [id()]).is_ok(),
                crossing.leave(id()).is_ok(),
            )
        };
        let same = ctx.with_active_graph(Arc::from(SAME));
        let scope = ctx.with_active_graph(Arc::from(PINNED));
        assert_eq!(passes(&ctx, &same), (true, true));
        assert_eq!(passes(&ctx, &scope), (false, false));
        assert_eq!(
            passes(&scope, &scope.with_active_graph(Arc::from(SAME))),
            (false, false)
        );
    }

    /// In a dataset spanning ledgers a scope reads no index and stays in the
    /// primary's terms: its graphs are read through per-member contexts,
    /// whose rows carry their ledger.
    #[test]
    fn a_scope_in_a_dataset_spanning_ledgers_keeps_the_querys_terms() {
        let (head, other) = (loaded("test:main"), loaded("other:main"));
        let (novelty, other_novelty) = (Novelty::new(2), Novelty::new(1));
        let vars = VarRegistry::new();
        let dataset = DataSet::new()
            .with_default_graph(GraphRef::new(&head, 0, &novelty, 2, "test:main"))
            .with_named_graph(
                OTHER,
                GraphRef::new(&other, 0, &other_novelty, 1, "other:main"),
            );
        let ctx =
            ExecutionContext::from_graph_db_ref(GraphDbRef::new(&head, 0, &novelty, 2), &vars)
                .with_dataset(&dataset);
        let scope = ctx.with_active_graph(Arc::from(OTHER));
        assert!(std::ptr::eq(scope.active_snapshot, &head));
        assert!(!scope.has_binary_store() && scope.index_scope().is_none());
        let member = ctx.with_graph_ref(dataset.named_graph(OTHER).expect("member"));
        assert!(std::ptr::eq(member.active_snapshot, &other));
        assert_eq!(member.to_t, 1);
    }
}
