//! Core view types
//!
//! Defines `GraphDb`, `ReasoningModePrecedence`, and `DerivedFactsHandle`.

use std::sync::Arc;

use fluree_db_binary_index::{BinaryGraphView, BinaryIndexStore};
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::ids::GraphId;
use fluree_db_core::ledger_config::{LedgerConfig, ResolvedConfig};
use fluree_db_core::{GraphDbRef, LedgerSnapshot, NoOverlay, OverlayProvider, RuntimeSmallDicts};
use fluree_db_ledger::{HistoricalLedgerView, LedgerState};
use fluree_db_novelty::Novelty;
use fluree_db_policy::PolicyContext;
use fluree_db_query::ir::ReasoningModes;
use fluree_db_query::lookup::Attached;
use fluree_db_query::policy::QueryPolicyEnforcer;

/// OWL2-RL materialization budget resolved from ledger config
/// (`f:reasoningMaxFacts` / `f:reasoningMaxSeconds` in `f:reasoningDefaults`).
///
/// `force: true` means the reasoning setting group's override control denies
/// this request, so a query-supplied budget is replaced by these values
/// (including `None` values — the operator's "use system defaults" stands).
/// `force: false` means the config values fill in whatever the query left
/// unspecified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigReasoningBudget {
    /// `f:reasoningMaxFacts` — max derived facts before capping.
    pub max_facts: Option<u64>,
    /// `f:reasoningMaxSeconds` — max materialization wall-clock seconds.
    pub max_seconds: Option<u64>,
    /// `f:reasoningMaxMemoryMb` — max megabytes of derived facts.
    pub max_memory_mb: Option<u64>,
    /// Whether these values override a query-supplied budget.
    pub force: bool,
}

impl ConfigReasoningBudget {
    /// Merge this config budget into a query's reasoning modes.
    pub fn apply(&self, modes: &mut ReasoningModes) {
        if self.force {
            modes.max_facts = self.max_facts;
            modes.max_seconds = self.max_seconds;
            modes.max_memory_mb = self.max_memory_mb;
        } else {
            modes.max_facts = modes.max_facts.or(self.max_facts);
            modes.max_seconds = modes.max_seconds.or(self.max_seconds);
            modes.max_memory_mb = modes.max_memory_mb.or(self.max_memory_mb);
        }
    }
}

/// How a request's policy was applied to a view ([`GraphDb`]'s
/// `governance`), so it can be applied alike to another ledger the request
/// reads on the caller's behalf.
#[derive(Debug, Clone)]
pub(crate) enum ViewGovernance {
    /// The ledger's configured policy defaults, the request selecting no
    /// policy of its own (`Fluree::wrap_policy_defaults`).
    Defaults,
    /// The request's governance inputs (`Fluree::wrap_policy`), as given:
    /// each ledger merges them with its own config.
    Request(Arc<crate::GovernanceOptions>),
}

impl ViewGovernance {
    /// These inputs by content (SHA-256, over every field): two with one
    /// digest select the same policy on the same state of a ledger. The key
    /// of a decision about access, so no request may collide with another.
    pub(crate) fn digest(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let inputs = match self {
            Self::Defaults => serde_json::Value::Null,
            Self::Request(opts) => {
                let crate::GovernanceOptions {
                    identity,
                    policy_class,
                    policy,
                    policy_values,
                    server_identity,
                    default_allow,
                } = &**opts;
                let policy_values = policy_values
                    .as_ref()
                    .map(|values| values.iter().collect::<std::collections::BTreeMap<_, _>>());
                serde_json::json!([
                    identity,
                    policy_class,
                    policy,
                    policy_values,
                    server_identity,
                    default_allow
                ])
            }
        };
        Sha256::digest(inputs.to_string().as_bytes()).into()
    }
}

/// How wrapper-provided reasoning interacts with query-specified reasoning.
///
/// Controls the precedence when both the view wrapper and the query itself
/// specify reasoning modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReasoningModePrecedence {
    /// Use wrapper modes only if query doesn't specify reasoning.
    ///
    /// This is the default:
    /// the wrapper provides convenient defaults, but power users can
    /// override via query JSON.
    ///
    /// A query that brings an inline `ontology` replaces the wrapper's own:
    /// the two are not merged, whether the query names modes or runs the
    /// wrapper's. An application whose axioms must hold whatever a query
    /// brings configures them as the ledger's `f:schemaSource`, which a
    /// query's ontology layers on, or uses `Force`, which refuses one.
    #[default]
    DefaultUnlessQueryOverrides,

    /// Always use wrapper modes, ignoring the reasoning modes the query names
    /// (`"reasoning"`, `# PRAGMA reasoning:`, `"none"` included).
    ///
    /// Use this for server-policy enforcement where reasoning modes
    /// should not be overridable by clients.
    ///
    /// What a query brings besides modes (query-time `rules`, a `rulesFrom`,
    /// an inline `ontology`) is refused with a 400 rather than ignored:
    /// dropped, a query reading what they derive would come back as if they
    /// had derived nothing. Rules the wrapper's own modes carry run, and are
    /// not judged as the caller's (a view policy or `f:allowQueryTimeRules
    /// false` refuses only rules the query brings).
    ///
    /// A query's `reasoningTime` (`# PRAGMA reasoning-time:`) is refused
    /// too: it sets what `NOW()` and `TODAY()` return in the rules the
    /// wrapper runs, and so what they derive, which a caller that may not
    /// change the wrapper's reasoning may not change either. Under the
    /// default precedence it is carried to the wrapper's modes.
    ///
    /// When the ledger's config sets this (its `f:reasoningDefaults` under an
    /// `f:overrideControl` that does not allow the request), a query that
    /// names other modes is refused too, instead of ignored.
    Force,
}

/// A first-class, composable view of a ledger snapshot.
///
/// This is the "db value" you pass to queries. It owns all pieces needed
/// to execute queries without lifetime complexity.
///
/// # Type Parameters
///
/// - `S`: Storage backend (e.g., `FileStorage`, `MemoryStorage`)
///
/// # Composition
///
/// Views support wrapper composition via builder methods:
///
/// ```ignore
/// let view = GraphDb::from_ledger_state(&ledger)
///     .with_policy(policy)
///     .with_reasoning(ReasoningModes::owl2ql());
/// ```
///
/// Wrappers are order-independent; the same semantics apply regardless
/// of composition order.
///
/// # Clone Semantics
///
/// `GraphDb` is cheap to clone (all fields are `Arc`-wrapped or `Copy`).
/// Cloning a view creates a new handle to the same underlying data.
#[derive(Clone)]
pub struct GraphDb {
    // ========================================================================
    // Core components (required)
    // ========================================================================
    /// The indexed database snapshot.
    pub snapshot: Arc<LedgerSnapshot>,

    /// Overlay provider for uncommitted/derived flakes.
    ///
    /// This is typically the novelty layer, but may be composed with
    /// derived facts overlays for reasoning.
    pub overlay: Arc<dyn OverlayProvider>,

    /// As-of time for this view.
    ///
    /// Queries will only see flakes with `t <= self.t`.
    pub t: i64,

    /// Ledger ID (e.g., "mydb:main").
    pub ledger_id: Arc<str>,
    /// The bits of the ledger's instance
    /// ([`LedgerState::instance_bits`]), which tells a ledger from one
    /// dropped before it under the same name; `0` when unknown.
    pub(crate) instance_bits: u128,
    /// The commit whose state this view is, exactly: set for a branch's
    /// state at its head, `None` for a staged, historical or assembled
    /// view. A reasoning index answers only a view it names.
    pub(crate) commit_id: Option<fluree_db_core::ContentId>,
    /// The `t` of `commit_id`'s commit. [`Self::as_of`] and [`Self::over`]
    /// move `t` and keep `commit_id`, so a reader that wants the commit at
    /// this view's `t` checks that the two agree.
    pub(crate) commit_t: i64,
    /// The fence of the branch record the view was loaded from: which
    /// incarnation of the branch it reads.
    pub(crate) fence: Option<fluree_db_nameservice::Fence>,
    /// That record's erasure generation: which erasures the view reads
    /// with. An index built from the view presents it.
    pub(crate) erasure_generation: u64,

    /// Graph ID within the ledger (0 = default graph).
    ///
    /// This is used to select the correct graph when querying a ledger that
    /// contains multiple named graphs (e.g., `txn-meta` at g_id=1).
    ///
    /// Note: This is *not* the same thing as a SPARQL "named graph IRI" — it is
    /// the internal numeric graph selector used by the binary indexes.
    pub graph_id: GraphId,

    // ========================================================================
    // Novelty (for policy stats and time resolution)
    // ========================================================================
    /// The concrete novelty overlay, if available.
    ///
    /// This is kept separately from `overlay` because:
    /// 1. Policy stats (`f:onClass`) need the concrete `Novelty` type
    /// 2. Time resolution functions need novelty for overlay queries
    ///
    /// For views created from `LedgerState`, this is always `Some`.
    /// For views created from `HistoricalLedgerView`, this mirrors
    /// `view.overlay()`.
    pub(crate) novelty: Option<Arc<Novelty>>,

    // ========================================================================
    // Policy wrapper (optional)
    // ========================================================================
    /// Policy context for access control.
    policy: Option<Arc<PolicyContext>>,

    /// Policy enforcer for async `f:query` support.
    policy_enforcer: Option<Arc<QueryPolicyEnforcer>>,

    // ========================================================================
    // Reasoning wrapper (optional)
    // ========================================================================
    /// Default reasoning modes to apply to queries.
    reasoning: Option<ReasoningModes>,

    /// Precedence for reasoning mode resolution.
    reasoning_precedence: ReasoningModePrecedence,

    /// Whether `reasoning` came from the ledger's config
    /// (`f:reasoningDefaults`) rather than from the caller that built the
    /// view. With `Force` precedence it means the config decides this
    /// request's reasoning, so a query that asks for other reasoning is
    /// refused rather than overridden (see
    /// [`Self::config_forces_reasoning`]). A caller's own `Force` wrapper
    /// keeps its documented behavior: the query's modes are ignored.
    reasoning_from_config: bool,

    /// OWL2-RL materialization budget from ledger config
    /// (`f:reasoningMaxFacts` / `f:reasoningMaxSeconds`).
    ///
    /// Kept separate from `reasoning` because the budget applies whether the
    /// reasoning *modes* come from config or from the query: a query that
    /// overrides modes still runs under the configured budget unless override
    /// control permits it to bring its own.
    config_reasoning_budget: Option<ConfigReasoningBudget>,

    // ========================================================================
    // Binary index store (optional)
    // ========================================================================
    /// Binary columnar index store for `BinaryScanOperator`.
    ///
    /// When set, `BinaryScanOperator` uses this for direct columnar scans.
    pub(crate) binary_store: Option<Arc<BinaryIndexStore>>,

    /// Dictionary novelty layer for binary scan subject/string lookups.
    pub(crate) dict_novelty: Option<Arc<DictNovelty>>,

    /// Ledger-scoped runtime IDs for predicates and datatypes.
    pub(crate) runtime_small_dicts: Option<Arc<RuntimeSmallDicts>>,

    /// Default JSON-LD context for queries that don't provide their own.
    ///
    /// Populated from turtle `@prefix` declarations captured during import.
    /// When a query has no `@context`, this is injected automatically.
    pub default_context: Option<serde_json::Value>,

    // ========================================================================
    // Ledger config (optional, from config graph g_id=2)
    // ========================================================================
    /// Full ledger config, shared across all views of the same ledger.
    pub(crate) ledger_config: Option<Arc<LedgerConfig>>,

    /// Effective config for this view's graph (ledger-wide merged with per-graph override).
    ///
    /// Carried on `GraphDb` so downstream callers can apply identity gating
    /// at request time without re-reading the config graph.
    pub(crate) resolved_config: Option<ResolvedConfig>,
    /// Successful resolution found no config; distinct from not yet resolved.
    pub(crate) config_absent: bool,
    /// This view's own union default graph switch, ahead of the ledger's
    /// `f:unionDefaultGraph` and behind the query's; see
    /// [`Self::with_union_default_graph`].
    pub(crate) union_default_graph: Option<bool>,

    // ========================================================================
    // Datalog config (from config graph, applied at query boundary)
    // ========================================================================
    /// Whether datalog reasoning is enabled (from config). Default: `true`.
    pub(crate) datalog_enabled: bool,
    /// Whether query-time rule injection is allowed (from config). Default: `true`.
    pub(crate) query_time_rules_allowed: bool,
    /// Whether the query can override datalog config settings. Default: `true`.
    pub(crate) datalog_override_allowed: bool,
    /// Pre-resolved graph id from `f:rulesSource.graphSelector` on
    /// the local ledger. When `Some(g)`, the datalog rule extractor
    /// scans graph `g` for `f:rule` flakes instead of the default
    /// graph. `None` keeps the legacy behaviour (rules read from
    /// the same graph as the query, defaulting to `g_id=0`).
    /// Cross-ledger rules surface separately on `rules_source_iri`.
    pub(crate) rules_source_g_id: Option<fluree_db_core::GraphId>,

    /// Per-request governance-context capture carried across
    /// cross-ledger entry points within the same logical request.
    ///
    /// `wrap_policy` and `query` are separate Rust API calls but
    /// model a single HTTP request; if both touch the same model
    /// ledger M, they must observe the same head of M.
    /// Carrying this map on the view lets `wrap_policy` capture
    /// M's head and the subsequent `query` reuse that capture
    /// when building its own `ResolveCtx`.
    ///
    /// Empty by default. Cloned via `Arc` so policy-wrap doesn't
    /// inflate the cached `GraphDb` cost.
    pub(crate) cross_ledger_resolved_heads:
        Arc<std::collections::HashMap<fluree_db_core::LedgerId, crate::cross_ledger::ModelHead>>,

    /// The model heads a local policy's class hierarchy was read at, when its
    /// schema source is in another ledger. Read with
    /// `cross_ledger_resolved_heads` (see [`Self::model_heads`]), and kept
    /// apart because these do not decide a cached result: see
    /// [`Self::hash_for_result_cache`]. `None` for every other view.
    pub(crate) policy_schema_heads: Option<Arc<crate::cross_ledger::ModelHeads>>,

    /// How the request's policy was applied to this view, when it was: the
    /// ledger's configured defaults (`Fluree::wrap_policy_defaults`) or the
    /// request's governance inputs (`Fluree::wrap_policy`). A query that
    /// reads another ledger on the caller's behalf (a `rulesFrom`) applies
    /// the same to that ledger. `None` for a view no policy was applied to.
    pub(crate) governance: Option<ViewGovernance>,

    // ========================================================================
    // Graph source context (optional — set when view is created from a graph source)
    // ========================================================================
    /// The ledger whose policy this graph source is read under, at the version
    /// this view reads it, when the source has none of its own.
    pub(crate) rules_ledger: Option<crate::view::ModelVersion>,
    /// That ledger under the policy it gave this view.
    pub(crate) rules_view: Option<Arc<GraphDb>>,
    /// When set, this view was created from a graph source (e.g., Iceberg/R2RML)
    /// rather than a real ledger. Query patterns should be auto-wrapped in
    /// `GRAPH <gs_id> { ... }` so the R2RML provider handles them.
    pub(crate) graph_source_id: Option<Arc<str>>,
    /// The table state a time-specified graph-source view reads
    /// (`alias@time:` / `@recorded:` / `@snapshot:`). Pushed into the R2RML
    /// provider before execution; `None` reads the source's current state.
    pub(crate) graph_source_time: Option<fluree_db_query::r2rml::SourceTime>,
    /// The snapshot is a graph source's empty genesis. Set together with
    /// `graph_source_id`, and kept when a system graph is selected (which
    /// drops `graph_source_id`), because the view's own id still names the
    /// graph source: see [`Self::member_kind`].
    pub(crate) over_graph_source: bool,
    /// A view of an earlier point than its ledger's head: built from a
    /// historical snapshot, or moved back with [`Self::as_of`]. Retention
    /// checks such reads; a head view is current state.
    pub(crate) historical: bool,
    /// Read what the graph stores of a live property, whatever is attached to it.
    pub(crate) stored_only: bool,
}

impl std::fmt::Debug for GraphDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphDb")
            .field("ledger_id", &self.ledger_id)
            .field("graph_id", &self.graph_id)
            .field("t", &self.t)
            .field("db_t", &self.snapshot.t)
            .field("has_novelty", &self.novelty.is_some())
            .field("has_policy", &self.policy.is_some())
            .field("has_reasoning", &self.reasoning.is_some())
            .field("reasoning_precedence", &self.reasoning_precedence)
            .field("has_config", &self.ledger_config.is_some())
            .finish()
    }
}

// ============================================================================
// Constructors
// ============================================================================

/// The fence of `state`'s branch record, when that record is the branch's
/// own: a state built from another branch (a rebase replays onto its
/// source's) carries the other branch's record.
fn own_basis(state: &LedgerState) -> fluree_db_nameservice::WriteBasis {
    state
        .ns_record
        .as_ref()
        .filter(|record| record.ledger_id.as_str() == state.ledger_id())
        .map(fluree_db_nameservice::NsRecord::write_basis)
        .unwrap_or_default()
}

impl GraphDb {
    /// Create a base view from components.
    ///
    /// This is the low-level constructor. Prefer `from_ledger_state` or
    /// `from_historical` for most use cases.
    ///
    /// # Arguments
    ///
    /// * `snapshot` - The indexed database snapshot
    /// * `overlay` - Overlay provider for uncommitted flakes
    /// * `novelty` - Optional concrete novelty (for policy stats)
    /// * `t` - As-of time for the view
    /// * `ledger_id` - Ledger ID (e.g., "mydb:main")
    pub fn new(
        snapshot: Arc<LedgerSnapshot>,
        overlay: Arc<dyn OverlayProvider>,
        novelty: Option<Arc<Novelty>>,
        t: i64,
        ledger_id: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            snapshot,
            overlay,
            novelty,
            t,
            ledger_id: ledger_id.into(),
            instance_bits: 0,
            commit_id: None,
            commit_t: 0,
            fence: None,
            erasure_generation: 0,
            graph_id: 0,
            policy: None,
            policy_enforcer: None,
            reasoning: None,
            reasoning_precedence: ReasoningModePrecedence::default(),
            reasoning_from_config: false,
            config_reasoning_budget: None,
            binary_store: None,
            dict_novelty: None,
            runtime_small_dicts: None,
            default_context: None,
            ledger_config: None,
            resolved_config: None,
            config_absent: false,
            union_default_graph: None,
            datalog_enabled: true,
            query_time_rules_allowed: true,
            datalog_override_allowed: true,
            rules_source_g_id: None,
            cross_ledger_resolved_heads: Arc::new(std::collections::HashMap::new()),
            policy_schema_heads: None,
            rules_ledger: None,
            rules_view: None,
            governance: None,
            graph_source_id: None,
            graph_source_time: None,
            over_graph_source: false,
            historical: false,
            stored_only: false,
        }
    }

    /// Create a view from a `LedgerState` (head snapshot with novelty).
    ///
    /// This is the most common constructor for querying current ledger state.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let ledger = fluree.ledger("mydb:main").await?;
    /// let view = GraphDb::from_ledger_state(&ledger);
    /// ```
    pub fn from_ledger_state(ledger: &LedgerState) -> Self {
        let novelty = ledger.novelty.clone();
        let mut gdb = Self::new(
            // `ledger.snapshot` is already `Arc<LedgerSnapshot>`; share it
            // (refcount bump) rather than deep-cloning the snapshot.
            Arc::clone(&ledger.snapshot),
            novelty.clone() as Arc<dyn OverlayProvider>,
            Some(novelty),
            ledger.t(),
            ledger.ledger_id(),
        );
        gdb.instance_bits = ledger.instance_bits();
        gdb.commit_id = ledger.head_commit_id.clone();
        gdb.commit_t = ledger.t();
        let basis = own_basis(ledger);
        gdb.fence = basis.fence;
        gdb.erasure_generation = basis.erasure_generation;
        gdb.dict_novelty = Some(ledger.dict_novelty.clone());
        gdb.runtime_small_dicts = Some(ledger.runtime_small_dicts.clone());
        // Extract binary_store from LedgerState's TypeErasedStore
        gdb.binary_store = ledger
            .binary_store
            .as_ref()
            .and_then(|te| Arc::clone(&te.0).downcast::<BinaryIndexStore>().ok());
        gdb
    }

    /// Create a view from a `HistoricalLedgerView` (time-travel snapshot).
    ///
    /// Use this for querying ledger state at a specific point in time.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let historical = fluree.ledger_view_at("mydb:main", 50).await?;
    /// let view = GraphDb::from_historical(&historical);
    /// ```
    pub fn from_historical(view: &HistoricalLedgerView) -> Self {
        let has_overlay = view.overlay().is_some();
        tracing::trace!(to_t = view.to_t(), has_overlay, "GraphDb::from_historical");
        let (overlay, novelty): (Arc<dyn OverlayProvider>, Option<Arc<Novelty>>) =
            match view.overlay() {
                Some(nov) => (nov.clone() as Arc<dyn OverlayProvider>, Some(nov.clone())),
                None => (Arc::new(NoOverlay) as Arc<dyn OverlayProvider>, None),
            };

        let mut gdb = Self::new(
            Arc::new(view.snapshot.clone()),
            overlay,
            novelty,
            view.to_t(),
            view.snapshot.ledger_id.as_str(),
        );
        gdb.instance_bits = view.instance_bits();
        gdb.fence = view.fence();
        gdb.erasure_generation = view.erasure_generation();
        gdb.runtime_small_dicts = view.runtime_small_dicts().cloned();
        gdb.historical = true;
        gdb
    }
}

impl GraphDb {
    /// Create a view from a [`Staged`](crate::tx_builder::Staged) transaction
    /// that includes the staged (uncommitted) changes.
    ///
    /// The returned view merges base novelty with staged flakes, so queries
    /// against it will see the effect of the staged transaction.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let staged = fluree.stage_owned(ledger).insert(&data).stage().await?;
    /// let preview = GraphDb::from_staged(&staged)?;
    /// let result = preview.query(&fluree).jsonld(&q).execute().await?;
    /// ```
    pub fn from_staged(
        staged: &crate::tx_builder::Staged,
    ) -> std::result::Result<Self, crate::ApiError> {
        let base = staged.view.base();
        let staged_t = base.t() + 1;

        // Apply the staged transaction's envelope deltas (namespace codes +
        // graph IRIs) to the snapshot clone BEFORE building the reverse graph
        // or merging staged flakes. This ensures:
        //  1. build_reverse_graph() can encode IRIs for new named graphs
        //  2. decode_sid() works for SIDs with newly-allocated namespace codes
        // Without this, multi-ledger dataset queries would fail to convert
        // these SIDs to IriMatch, and flake routing for new named graphs
        // would be incomplete.
        let mut snapshot = base.snapshot.clone();
        let has_deltas = staged.ns_registry.has_delta() || !staged.graph_delta.is_empty();
        if has_deltas {
            // Copy-on-write: staging mutates the snapshot to register new
            // namespace/graph codes for preview queries.
            Arc::make_mut(&mut snapshot)
                .apply_envelope_deltas(
                    staged.ns_registry.delta(),
                    staged.graph_delta.values().map(std::string::String::as_str),
                )
                .map_err(|e| crate::ApiError::internal(e.to_string()))?;
        }

        // The binary lane resolves overlay flakes through the persisted
        // dictionary plus `DictNovelty`, both committed-state artefacts: the
        // subjects and strings this transaction introduces are in neither.
        // Read through a view-local extension of the base dictionaries, as
        // SHACL and post-state policy do, so a preview neither fails to
        // translate its own flakes nor re-walks the whole novelty per scan.
        let staged_flakes = staged.view.staged_flakes();
        let (dict_novelty, runtime_small_dicts) =
            match fluree_db_transact::staged_dicts(base, staged_flakes)? {
                Some(dicts) => {
                    let provider = dicts.provider(snapshot.shared_namespaces());
                    Arc::make_mut(&mut snapshot).range_provider = Some(provider);
                    (dicts.dict_novelty, dicts.runtime_small_dicts)
                }
                None => {
                    let mut runtime_small_dicts = (*base.runtime_small_dicts).clone();
                    runtime_small_dicts.populate_from_flakes(staged_flakes);
                    (
                        Arc::clone(&base.dict_novelty),
                        Arc::new(runtime_small_dicts),
                    )
                }
            };

        // Clone base novelty and merge staged flakes into it so queries see
        // both committed and staged data.
        let mut combined = (*base.novelty).clone();
        if !staged_flakes.is_empty() {
            let reverse_graph = snapshot
                .build_reverse_graph()
                .map_err(|e| crate::ApiError::internal(e.to_string()))?;
            combined
                .apply_commit(staged_flakes.to_vec(), staged_t, &reverse_graph)
                .map_err(|e| {
                    crate::ApiError::internal(format!(
                        "Failed to merge staged flakes into novelty: {e}"
                    ))
                })?;
        }

        let combined = Arc::new(combined);

        let mut gdb = Self::new(
            snapshot,
            combined.clone() as Arc<dyn OverlayProvider>,
            Some(combined),
            staged_t,
            base.ledger_id(),
        );
        gdb.instance_bits = base.instance_bits();
        let basis = own_basis(base);
        gdb.fence = basis.fence;
        gdb.erasure_generation = basis.erasure_generation;
        gdb.dict_novelty = Some(dict_novelty);
        gdb.runtime_small_dicts = Some(runtime_small_dicts);
        // Carry binary store from the base ledger state
        gdb.binary_store = base
            .binary_store
            .as_ref()
            .and_then(|te| Arc::clone(&te.0).downcast::<BinaryIndexStore>().ok());
        Ok(gdb)
    }

    /// Create a view from the **base** (pre-transaction) state of a
    /// [`Staged`](crate::tx_builder::Staged) transaction.
    ///
    /// Unlike [`from_staged`](Self::from_staged), this does **not** include
    /// the staged changes — useful for comparison queries.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let staged = fluree.stage_owned(ledger).insert(&data).stage().await?;
    /// let before = GraphDb::from_staged_base(&staged);
    /// let after  = GraphDb::from_staged(&staged);
    /// ```
    pub fn from_staged_base(staged: &crate::tx_builder::Staged) -> Self {
        let base = staged.view.base();
        let novelty = base.novelty.clone();
        let mut gdb = Self::new(
            Arc::clone(&base.snapshot),
            novelty.clone() as Arc<dyn OverlayProvider>,
            Some(novelty),
            base.t(),
            base.ledger_id(),
        );
        gdb.instance_bits = base.instance_bits();
        let basis = own_basis(base);
        gdb.fence = basis.fence;
        gdb.erasure_generation = basis.erasure_generation;
        gdb.runtime_small_dicts = Some(base.runtime_small_dicts.clone());
        // Carry binary store from the base ledger state
        gdb.binary_store = base
            .binary_store
            .as_ref()
            .and_then(|te| Arc::clone(&te.0).downcast::<BinaryIndexStore>().ok());
        gdb
    }
}

// ============================================================================
// Time Travel
// ============================================================================

impl GraphDb {
    /// Adjust the view's as-of time.
    ///
    /// **Important**: This only adjusts the `t` filter; it doesn't reload
    /// the underlying index. For proper historical queries with index pruning,
    /// construct the view from `HistoricalLedgerView` instead.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Filter to only see flakes at t <= 50
    /// let view = view.as_of(50);
    /// ```
    pub fn as_of(mut self, t: i64) -> Self {
        if self.t != t {
            self.clear_config_resolution();
        }
        let is_earlier = t < self.t;
        self.t = t;
        if is_earlier {
            self.historical = true;
            // An API answers for now.
            self = self.reading_stored();
        }
        self
    }
}

// ============================================================================
// Graph selection
// ============================================================================

impl GraphDb {
    /// Select a graph ID within this ledger view.
    ///
    /// This does **not** reload the underlying ledger; it only adjusts the
    /// internal graph selector used by binary scans. Callers that rely on
    /// `range_with_overlay()` must ensure the underlying `LedgerSnapshot.range_provider`
    /// is scoped appropriately for the chosen graph.
    pub fn with_graph_id(mut self, graph_id: GraphId) -> Self {
        if self.graph_id != graph_id {
            self.clear_config_resolution();
            // Only the default graph routes to a virtual source's provider.
            // Its system graphs read the empty genesis snapshot; dropping the
            // model config must also drop the virtual-data routing tag.
            if graph_id != fluree_db_core::DEFAULT_GRAPH_ID {
                self.graph_source_id = None;
                self.graph_source_time = None;
                self.rules_ledger = None;
                self.rules_view = None;
            }
        }
        self.graph_id = graph_id;
        self
    }
}

// ============================================================================
// GraphDbRef Bridge
// ============================================================================

impl GraphDb {
    /// The commit that produced this view's `t`, which a tracked reasoning
    /// run reports as the data it read
    /// ([`ReasoningTally::data`](fluree_db_core::ReasoningTally::data)).
    ///
    /// At the ledger's head the loaded state already knows it. Otherwise one
    /// POST-index lookup on the txn-meta graph resolves it; `None` when that
    /// is ambiguous (a rebased ledger can hold two commits at one `t`) or
    /// fails, rather than a guess. Costs a read off the head, so only a
    /// tracked request whose query materialized calls it.
    pub(crate) async fn commit_id_at_t(&self) -> Option<fluree_db_core::ContentId> {
        if let Some(commit_id) = self.commit_id.as_ref().filter(|_| self.commit_t == self.t) {
            return Some(commit_id.clone());
        }
        if self.over_graph_source || self.graph_source_id.is_some() {
            return None;
        }
        match crate::ledger_view::resolve_t_to_commit_id(
            &self.snapshot,
            &*self.overlay,
            self.t,
            self.t,
        )
        .await
        {
            Ok(commit_id) => Some(commit_id),
            Err(e) => {
                tracing::debug!(t = self.t, error = %e, "no commit named for the reasoning tally");
                None
            }
        }
    }

    /// Create a `GraphDbRef` bundling snapshot, graph id, overlay, and time.
    pub fn as_graph_db_ref(&self) -> GraphDbRef<'_> {
        let db = GraphDbRef::new(&self.snapshot, self.graph_id, &*self.overlay, self.t);
        if let Some(runtime_small_dicts) = self.runtime_small_dicts.as_deref() {
            db.with_runtime_small_dicts(runtime_small_dicts)
        } else {
            db
        }
    }
}

// ============================================================================
// Read state
// ============================================================================

/// The state a single-graph query read, kept on its result so a crawl
/// renders from that state under the policy that judged the rows, whichever
/// view the result is formatted with.
///
/// It holds the handles of a [`GraphDb`] that reading takes and none of its
/// configuration, so carrying it costs a result a few reference counts: every
/// query pays for it.
#[derive(Clone)]
pub struct ReadView {
    /// The snapshot the query read: a served generation's, or the view's.
    pub snapshot: Arc<LedgerSnapshot>,
    /// The overlay the query read, with any derived facts merged over it.
    pub overlay: Arc<dyn OverlayProvider>,
    pub t: i64,
    pub graph_id: GraphId,
    novelty: Option<Arc<Novelty>>,
    policy: Option<Arc<PolicyContext>>,
    policy_enforcer: Option<Arc<QueryPolicyEnforcer>>,
    binary_store: Option<Arc<BinaryIndexStore>>,
    dict_novelty: Option<Arc<DictNovelty>>,
    runtime_small_dicts: Option<Arc<RuntimeSmallDicts>>,
    live: Option<Arc<super::LiveNodes>>,
}

impl ReadView {
    /// What a query on `db` read, `with` what it read besides.
    pub(crate) fn read(db: &GraphDb, with: super::ReadWith) -> Self {
        let view = match with.derived {
            Some(overlay) => Self::of(&db.reasoned(overlay)),
            None => Self::of(db),
        };
        view.with_live(with.live)
    }

    /// This state with the live values the query selects of the nodes it returns.
    pub(crate) fn with_live(mut self, live: Option<Arc<super::LiveNodes>>) -> Self {
        self.live = live;
        self
    }

    pub(crate) fn live(&self) -> Option<&super::LiveNodes> {
        self.live.as_deref()
    }

    /// What a query that read `db` as it stands read.
    pub(crate) fn of(db: &GraphDb) -> Self {
        Self {
            snapshot: Arc::clone(&db.snapshot),
            overlay: Arc::clone(&db.overlay),
            t: db.t,
            graph_id: db.graph_id,
            novelty: db.novelty.clone(),
            policy: db.policy.clone(),
            policy_enforcer: db.policy_enforcer.clone(),
            binary_store: db.binary_store.clone(),
            dict_novelty: db.dict_novelty.clone(),
            runtime_small_dicts: db.runtime_small_dicts.clone(),
            live: None,
        }
    }

    /// This state read through `overlay` instead.
    pub(crate) fn reading(mut self, overlay: Arc<dyn OverlayProvider>) -> Self {
        self.overlay = overlay;
        self
    }

    /// A `GraphDbRef` over this state, as [`GraphDb::as_graph_db_ref`].
    pub fn as_graph_db_ref(&self) -> GraphDbRef<'_> {
        let db = GraphDbRef::new(&self.snapshot, self.graph_id, &*self.overlay, self.t);
        match self.runtime_small_dicts.as_deref() {
            Some(dicts) => db.with_runtime_small_dicts(dicts),
            None => db,
        }
    }

    /// The policy that judged the query's rows, if it ran under one.
    pub fn policy(&self) -> Option<&PolicyContext> {
        self.policy.as_deref()
    }

    /// As [`GraphDb::binary_graph`].
    pub(crate) fn binary_graph(&self) -> Option<BinaryGraphView> {
        binary_graph(
            self.binary_store.as_ref(),
            self.graph_id,
            self.dict_novelty.as_ref(),
            &self.snapshot,
        )
    }

    /// Whether `view` reads this state under this policy, so that formatting
    /// with `view` is formatting with this.
    pub(crate) fn is(&self, view: &GraphDb) -> bool {
        fn same<T: ?Sized>(a: &Arc<T>, b: &Arc<T>) -> bool {
            std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
        }
        same(&self.snapshot, &view.snapshot)
            && same(&self.overlay, &view.overlay)
            && self.t == view.t
            && self.graph_id == view.graph_id
            && match (&self.policy, &view.policy) {
                (None, None) => true,
                (Some(a), Some(b)) => same(a, b),
                _ => false,
            }
    }

    /// `base` reading this state: its configuration over these handles.
    pub(crate) fn over(&self, base: &GraphDb) -> GraphDb {
        let mut view = base.clone();
        view.snapshot = Arc::clone(&self.snapshot);
        view.overlay = Arc::clone(&self.overlay);
        view.t = self.t;
        view.graph_id = self.graph_id;
        view.novelty = self.novelty.clone();
        view.policy = self.policy.clone();
        view.policy_enforcer = self.policy_enforcer.clone();
        view.binary_store = self.binary_store.clone();
        view.dict_novelty = self.dict_novelty.clone();
        view.runtime_small_dicts = self.runtime_small_dicts.clone();
        view
    }
}

fn binary_graph(
    store: Option<&Arc<BinaryIndexStore>>,
    graph_id: GraphId,
    dict_novelty: Option<&Arc<DictNovelty>>,
    snapshot: &LedgerSnapshot,
) -> Option<BinaryGraphView> {
    store.map(|store| {
        // `shared_namespaces()` is a refcount bump on the snapshot's already-Arc
        // namespace table; `namespaces().clone()` would deep-copy the whole map
        // on every query (a dominant per-query cost on large ledgers).
        BinaryGraphView::with_novelty(Arc::clone(store), graph_id, dict_novelty.cloned())
            .with_namespaces(snapshot.shared_namespaces())
    })
}

// ============================================================================
// Binary Store
// ============================================================================

impl GraphDb {
    /// Attach a binary index store for `BinaryScanOperator`.
    pub fn with_binary_store(mut self, store: Arc<BinaryIndexStore>) -> Self {
        self.binary_store = Some(store);
        self
    }

    /// Get the binary index store (if any).
    pub fn binary_store(&self) -> Option<&Arc<BinaryIndexStore>> {
        self.binary_store.as_ref()
    }

    /// Build a `BinaryGraphView` combining the binary store with the view's graph ID.
    ///
    /// Returns `None` if no binary store is attached. The view carries
    /// `dict_novelty` so encoded IDs allocated after the index snapshot
    /// (novelty-only subjects/strings) resolve via watermark routing instead
    /// of failing against the persisted forward packs.
    pub fn binary_graph(&self) -> Option<BinaryGraphView> {
        binary_graph(
            self.binary_store.as_ref(),
            self.graph_id,
            self.dict_novelty.as_ref(),
            &self.snapshot,
        )
    }
}

// ============================================================================
// Ledger Config
// ============================================================================

impl GraphDb {
    /// Attach a ledger config (shared across views of the same ledger).
    pub(crate) fn with_ledger_config(mut self, config: Arc<LedgerConfig>) -> Self {
        self.ledger_config = Some(config);
        self
    }

    /// Attach a resolved config (effective for this view's graph).
    pub(crate) fn with_resolved_config(mut self, config: ResolvedConfig) -> Self {
        self.resolved_config = Some(config);
        self
    }

    fn clear_config_resolution(&mut self) {
        self.config_absent = false;
        self.resolved_config = None;
        self.ledger_config = None;
        self.rules_source_g_id = None;
    }

    pub(crate) fn config_is_resolved(&self) -> bool {
        self.config_absent || self.resolved_config.is_some()
    }

    /// Set whether a query on this view reads its default graph as the union
    /// of the ledger's default graph and its named graphs, whatever the
    /// ledger's `f:unionDefaultGraph` says. A query's own switch still wins.
    ///
    /// A write-branch probe sets it off: it must see what the write will
    /// stage against, and writes go to the default graph alone.
    pub(crate) fn with_union_default_graph(mut self, on: bool) -> Self {
        self.union_default_graph = Some(on);
        self
    }

    /// Get the full ledger config (if any).
    pub fn ledger_config(&self) -> Option<&LedgerConfig> {
        self.ledger_config.as_deref()
    }

    /// Get the resolved config for this view's graph (if any).
    pub fn resolved_config(&self) -> Option<&ResolvedConfig> {
        self.resolved_config.as_ref()
    }
}

// ============================================================================
// Datalog Config
// ============================================================================

impl GraphDb {
    /// Set whether datalog reasoning is enabled for queries on this view.
    pub fn with_datalog_enabled(mut self, enabled: bool) -> Self {
        self.datalog_enabled = enabled;
        self
    }

    /// Set whether query-time rule injection is allowed for this view.
    pub fn with_query_time_rules_allowed(mut self, allowed: bool) -> Self {
        self.query_time_rules_allowed = allowed;
        self
    }

    /// Set whether queries can override datalog config settings.
    pub fn with_datalog_override_allowed(mut self, allowed: bool) -> Self {
        self.datalog_override_allowed = allowed;
        self
    }

    /// Check if datalog reasoning is enabled (from config).
    pub fn datalog_enabled(&self) -> bool {
        self.datalog_enabled
    }

    /// Check if query-time rule injection is allowed (from config).
    pub fn query_time_rules_allowed(&self) -> bool {
        self.query_time_rules_allowed
    }

    /// Check if queries can override datalog config settings.
    pub fn datalog_override_allowed(&self) -> bool {
        self.datalog_override_allowed
    }

    /// Set the local graph id that the datalog rule extractor should
    /// scan for `f:rule` flakes (resolved from `f:rulesSource`).
    pub fn with_rules_source_g_id(mut self, g_id: Option<fluree_db_core::GraphId>) -> Self {
        self.rules_source_g_id = g_id;
        self
    }

    /// Get the local graph id that the datalog rule extractor should
    /// scan. `None` keeps the legacy behaviour (rules read from the
    /// query graph).
    pub fn rules_source_g_id(&self) -> Option<fluree_db_core::GraphId> {
        self.rules_source_g_id
    }

    /// Replace the carried governance-context capture (per-ledger
    /// model heads seen so far in this logical request).
    pub fn with_cross_ledger_resolved_heads(
        mut self,
        heads: Arc<
            std::collections::HashMap<fluree_db_core::LedgerId, crate::cross_ledger::ModelHead>,
        >,
    ) -> Self {
        self.cross_ledger_resolved_heads = heads;
        self
    }

    /// Read the carried governance-context capture.
    pub fn cross_ledger_resolved_heads(
        &self,
    ) -> &Arc<std::collections::HashMap<fluree_db_core::LedgerId, crate::cross_ledger::ModelHead>>
    {
        &self.cross_ledger_resolved_heads
    }

    /// Every model head this request has captured, for a later stage of it to
    /// read each model at.
    pub(crate) fn model_heads(&self) -> crate::cross_ledger::ModelHeads {
        let mut heads = (*self.cross_ledger_resolved_heads).clone();
        for (model, head) in self.policy_schema_heads.iter().flat_map(|h| h.iter()) {
            heads.entry(model.clone()).or_insert_with(|| head.clone());
        }
        heads
    }
}

// ============================================================================
// Default Context
// ============================================================================

impl GraphDb {
    /// Attach a default JSON-LD context for queries that don't provide their own.
    ///
    /// When set, queries without an `@context` (JSON-LD) or `PREFIX` (SPARQL)
    /// will use this context for prefix resolution. When `None` (the default),
    /// queries must supply their own context or use full IRIs.
    ///
    /// `GraphDb::from_ledger_state()` does **not** copy the ledger's default
    /// context — call this method explicitly to opt in.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Prefer the high-level opt-in API on `Fluree`:
    /// let view = fluree.db_with_default_context("mydb:main").await?;
    /// // Or fetch + attach manually:
    /// let ctx = fluree.get_default_context("mydb:main").await?;
    /// let view = GraphDb::from_ledger_state(&ledger).with_default_context(ctx);
    /// ```
    pub fn with_default_context(mut self, ctx: Option<serde_json::Value>) -> Self {
        self.default_context = ctx;
        self
    }
}

// ============================================================================
// Policy Wrapper
// ============================================================================

impl GraphDb {
    /// Attach a policy context to the view.
    ///
    /// Policy is enforced during query execution and result formatting.
    /// Wrap with policy enforcement.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let policy = build_policy_context_from_opts(&db, overlay, novelty, t, &opts, &[0]).await?;
    /// let view = view.with_policy(Arc::new(policy));
    /// ```
    pub fn with_policy(mut self, policy: Arc<PolicyContext>) -> Self {
        let enforcer = Arc::new(QueryPolicyEnforcer::new(Arc::clone(&policy)));
        self.policy = Some(policy);
        self.policy_enforcer = Some(enforcer);
        self
    }

    /// This view under `policy`, which hides what `attached` supplies in place of
    /// the stored values.
    pub(crate) fn with_attached(
        mut self,
        policy: Arc<PolicyContext>,
        attached: Arc<Attached>,
    ) -> Self {
        let enforcer = QueryPolicyEnforcer::new(Arc::clone(&policy)).with_attached(Some(attached));
        self.policy = Some(policy);
        self.policy_enforcer = Some(Arc::new(enforcer));
        self
    }

    /// The sources attached to the view's graph, where they are in use.
    pub(crate) fn attached(&self) -> Option<&Arc<Attached>> {
        self.policy_enforcer.as_ref()?.attached()
    }

    /// This view for a reader that wants what the graph stores, also of a property
    /// that is live: one that works on the graph itself, or reads it at an earlier
    /// time, which no API can answer for.
    pub(crate) fn reading_stored(mut self) -> Self {
        self.stored_only = true;
        match self.attached().map(|attached| attached.policy.clone()) {
            None => self,
            Some(Some(policy)) => self.with_policy(policy),
            Some(None) => self.without_policy(),
        }
    }

    #[cfg(feature = "http")]
    pub(crate) fn policy_arc(&self) -> Option<&Arc<PolicyContext>> {
        self.policy.as_ref()
    }

    /// This view reading through `overlay`, which merges facts reasoning
    /// derived over the view's own, under [`Self::with_reasoned_policy`].
    pub(crate) fn reasoned(&self, overlay: Arc<dyn OverlayProvider>) -> Self {
        let mut view = self.clone();
        view.overlay = overlay;
        view.with_reasoned_policy()
    }

    /// This view under its policy for a query that reads derived facts:
    /// class policies select by the subject's reasoned classes. The policy
    /// and its enforcer change together; a view without one is unchanged.
    pub(crate) fn with_reasoned_policy(self) -> Self {
        let Some(policy) = self.policy.clone() else {
            return self;
        };
        let policy = Arc::new(policy.for_reasoned_query());
        match self.attached().cloned() {
            Some(attached) => self.with_attached(policy, attached),
            None => self.with_policy(policy),
        }
    }

    /// Remove policy enforcement from the view.
    ///
    /// Returns a new view that executes queries without policy checks.
    pub fn without_policy(mut self) -> Self {
        self.policy = None;
        self.policy_enforcer = None;
        self
    }

    /// Check if policy is attached to this view.
    pub fn has_policy(&self) -> bool {
        self.policy.is_some()
    }

    /// How the request's policy was applied to this view, if it was.
    pub(crate) fn governance(&self) -> Option<&ViewGovernance> {
        self.governance.as_ref()
    }

    /// Get the policy context (if any).
    pub fn policy(&self) -> Option<&PolicyContext> {
        self.policy.as_deref()
    }

    /// Get the policy enforcer (if any).
    ///
    /// Used internally by query execution for `f:query` policy support.
    pub fn policy_enforcer(&self) -> Option<&Arc<QueryPolicyEnforcer>> {
        self.policy_enforcer.as_ref()
    }

    /// The view policy this view is read under as a member of a dataset
    /// ([`fluree_db_query::MemberPolicy`]): its own enforcer; unrestricted when
    /// its governance was applied (`governance`) and found no policy; the
    /// query's own policy for a view no governance was applied to.
    pub(crate) fn member_policy(&self) -> fluree_db_query::MemberPolicy {
        match (&self.policy_enforcer, &self.governance) {
            (Some(enforcer), _) => fluree_db_query::MemberPolicy::Own(Arc::clone(enforcer)),
            (None, Some(_)) => fluree_db_query::MemberPolicy::Unrestricted,
            (None, None) => fluree_db_query::MemberPolicy::Inherit,
        }
    }

    /// What this view reads, for the executor's graph-source classification:
    /// a view over a ledger is never looked up as a graph source.
    pub(crate) fn member_kind(&self) -> fluree_db_query::MemberKind {
        if self.graph_source_id.is_some() || self.over_graph_source {
            fluree_db_query::MemberKind::GraphSource
        } else {
            fluree_db_query::MemberKind::Native
        }
    }

    /// Check if this is a root/unrestricted policy view.
    ///
    /// Returns `true` if no policy is attached, or if the policy is root. Also for
    /// a view that leaves out nothing but the stored values of live properties:
    /// [`Self::is_unfiltered`] tells it apart.
    pub fn is_root(&self) -> bool {
        self.policy_enforcer
            .as_ref()
            .is_none_or(|enforcer| enforcer.is_unrestricted())
    }

    /// Whether the view shows everything its graph stores.
    pub fn is_unfiltered(&self) -> bool {
        self.policy_enforcer
            .as_ref()
            .is_none_or(|enforcer| enforcer.is_root())
    }

    /// The policy-enforcement state a request against this view executes under,
    /// or `None` when the view is unenforced (no policy attached, or root).
    ///
    /// Read off the policy wrapper the view was built with, so it is settled
    /// before execution. The wrapper's view set is assembled from stored policy
    /// nodes selected by the caller's own `f:policyClass` assignments — ledger
    /// data — but the result is independent of the data the query reads and of
    /// the query itself, so reporting it cannot disclose whether any particular
    /// flake exists. See [`fluree_db_core::PolicyEnforcement`].
    pub fn policy_enforcement(&self) -> Option<fluree_db_core::PolicyEnforcement> {
        policy_enforcement_of(self.policy.as_deref()?)
    }
}

/// [`GraphDb::policy_enforcement`] for a read under `policy`.
pub(crate) fn policy_enforcement_of(
    policy: &PolicyContext,
) -> Option<fluree_db_core::PolicyEnforcement> {
    let wrapper = policy.wrapper();
    if policy.is_unrestricted() {
        return None;
    }
    Some(fluree_db_core::PolicyEnforcement {
        enforced: true,
        // Mirrors the deny path in `policy_builder`: an empty view set with
        // no permissive default denies every non-schema flake up front, in
        // `evaluate::allow_view_flake`, before any policy runs.
        denies_all_data: !policy.has_view_rules() && !wrapper.default_allow(),
        unevaluable_policies: Vec::new(),
        undecidable_class_maps: Vec::new(),
    })
}

// ============================================================================
// Reasoning Wrapper
// ============================================================================

impl GraphDb {
    /// Apply default reasoning modes to queries on this view.
    ///
    /// Wrap with reasoning. The reasoning modes apply
    /// to all queries executed against this view, subject to precedence rules.
    ///
    /// Uses `DefaultUnlessQueryOverrides` precedence by default.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let view = view.with_reasoning(ReasoningModes::owl2ql());
    /// ```
    pub fn with_reasoning(mut self, modes: ReasoningModes) -> Self {
        self.reasoning = Some(modes);
        self.reasoning_precedence = ReasoningModePrecedence::DefaultUnlessQueryOverrides;
        self.reasoning_from_config = false;
        self
    }

    /// Apply reasoning modes with explicit precedence.
    ///
    /// # Arguments
    ///
    /// * `modes` - The reasoning modes to apply
    /// * `precedence` - How to resolve conflicts with query-specified reasoning
    ///   ([`ReasoningModePrecedence::Force`] overrides the query's modes and
    ///   refuses its own rules, `rulesFrom` and ontology)
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Force OWL2-RL reasoning even if queries specify different modes
    /// let view = view.with_reasoning_precedence(
    ///     ReasoningModes::default().with_owl2rl(),
    ///     ReasoningModePrecedence::Force,
    /// );
    /// ```
    pub fn with_reasoning_precedence(
        mut self,
        modes: ReasoningModes,
        precedence: ReasoningModePrecedence,
    ) -> Self {
        self.reasoning = Some(modes);
        self.reasoning_precedence = precedence;
        self.reasoning_from_config = false;
        self
    }

    /// Apply the reasoning the ledger's config (`f:reasoningDefaults`) sets
    /// for this request: [`Self::with_reasoning_precedence`], marked as the
    /// config's. With `Force` precedence a query that asks for other
    /// reasoning is then refused instead of silently overridden.
    pub(crate) fn with_config_reasoning(
        mut self,
        modes: ReasoningModes,
        precedence: ReasoningModePrecedence,
    ) -> Self {
        self = self.with_reasoning_precedence(modes, precedence);
        self.reasoning_from_config = true;
        self
    }

    /// Whether the ledger's config decides this request's reasoning: its
    /// `f:reasoningDefaults` modes apply with `Force` precedence because the
    /// group's `f:overrideControl` does not allow the request to change them.
    pub(crate) fn config_forces_reasoning(&self) -> bool {
        self.reasoning_from_config
            && self.reasoning.is_some()
            && self.reasoning_precedence == ReasoningModePrecedence::Force
    }

    /// Remove reasoning defaults from the view.
    ///
    /// Queries will use their own reasoning modes (default: none).
    pub fn without_reasoning(mut self) -> Self {
        self.reasoning = None;
        self.reasoning_from_config = false;
        self
    }

    /// Attach the ledger-config OWL2-RL materialization budget.
    ///
    /// Applied to the effective query modes by the executable builders
    /// (independent of mode precedence — see [`ConfigReasoningBudget`]).
    pub fn with_config_reasoning_budget(mut self, budget: ConfigReasoningBudget) -> Self {
        self.config_reasoning_budget = Some(budget);
        self
    }

    /// Get the ledger-config materialization budget (if configured).
    pub fn config_reasoning_budget(&self) -> Option<&ConfigReasoningBudget> {
        self.config_reasoning_budget.as_ref()
    }

    /// Get the wrapper's reasoning modes (if any).
    pub fn reasoning(&self) -> Option<&ReasoningModes> {
        self.reasoning.as_ref()
    }

    /// Get the reasoning precedence mode.
    pub fn reasoning_precedence(&self) -> ReasoningModePrecedence {
        self.reasoning_precedence
    }

    /// Compute effective reasoning modes for query execution.
    ///
    /// This applies precedence rules to merge wrapper and query reasoning:
    ///
    /// - `DefaultUnlessQueryOverrides`: Query modes win if the query has any
    ///   reasoning enabled or explicitly disabled
    /// - `Force`: Wrapper modes always win
    ///
    /// Returns `None` if this view contributes no reasoning default (the
    /// query's own modes apply; reasoning stays off unless they request it).
    pub fn effective_reasoning(
        &self,
        query_has_reasoning: bool,
        query_reasoning_disabled: bool,
    ) -> Option<&ReasoningModes> {
        match self.reasoning_precedence {
            ReasoningModePrecedence::Force => {
                // Wrapper always wins
                self.reasoning.as_ref()
            }
            ReasoningModePrecedence::DefaultUnlessQueryOverrides => {
                // Query wins if it specifies anything
                if query_has_reasoning || query_reasoning_disabled {
                    None // Let the query's reasoning take effect
                } else {
                    self.reasoning.as_ref()
                }
            }
        }
    }
}

// ============================================================================
// Accessors
// ============================================================================

impl GraphDb {
    /// Get the concrete novelty overlay (if available).
    ///
    /// This is needed for policy stats (`f:onClass`) and some time resolution
    /// paths. Returns `None` for views without novelty (e.g., pure historical
    /// views at an indexed point).
    pub fn novelty(&self) -> Option<&Arc<Novelty>> {
        self.novelty.as_ref()
    }

    /// Get the novelty as a reference for passing to policy building.
    ///
    /// Returns `Some(&Novelty)` if novelty is available, `None` otherwise.
    pub fn novelty_for_stats(&self) -> Option<&Novelty> {
        self.novelty.as_ref().map(std::convert::AsRef::as_ref)
    }
}

// ============================================================================
// DerivedFactsHandle (Phase 2 - optional)
// ============================================================================

/// A cached/materialized derived-facts overlay handle.
///
/// This enables "compute once, reuse across many queries" for OWL2-RL
/// materialization and datalog rules.
///
/// # Usage
///
/// ```ignore
/// // Materialize derived facts once
/// let derived = fluree.materialize_derived_facts(&view, modes).await?;
///
/// // Reuse across multiple queries
/// let view1 = view.clone().with_derived_facts(derived.clone());
/// let view2 = view.clone().with_derived_facts(derived.clone());
/// ```
#[derive(Clone)]
pub struct DerivedFactsHandle {
    /// The derived facts overlay.
    pub overlay: Arc<dyn OverlayProvider>,
    /// The reasoning modes used to compute these facts.
    pub modes: ReasoningModes,
    /// The time bound at which facts were computed.
    pub to_t: i64,
}

impl std::fmt::Debug for DerivedFactsHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DerivedFactsHandle")
            .field("modes", &self.modes)
            .field("to_t", &self.to_t)
            .finish()
    }
}

// ============================================================================
// Query-result cache
// ============================================================================

impl GraphDb {
    /// Hash everything about this view that decides a query's answer, for
    /// the query-result cache. `Err` names what the cache cannot key.
    ///
    /// The ledger state is the view's [`fluree_db_core::ReadState`]: a
    /// commit, an index build or a recreated ledger changes it.
    pub(crate) fn hash_for_result_cache<H: std::hash::Hasher>(
        &self,
        h: &mut H,
    ) -> std::result::Result<(), &'static str> {
        use std::hash::Hash;
        let Self {
            snapshot,
            overlay,
            t,
            ledger_id,
            graph_id,
            policy,
            default_context,
            union_default_graph,
            cross_ledger_resolved_heads,
            graph_source_id,
            graph_source_time,
            over_graph_source,
            // Of graph sources, which are not cached.
            rules_ledger: _,
            rules_view: _,
            instance_bits,
            commit_id,
            // `commit_id`'s own `t`: the commit names it.
            commit_t: _,
            fence,
            erasure_generation,
            historical,
            // Settled in the policy hashed below.
            stored_only: _,
            // Derived from the ledger state hashed below.
            novelty: _,
            binary_store: _,
            dict_novelty: _,
            runtime_small_dicts: _,
            ledger_config: _,
            resolved_config: _,
            config_absent: _,
            // Read only when reasoning or rules run, which the caller
            // bypasses once the plan shows them.
            reasoning: _,
            reasoning_precedence: _,
            reasoning_from_config: _,
            config_reasoning_budget: _,
            datalog_enabled: _,
            query_time_rules_allowed: _,
            datalog_override_allowed: _,
            rules_source_g_id: _,
            // The hierarchy read at these heads is in the hashed policy, whose
            // restrictions name the classes and properties it expanded them
            // to. Otherwise only reasoning reads a model at them.
            policy_schema_heads: _,
            // Serves `f:query` restrictions, which the policy hash refuses, and
            // the sources attached to the graph, refused below.
            policy_enforcer: _,
            // Read when a `rulesFrom` runs, which reasons, and to build the
            // policy of each graph the ledger governs apart, which the caller
            // keys from the executable's `graph_policies`.
            governance: _,
        } = self;
        if graph_source_id.is_some() || graph_source_time.is_some() || *over_graph_source {
            return Err("graph source");
        }
        if self.attached().is_some() {
            return Err("live values");
        }
        if !cross_ledger_resolved_heads.is_empty() {
            return Err("cross-ledger governance");
        }
        let state =
            fluree_db_core::ReadState::of(GraphDbRef::new(snapshot, *graph_id, &**overlay, *t))
                .map_err(|unnamed| match unnamed {
                    fluree_db_core::read_state::Unnamed::Overlay => {
                        "overlay without a content version"
                    }
                    fluree_db_core::read_state::Unnamed::IndexRoot => "index root unknown",
                })?;
        // Which ledger, which incarnation of the branch, which commit and
        // which erasures: a ledger dropped and created again, a rebased
        // branch or an erasure changes one of them.
        ledger_id.hash(h);
        instance_bits.hash(h);
        fence.hash(h);
        commit_id.hash(h);
        erasure_generation.hash(h);
        historical.hash(h);
        state.hash(h);
        union_default_graph.hash(h);
        match default_context {
            None => 0u8.hash(h),
            Some(ctx) => {
                1u8.hash(h);
                crate::query::result_cache::hash_json(ctx, h).map_err(|_| "default context")?;
            }
        }
        match policy {
            None => 0u8.hash(h),
            Some(policy) => {
                1u8.hash(h);
                if !policy.hash_view_policy(h) {
                    return Err("f:query policy");
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::{RuntimeSmallDicts, Sid};

    fn make_test_snapshot() -> LedgerSnapshot {
        LedgerSnapshot::genesis("test:main")
    }

    #[test]
    fn result_cache_key_covers_each_view_input() {
        fn key(view: &GraphDb) -> u128 {
            let mut h = xxhash_rust::xxh3::Xxh3::new();
            view.hash_for_result_cache(&mut h).expect("keyable");
            h.digest128()
        }
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;
        let base = GraphDb::new(
            Arc::new(make_test_snapshot()),
            overlay,
            Some(novelty),
            5,
            "test:main",
        );
        assert_eq!(key(&base), key(&base.clone()));
        let variants = [
            ("t", base.clone().as_of(4)),
            ("graph", base.clone().with_graph_id(3)),
            (
                "default context",
                base.clone()
                    .with_default_context(Some(serde_json::json!({"ex": "http://ex/"}))),
            ),
            ("union switch", base.clone().with_union_default_graph(true)),
        ];
        let unkeyed: Vec<&str> = variants
            .iter()
            .filter(|(_, view)| key(view) == key(&base))
            .map(|(input, _)| *input)
            .collect();
        assert!(unkeyed.is_empty(), "not keyed: {unkeyed:?}");
    }

    #[test]
    fn test_view_new() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main");

        assert_eq!(view.t, 5);
        assert_eq!(&*view.ledger_id, "test:main");
        assert!(view.novelty().is_some());
        assert!(!view.has_policy());
        assert!(view.reasoning().is_none());
    }

    #[test]
    fn test_view_as_of() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 10, "test:main");
        assert_eq!(view.t, 10);

        let view = view.as_of(5);
        assert_eq!(view.t, 5);
    }

    #[test]
    fn test_view_with_reasoning() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main");
        assert!(view.reasoning().is_none());

        let view = view.with_reasoning(ReasoningModes::owl2ql());
        assert!(view.reasoning().is_some());
        assert!(view.reasoning().unwrap().owl2ql);
        assert_eq!(
            view.reasoning_precedence(),
            ReasoningModePrecedence::DefaultUnlessQueryOverrides
        );

        let view = view.without_reasoning();
        assert!(view.reasoning().is_none());
    }

    #[test]
    fn test_view_with_reasoning_precedence() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main");

        let view = view.with_reasoning_precedence(
            ReasoningModes::default().with_owl2rl(),
            ReasoningModePrecedence::Force,
        );

        assert_eq!(view.reasoning_precedence(), ReasoningModePrecedence::Force);
    }

    #[test]
    fn test_effective_reasoning_default_precedence() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main")
            .with_reasoning(ReasoningModes::owl2ql());

        // No query reasoning: wrapper wins
        assert!(view.effective_reasoning(false, false).is_some());

        // Query has reasoning: query wins
        assert!(view.effective_reasoning(true, false).is_none());

        // Query explicitly disabled: query wins
        assert!(view.effective_reasoning(false, true).is_none());
    }

    #[test]
    fn test_effective_reasoning_force_precedence() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main")
            .with_reasoning_precedence(ReasoningModes::owl2ql(), ReasoningModePrecedence::Force);

        // Force: wrapper always wins
        assert!(view.effective_reasoning(false, false).is_some());
        assert!(view.effective_reasoning(true, false).is_some());
        assert!(view.effective_reasoning(false, true).is_some());
    }

    #[test]
    fn test_view_is_root() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main");

        // No policy = root
        assert!(view.is_root());
    }

    #[test]
    fn test_view_debug() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main");
        let debug = format!("{view:?}");

        assert!(debug.contains("GraphDb"));
        assert!(debug.contains("test:main"));
        assert!(debug.contains("t: 5"));
    }

    #[test]
    fn test_view_clone() {
        let snapshot = make_test_snapshot();
        let novelty = Arc::new(Novelty::new(0));
        let overlay = novelty.clone() as Arc<dyn OverlayProvider>;

        let view1 = GraphDb::new(Arc::new(snapshot), overlay, Some(novelty), 5, "test:main")
            .with_reasoning(ReasoningModes::rdfs());

        let view2 = view1.clone();

        assert_eq!(view1.t, view2.t);
        assert_eq!(&*view1.ledger_id, &*view2.ledger_id);
        assert!(view2.reasoning().is_some());
    }

    #[test]
    fn test_from_historical_carries_runtime_small_dicts() {
        let snapshot = make_test_snapshot();
        let mut historical = HistoricalLedgerView::new(snapshot, None, 7);
        let runtime_small_dicts = Arc::new(RuntimeSmallDicts::from_seeded_sids(
            [Sid::new(10, "name")],
            [Sid::new(
                fluree_vocab::namespaces::XSD,
                fluree_vocab::xsd_names::STRING,
            )],
        ));
        historical.set_runtime_small_dicts(Arc::clone(&runtime_small_dicts));

        let view = GraphDb::from_historical(&historical);

        assert_eq!(
            view.runtime_small_dicts
                .as_ref()
                .and_then(|dicts| dicts.predicate_id(&Sid::new(10, "name"))),
            Some(fluree_db_core::RuntimePredicateId::from_u32(0))
        );
    }
}
