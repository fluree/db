//! Transaction builders: context-first, compile-time-safe transaction construction.
//!
//! Two builder types:
//! - [`OwnedTransactBuilder`] — consumes a `LedgerState`, returns updated state
//! - [`RefTransactBuilder`] — borrows a `LedgerHandle`, updates in-place
//!
//! Plus [`Staged`] — a first-class staged (uncommitted) transaction that is
//! queryable and committable.
//!
//! # Design
//!
//! - **Infallible setters**: All setters return `Self`; errors are accumulated
//!   and reported at `.execute()` / `.stage()` / `.validate()`.
//! - **Composition**: Both builders share `TransactCore` for common fields.

use fluree_db_core::LedgerId;
use fluree_db_core::VerifiedIdentity;
use std::sync::Arc;

use serde_json::Value as JsonValue;

use crate::error::{BuilderError, BuilderErrors};
use crate::ledger_manager::{
    other_activation, CommitFootprint, LedgerHandle, LedgerManager, LedgerWriteGuard, RefreshOpts,
    WritePath,
};
use crate::tx::{
    IndexingMode, IndexingStatus, StageResult, TransactResult, TransactResultRef, WriteScope,
};
use crate::{ApiError, Fluree, PolicyContext, Result, Tracker, TrackingOptions, TrackingTally};
use fluree_db_core::{
    ContentId, ContentStore, LedgerSnapshot, Sid, StorageNamespace, TxnMetaValue,
};
use fluree_db_ledger::{IndexConfig, LedgerState, StagedLedger};
use fluree_db_nameservice::NsRecord;
use fluree_db_novelty::Novelty;
use fluree_db_transact::{
    lower_sparql_update_request, CommitOpts, NamespaceRegistry, TransactError, Txn, TxnOpts,
    TxnType,
};
use fluree_db_transact::{GraphSel, RdfInput};
use rustc_hash::FxHashSet;
use std::collections::HashMap;

/// A graph's triples, for a graph sync (its desired full contents) or a
/// graph insert (triples to add), as JSON-LD or RDF text.
#[derive(Debug, Clone, Copy)]
pub enum GraphPayload<'a> {
    /// An insert-shaped JSON-LD document. `"@graph": []` is an explicitly
    /// empty graph.
    JsonLd(&'a serde_json::Value),
    /// RDF text: Turtle, N-Triples or TriG, or RDF/XML. Default-graph
    /// triples are the target graph's triples; for a named target, a TriG
    /// body may instead hold them in `GRAPH` blocks naming it, but not both,
    /// and no other graph.
    Rdf(RdfInput<'a>),
}

impl<'a> GraphPayload<'a> {
    /// Turtle, N-Triples or TriG text.
    pub fn turtle(text: &'a str) -> Self {
        GraphPayload::Rdf(RdfInput::turtle(text))
    }

    /// The payload as stored for `store_raw_txn`.
    pub(crate) fn raw_txn(&self) -> serde_json::Value {
        match self {
            GraphPayload::JsonLd(data) => (*data).clone(),
            GraphPayload::Rdf(input) => serde_json::Value::String(input.text.to_string()),
        }
    }

    /// Whether a JSON-LD payload holds no nodes (`[]` or `"@graph": []`).
    /// RDF text has no such spelling; its emptiness is only known once
    /// staging parses it. The sync guards ask: `admin`'s sync entry point,
    /// the server's `/sync` route and the CLI, all native-only.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn is_explicitly_empty_jsonld(&self) -> bool {
        match self {
            GraphPayload::JsonLd(data) => fluree_db_transact::is_empty_document(data),
            GraphPayload::Rdf(_) => false,
        }
    }
}

/// Parse, validate, and lower a SPARQL UPDATE request to a sequence of
/// transaction IRs (one per `;`-separated operation, in request order)
/// against a snapshot's namespace registry. An empty vector is a valid
/// no-op request (empty or prologue-only). Parse/lowering errors map to
/// HTTP 400 with the same shape the two builder paths previously emitted;
/// validation errors use the query seam's structured [`ApiError::sparql`]
/// shape (the server maps both to 400).
///
/// This is the single production funnel for SPARQL UPDATE (both transact
/// builders, and through them the HTTP route, consensus appliers, and CLI),
/// so running `validate()` here means validator-side UPDATE rules apply to
/// real updates — not only inside the W3C harness's own `validate()` call.
///
/// All operations share one namespace registry, so each `Txn`'s
/// `namespace_delta` is a cumulative superset of its predecessors' — the
/// last operation's delta carries the whole request's allocations.
pub(crate) fn parse_and_lower_sparql_update(
    sparql: &str,
    params: Option<&fluree_db_sparql::ParamMap>,
    snapshot: &LedgerSnapshot,
    txn_opts: TxnOpts,
) -> Result<Vec<Txn>> {
    let parsed = fluree_db_sparql::parse_sparql(sparql);
    if parsed.has_errors() {
        let messages: Vec<String> = parsed.errors().map(|d| d.message.clone()).collect();
        return Err(ApiError::http(
            400,
            format!("SPARQL UPDATE parse error: {}", messages.join("; ")),
        ));
    }
    let mut ast = parsed
        .ast
        .ok_or_else(|| ApiError::http(400, "Failed to parse SPARQL UPDATE".to_string()))?;

    // Validation errors: the same `validate()` pass the query seam runs
    // (helpers::parse_and_validate_sparql), differing only in admitting
    // Fluree's documented DELETE WHERE extensions (existential blank nodes;
    // anonymous annotation tails), which the strict W3C default rejects but
    // the transact surface has always supported. Error-severity diagnostics
    // reject before lowering — so validator-only rules (e.g. variables in
    // INSERT/DELETE DATA, which previously lowered to never-bindable
    // template variables and silently no-op'd) fail loudly; warnings never
    // reject. The lowering keeps its own mirrors as defense-in-depth for
    // direct `lower_sparql_update_ast` callers.
    let capabilities = fluree_db_sparql::Capabilities::with_delete_where_extensions();
    let errors: Vec<_> = fluree_db_sparql::validate(&ast, &capabilities)
        .into_iter()
        .filter(|d| d.severity == fluree_db_sparql::Severity::Error)
        .collect();
    if !errors.is_empty() {
        let message = errors
            .first()
            .map(|d| d.message.clone())
            .unwrap_or_else(|| "SPARQL UPDATE validation error".to_string());
        return Err(ApiError::sparql(message, errors));
    }
    if let Some(params) = params {
        fluree_db_sparql::substitute_params(&mut ast, params)
            .map_err(|e| ApiError::http(400, e.to_string()))?;
    }

    let mut ns = NamespaceRegistry::from_db(snapshot);
    lower_sparql_update_request(&ast, &mut ns, txn_opts)
        .map_err(|e| ApiError::http(400, format!("SPARQL UPDATE lowering error: {e}")))
}

/// Read the class tables of the graphs `core` drops before the write lock
/// is taken, for the routes that stage under it: applying the drop under the
/// lock then finds them read. Only on a ledger whose index keeps them in its
/// statistics store, and only for a pre-built graph operation or a SPARQL
/// UPDATE that names DROP or MOVE, which is lowered once more here.
async fn read_dropped_class_tables_before_lock(ledger: &LedgerHandle, core: &TransactCore<'_>) {
    let view = ledger.snapshot().await;
    let in_store = view
        .snapshot
        .stats
        .as_ref()
        .is_some_and(|s| s.class_placement.detail_in_store());
    if !in_store {
        return;
    }
    let names_a_drop = |sparql: &str| {
        let sparql = sparql.to_ascii_lowercase();
        sparql.contains("drop") || sparql.contains("move")
    };
    let lowered;
    let txns: &[Txn] = if let Some(txn) = core.pre_built_txn.as_ref() {
        std::slice::from_ref(txn)
    } else if let Some(sparql) = core.pending_sparql.filter(|s| names_a_drop(s)) {
        let Ok(txns) = parse_and_lower_sparql_update(
            sparql,
            core.sparql_params,
            &view.snapshot,
            core.txn_opts.clone(),
        ) else {
            return;
        };
        lowered = txns;
        &lowered
    } else {
        return;
    };
    if txns.iter().all(|txn| txn.graph_mgmt.is_none()) {
        return;
    }
    let snapshot = Arc::clone(&view.snapshot);
    let state = view.to_ledger_state();
    let dropped: Vec<fluree_db_core::GraphId> = txns
        .iter()
        .filter_map(|txn| txn.graph_mgmt.as_ref())
        .flat_map(|op| fluree_db_transact::graphs_dropped_by(&state, op))
        .collect();
    snapshot.read_class_tables(&dropped).await;
}

/// Conflicts that heal by reconciling the cached writer state to the durable
/// nameservice head and re-staging.
///
/// Unreachable in a single-process embedded `Fluree` whose ledgers are only
/// written through its own [`LedgerManager`] — the per-ledger write lock
/// plus atomic cache replace inside [`Fluree::commit_and_finalize`] keep
/// `verify_sequencing`'s `base.t()` equal to the durable head and the
/// head-record CAS uncontended. The retry guards against the same
/// out-of-this-process scenarios as the consensus layer:
///
/// * Another process / instance writes to the same nameservice + storage
///   backend.
/// * Storage is mutated out-of-band (manual restore, sidecar tooling)
///   while this process's cache is live.
///
/// `NamespaceConflict` is deliberately not handled here — re-staging in
/// `commit_with_handle` would consume the already-built `stage_result`.
/// The consensus layer's retry, which preserves the request body across
/// attempts, handles that case instead.
pub(crate) fn is_retryable_commit_conflict(e: &ApiError) -> bool {
    matches!(
        e,
        ApiError::Transact(
            TransactError::CommitConflict { .. } | TransactError::PublishLostRace { .. }
        )
    )
}

// ============================================================================
// DetachedCacheSlot (private)
// ============================================================================

/// A cached ledger's state, taken out from under a held write lock for the
/// duration of one commit.
///
/// A cached-handle commit stages against a *clone* of the cached
/// [`LedgerState`] — `clone_state_for_staging()` on the lock-held path, `snapshot()` plus
/// `to_ledger_state()` on the optimistic path. So while the commit runs, the
/// cache co-holds an `Arc` clone of every structure the commit is about to
/// `Arc::make_mut`: the subject/string dictionaries, the runtime small dicts,
/// and the snapshot — whose attached `BinaryRangeProvider` holds a second pair
/// of clones of both dictionaries. `make_mut` then copies instead of mutating
/// in place, at a cost of O(dictionary entries accumulated since the last
/// index) on *every* commit, which compounds quadratically across a window
/// where indexing lags.
///
/// Taking the cached state out and dropping it restores unique ownership for
/// the commit window. Dropping is the whole point: parking the old state
/// anywhere — a local, a field, a restore-on-error slot — keeps its refcount
/// above 1 and changes nothing. That is why the failure paths reload from
/// storage instead of putting the old state back.
///
/// The write lock is held from `detach` until the slot is refilled, so on
/// every path that does not unwind, the placeholder left in the slot is never
/// observable — except the eviction repairs (`recover`'s storage-down fallback
/// and `evict`), which release the lock a beat before the entry leaves the
/// manager; see the comments there.
struct DetachedCacheSlot {
    /// Held until the slot is refilled. `None` only after `Drop` has taken it.
    guard: Option<LedgerWriteGuard>,
    /// Cache manager, for the unwind path's out-of-band repair. `None` when
    /// the handle is ephemeral (ledger caching disabled), which is also the
    /// case where there is no shared cache left to repair.
    manager: Option<Arc<LedgerManager>>,
    ledger_id: LedgerId,
    /// True while the slot still holds the placeholder.
    detached: bool,
}

impl DetachedCacheSlot {
    /// Empty the cache slot, leaving a genesis placeholder, so the in-flight
    /// commit uniquely owns the state it staged against.
    fn detach(mut guard: LedgerWriteGuard, manager: Option<Arc<LedgerManager>>) -> Self {
        let ledger_id = guard.state().ledger_id().clone();
        let placeholder = LedgerState::new(LedgerSnapshot::genesis(&ledger_id), Novelty::new(0));
        drop(std::mem::replace(guard.state_mut(), placeholder));
        Self {
            guard: Some(guard),
            manager,
            ledger_id,
            detached: true,
        }
    }

    fn guard_mut(&mut self) -> &mut LedgerWriteGuard {
        self.guard
            .as_mut()
            .expect("slot holds its guard until it is consumed")
    }

    /// The commit succeeded and its state has been installed. Release the lock
    /// and return the handle for post-commit work.
    fn refilled(mut self) -> LedgerHandle {
        self.detached = false;
        let guard = self.guard.take().expect("slot holds its guard");
        let ledger = guard.ledger().clone();
        drop(guard);
        ledger
    }

    /// The commit failed. Refill the slot from durable storage — under the
    /// still-held lock, so the placeholder is never observed — and release it.
    ///
    /// A reload, not a restore: the old `Arc`s are gone by design, and a reload
    /// is also the more correct answer, since it reflects the durable head
    /// whether the commit failed before or after publishing. Callers already
    /// holding this [`LedgerHandle`] keep using it, which is why eviction is
    /// the fallback rather than the primary repair — dropping the entry from
    /// the manager would leave those callers reading the placeholder.
    async fn recover(mut self, fluree: &Fluree) {
        // `detached` stays set across the reload below, which is the longest
        // await on this path. If this future is dropped mid-reload, `Drop` must
        // still see work to do — it tolerates `guard == None` — or the
        // placeholder would be stranded with no repair scheduled at all.
        // `commit_shielded` makes that unreachable; this keeps `recover`
        // correct in isolation.
        let mut guard = self.guard.take().expect("slot holds its guard");

        // `load_ledger_uncached` (not the manager): this runs while holding
        // the ledger's state write lock, which the manager's own load/reload
        // paths would try to take again.
        match fluree.load_ledger_uncached(&self.ledger_id).await {
            Ok(fresh) => {
                let ledger = guard.ledger().clone();
                ledger.sync_binary_store_from_state(&fresh).await;
                guard.replace(fresh);
            }
            Err(error) => {
                // Storage is unreachable — often the very reason the commit
                // failed. Drop the entry so the next access loads fresh rather
                // than leaving a placeholder cached. Accepted residuals, both
                // taking a double failure to reach (the commit failed and the
                // reload failed): callers *already* holding this handle read
                // the placeholder until they re-fetch; and — a distinct case —
                // between the `drop(guard)` below and the `disconnect`, a NEW
                // lookup through the manager still finds the cached entry and
                // briefly gets the placeholder too. With storage down there is
                // no good state left to install either way.
                tracing::warn!(
                    ledger_id = %self.ledger_id,
                    %error,
                    "could not reload the ledger cache after a failed commit; evicting"
                );
                drop(guard);
                if let Some(manager) = self.manager.take() {
                    manager.disconnect(&self.ledger_id).await;
                }
            }
        }

        self.detached = false;
    }

    /// The commit failed in a flow whose *caller* repairs the durable head
    /// after seeing the error — merge and revert roll the nameservice ref back
    /// via `reset_head` once their apply step returns `Err`.
    ///
    /// For those flows `recover`'s reload-first repair would be wrong: it runs
    /// *before* the caller's rollback, so a post-publish failure would cache
    /// the very head that is about to be reset — served as live until the next
    /// write conflict reconciles it. Evicting instead means the next access
    /// loads whatever head the rollback settles on. Residuals match
    /// `recover`'s eviction fallback: callers already holding the handle read
    /// the placeholder until they re-fetch, and a new lookup racing the gap
    /// between the guard release and the disconnect briefly sees it too —
    /// acceptable on the failure path of an admin-frequency operation.
    async fn evict(mut self) {
        let guard = self.guard.take().expect("slot holds its guard");
        let ledger_id = self.ledger_id.clone();
        tracing::warn!(
            ledger_id = %ledger_id,
            "branch-op commit failed with the ledger cache detached; evicting the entry"
        );
        drop(guard);
        if let Some(manager) = self.manager.take() {
            manager.disconnect(&ledger_id).await;
        }
        self.detached = false;
    }
}

impl Drop for DetachedCacheSlot {
    fn drop(&mut self) {
        if !self.detached {
            return;
        }
        // Last resort. `commit_shielded` runs the whole detached window on its
        // own task, so a cancelled caller cannot reach this; what remains is a
        // panic inside the commit (and, for `recover`, a cancellation that
        // `commit_shielded` would have to have been bypassed to produce).
        // `Drop` cannot await the repair, so release the lock and hand the
        // reload to the runtime — a caller still holding this handle would
        // otherwise read an empty ledger. The lock is necessarily released
        // before the reload lands, which is exactly why this must not be a
        // routine path.
        drop(self.guard.take());
        tracing::error!(
            ledger_id = %self.ledger_id,
            "commit unwound with the ledger cache detached; reloading out of band"
        );
        let (Some(manager), Ok(runtime)) =
            (self.manager.take(), tokio::runtime::Handle::try_current())
        else {
            // Accepted residual: with no manager there is no shared cache entry
            // to reload into (an ephemeral, caching-disabled handle), so the
            // placeholder stays until that handle is dropped. Embedded-only,
            // and it takes a panic to reach.
            tracing::error!(
                ledger_id = %self.ledger_id,
                "no runtime or cache manager available to reload the detached ledger cache; \
                 the next access must reload it"
            );
            return;
        };
        let ledger_id = self.ledger_id.clone();
        runtime.spawn(async move {
            if let Err(error) = manager.reload(&ledger_id).await {
                tracing::error!(
                    %ledger_id,
                    %error,
                    "reload after an unwound commit failed; evicting the cached ledger"
                );
                manager.disconnect(&ledger_id).await;
            }
        });
    }
}

// ============================================================================
// TransactOperation (private)
// ============================================================================

/// The type of transaction operation to perform.
pub(crate) enum TransactOperation<'a> {
    InsertJson(&'a JsonValue),
    UpsertJson(&'a JsonValue),
    UpdateJson(&'a JsonValue),
    InsertRdf(RdfInput<'a>),
    UpsertRdf(RdfInput<'a>),
    /// A write scoped to one graph: a sync or a graph insert.
    Graph(GraphOp<'a>),
}

/// A write whose triples all land in one graph, named by the caller.
#[derive(Clone)]
pub(crate) struct GraphOp<'a> {
    pub(crate) graph: GraphSel,
    pub(crate) payload: GraphPayload<'a>,
    pub(crate) write: GraphWrite,
}

#[derive(Clone, Copy)]
pub(crate) enum GraphWrite {
    /// Make the graph's contents exactly the payload, committing only the
    /// delta (see [`fluree_db_transact::Txn::sync_graph`]).
    Sync { allow_empty: bool },
    /// Add the payload's triples to the graph.
    Insert,
}

impl GraphOp<'_> {
    fn txn_type(&self) -> TxnType {
        // Sync parses as an insert whose staging adds the whole-graph
        // retraction wave.
        TxnType::Insert
    }
}

impl TransactOperation<'_> {
    /// Get the `TxnType` for this operation.
    pub(crate) fn txn_type(&self) -> TxnType {
        match self {
            TransactOperation::InsertJson(_) => TxnType::Insert,
            TransactOperation::UpsertJson(_) => TxnType::Upsert,
            TransactOperation::UpdateJson(_) => TxnType::Update,
            TransactOperation::InsertRdf(_) => TxnType::Insert,
            TransactOperation::UpsertRdf(_) => TxnType::Upsert,
            TransactOperation::Graph(op) => op.txn_type(),
        }
    }

    /// The operation's JSON-LD body. RDF text and graph operations are
    /// staged by their own lanes and never read as JSON-LD.
    pub(crate) fn to_json(&self) -> Result<JsonValue> {
        match self {
            TransactOperation::InsertJson(j)
            | TransactOperation::UpsertJson(j)
            | TransactOperation::UpdateJson(j) => Ok((*j).clone()),
            // Every staging path dispatches graph ops first; parsing one as a
            // plain insert would drop its graph scope (and a sync's
            // retraction wave).
            TransactOperation::Graph(_) => Err(ApiError::internal(
                "graph operations must be staged through stage_graph_op_tracked",
            )),
            // RDF text is parsed once, into templates, by the staging path
            // (`stage_turtle_insert_with_opts`, `stage_rdf_text_tracked`);
            // reading it here would re-encode it as JSON-LD.
            TransactOperation::InsertRdf(_) | TransactOperation::UpsertRdf(_) => Err(
                ApiError::internal("RDF text must be staged through its own lane, not as JSON-LD"),
            ),
        }
    }
}

// ============================================================================
// TransactCore (shared, private)
// ============================================================================

/// Shared fields for both transaction builders.
pub(crate) struct TransactCore<'a> {
    pub(crate) operation: Option<TransactOperation<'a>>,
    /// Pre-built transaction IR (bypasses parsing).
    pub(crate) pre_built_txn: Option<Txn>,
    /// A second pre-built `Txn` staged into the **same** commit immediately
    /// after `pre_built_txn`, before publishing. Set only for a per-row
    /// relationship `MERGE … ON MATCH SET`, whose two disjoint branches
    /// (`ON MATCH SET`, then create) must commit atomically. See
    /// [`crate::Fluree::stage_pair_from_txns`].
    pub(crate) pre_built_txn_followup: Option<Txn>,
    /// Raw SPARQL UPDATE text, lowered to a `Txn` under the write lock during
    /// `execute()` so its namespace allocation shares the staging registry.
    pub(crate) pending_sparql: Option<&'a str>,
    /// Parameters substituted into `pending_sparql`.
    pub(crate) sparql_params: Option<&'a fluree_db_sparql::ParamMap>,
    /// A multi-clause Cypher write staged clause-by-clause under the write
    /// lock by the sequential driver (see [`crate::cypher_seq`]).
    pub(crate) pre_built_cypher_seq: Option<crate::cypher_seq::CypherSeqInput>,
    pub(crate) txn_opts: TxnOpts,
    pub(crate) commit_opts: CommitOpts,
    pub(crate) index_config: Option<IndexConfig>,
    pub(crate) tracking: Option<TrackingOptions>,
    pub(crate) policy: Option<PolicyContext>,
    errors: Vec<BuilderError>,
}

impl<'a> TransactCore<'a> {
    /// The request's tracker: the caller's tracking options, else the fuel
    /// limit a SPARQL UPDATE names with `# PRAGMA max-fuel` — the twin of a
    /// JSON-LD body's `max-fuel`, which staging applies on its own.
    pub(crate) fn tracker(&self) -> Tracker {
        match (&self.tracking, self.pending_sparql) {
            (Some(opts), _) => Tracker::new(opts.clone()),
            (None, Some(sparql)) => {
                crate::query::helpers::limits_tracker(crate::query::helpers::input_fuel_limit(
                    &crate::view::QueryInput::Sparql(sparql),
                    None,
                ))
            }
            (None, None) => Tracker::disabled(),
        }
    }

    pub(crate) fn new() -> Self {
        Self {
            operation: None,
            pre_built_txn: None,
            pre_built_txn_followup: None,
            pending_sparql: None,
            sparql_params: None,
            pre_built_cypher_seq: None,
            txn_opts: TxnOpts::default(),
            commit_opts: CommitOpts::default(),
            index_config: None,
            tracking: None,
            policy: None,
            errors: Vec::new(),
        }
    }

    /// Set a sequential (multi-clause) Cypher write plan, staged
    /// clause-by-clause under the write lock into one commit.
    pub(crate) fn set_cypher_sequential(&mut self, input: crate::cypher_seq::CypherSeqInput) {
        if self.operation.is_some()
            || self.pre_built_txn.is_some()
            || self.pending_sparql.is_some()
            || self.pre_built_cypher_seq.is_some()
        {
            self.errors.push(BuilderError::Conflict {
                field: "operation",
                message: "Transaction operation already set; cannot set sequential Cypher plan"
                    .to_string(),
            });
        } else {
            self.pre_built_cypher_seq = Some(input);
        }
    }

    pub(crate) fn set_pre_built_txn(&mut self, mut txn: Txn) {
        if self.operation.is_some() || self.pre_built_txn.is_some() || self.pending_sparql.is_some()
        {
            self.errors.push(BuilderError::Conflict {
                field: "operation",
                message: "Transaction operation already set; cannot set pre-built txn".to_string(),
            });
        } else {
            // A pre-built `Txn` carries its own opts; the verified identity is
            // builder-level context and must reach the gate either way.
            txn.opts.server_identity = self.txn_opts.server_identity.clone();
            self.pre_built_txn = Some(txn);
        }
    }

    /// Attach a follow-up `Txn` to stage into the same commit after the primary
    /// (per-row relationship `MERGE … ON MATCH SET`). Requires the primary
    /// `pre_built_txn` to be set first.
    pub(crate) fn set_pre_built_txn_followup(&mut self, mut txn: Txn) {
        if self.pre_built_txn.is_none() {
            self.errors.push(BuilderError::Conflict {
                field: "operation",
                message: "follow-up txn requires a primary pre-built txn".to_string(),
            });
        } else {
            txn.opts.server_identity = self.txn_opts.server_identity.clone();
            self.pre_built_txn_followup = Some(txn);
        }
    }

    /// Record the auth-layer-verified caller identity on the transaction
    /// options and on any pre-built `Txn` already attached, so the SHACL
    /// override gate sees it regardless of the order the builder was driven.
    pub(crate) fn set_server_identity(&mut self, identity: Option<VerifiedIdentity>) {
        if let Some(txn) = self.pre_built_txn.as_mut() {
            txn.opts.server_identity = identity.clone();
        }
        if let Some(txn) = self.pre_built_txn_followup.as_mut() {
            txn.opts.server_identity = identity.clone();
        }
        self.txn_opts.server_identity = identity;
    }

    /// Replace the transaction options, keeping a previously recorded
    /// verified identity unless the new options carry their own.
    pub(crate) fn set_txn_opts(&mut self, mut opts: TxnOpts) {
        if opts.server_identity.is_none() {
            opts.server_identity = self.txn_opts.server_identity.take();
        }
        self.txn_opts = opts;
    }

    pub(crate) fn set_sparql_update(
        &mut self,
        sparql: &'a str,
        params: Option<&'a fluree_db_sparql::ParamMap>,
    ) {
        if self.operation.is_some() || self.pre_built_txn.is_some() || self.pending_sparql.is_some()
        {
            self.errors.push(BuilderError::Conflict {
                field: "operation",
                message: "Transaction operation already set; cannot set SPARQL UPDATE".to_string(),
            });
        } else {
            self.pending_sparql = Some(sparql);
            self.sparql_params = params;
        }
    }

    pub(crate) fn set_operation(&mut self, op: TransactOperation<'a>) {
        if self.operation.is_some() {
            self.errors.push(BuilderError::Conflict {
                field: "operation",
                message: "Transaction operation already set; cannot set multiple operations"
                    .to_string(),
            });
        } else {
            self.operation = Some(op);
        }
    }

    pub(crate) fn validate(&self) -> std::result::Result<(), BuilderErrors> {
        let mut errors = self.errors.clone();
        // Exactly one of operation / pre_built_txn / pending_sparql /
        // pre_built_cypher_seq must be set.
        if self.operation.is_none()
            && self.pre_built_txn.is_none()
            && self.pending_sparql.is_none()
            && self.pre_built_cypher_seq.is_none()
        {
            errors.push(BuilderError::Missing {
                field: "operation",
                hint: "Call .insert(), .upsert(), .update(), .insert_turtle(), .upsert_turtle(), .sparql_update(), or .txn()",
            });
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(BuilderErrors(errors))
        }
    }
}

// ============================================================================
// Staged
// ============================================================================

/// A staged (uncommitted) transaction. Queryable and committable.
///
/// Created by [`OwnedTransactBuilder::stage()`]. The staged state can be:
/// - **Queried** via [`GraphDb::from_staged()`](crate::GraphDb) to
///   preview changes before committing
/// - **Committed** via [`Fluree::commit_staged()`](crate::Fluree) to persist
///
/// # Example
///
/// ```ignore
/// let staged = fluree.stage_owned(ledger)
///     .insert(&data)
///     .stage().await?;
///
/// // Query staged state
/// let graph = GraphDb::from_staged(&staged);
/// let preview = graph.query(&fluree).jsonld(&q).execute().await?;
///
/// // Commit if satisfied
/// let result = fluree.commit_staged(staged, CommitOpts::default()).await?;
/// ```
pub struct Staged {
    /// The queryable staged view (base + overlay with staged flakes).
    pub view: StagedLedger,
    /// Namespace registry needed for commit.
    pub ns_registry: NamespaceRegistry,
    /// Named graph IRI mappings introduced by this transaction (g_id → IRI).
    ///
    /// Carried here so that `GraphDb::from_staged()` can apply the full
    /// envelope delta (namespace codes + graph IRIs) to the snapshot clone,
    /// ensuring `decode_sid` works for SIDs referencing new namespaces or
    /// graphs introduced by the staged transaction.
    pub graph_delta: rustc_hash::FxHashMap<fluree_db_core::GraphId, String>,
}

impl std::fmt::Debug for Staged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Staged")
            .field("has_staged", &self.view.has_staged())
            .field("graph_delta_len", &self.graph_delta.len())
            .finish()
    }
}

// ============================================================================
// OwnedTransactBuilder
// ============================================================================

/// Builder for transactions that consume a `LedgerState`.
///
/// Created via [`Fluree::stage_owned()`]. Use this for CLI tools, scripts, or
/// tests where you manage your own ledger state. For server/application
/// contexts, prefer [`RefTransactBuilder`] via [`Fluree::stage()`].
///
/// The ledger state is consumed and returned in the result as an updated
/// `LedgerState`.
///
/// # Example
///
/// ```ignore
/// let result = fluree.stage_owned(ledger)
///     .insert(&data)
///     .execute().await?;
/// let ledger = result.ledger;
/// ```
pub struct OwnedTransactBuilder<'a> {
    fluree: &'a Fluree,
    ledger: LedgerState,
    core: TransactCore<'a>,
}

impl<'a> OwnedTransactBuilder<'a> {
    /// Create a new builder (called by `Fluree::stage_owned()`).
    pub(crate) fn new(fluree: &'a Fluree, ledger: LedgerState) -> Self {
        Self {
            fluree,
            ledger,
            core: TransactCore::new(),
        }
    }

    // -- Operation setters --

    /// Set the operation to insert JSON-LD data.
    pub fn insert(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::InsertJson(data));
        self
    }

    /// Set the operation to upsert JSON-LD data.
    pub fn upsert(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::UpsertJson(data));
        self
    }

    /// Set the operation to update with WHERE/DELETE/INSERT semantics.
    pub fn update(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::UpdateJson(data));
        self
    }

    /// Set the operation to insert RDF text (Turtle, N-Triples, TriG or
    /// RDF/XML, as `input` says).
    pub fn insert_rdf(mut self, input: RdfInput<'a>) -> Self {
        self.core.set_operation(TransactOperation::InsertRdf(input));
        self
    }

    /// Set the operation to upsert RDF text (Turtle, N-Triples, TriG or
    /// RDF/XML, as `input` says).
    pub fn upsert_rdf(mut self, input: RdfInput<'a>) -> Self {
        self.core.set_operation(TransactOperation::UpsertRdf(input));
        self
    }

    /// Set the operation to insert Turtle data.
    pub fn insert_turtle(self, turtle: &'a str) -> Self {
        self.insert_rdf(RdfInput::turtle(turtle))
    }

    /// Set the operation to upsert Turtle data.
    pub fn upsert_turtle(self, turtle: &'a str) -> Self {
        self.upsert_rdf(RdfInput::turtle(turtle))
    }

    /// Set the operation to a graph sync: make `graph_iri`'s contents
    /// exactly `data`, committing only the delta (see
    /// [`fluree_db_transact::Txn::sync_graph`]).
    pub fn sync_graph(self, graph_iri: &'a str, data: &'a JsonValue) -> Self {
        let graph = GraphSel::Graph(graph_iri.to_string());
        self.sync_graph_payload(graph, GraphPayload::JsonLd(data), false)
    }

    /// [`Self::sync_graph`] for the default graph or a named graph, and any
    /// [`GraphPayload`]. `allow_empty` confirms that an empty RDF payload
    /// clears the graph; a JSON-LD `"@graph": []` payload is taken as meant.
    pub fn sync_graph_payload(
        mut self,
        graph: GraphSel,
        payload: GraphPayload<'a>,
        allow_empty: bool,
    ) -> Self {
        self.core.set_operation(TransactOperation::Graph(GraphOp {
            graph,
            payload,
            write: GraphWrite::Sync { allow_empty },
        }));
        self
    }

    /// Set the operation to an insert of `payload`'s triples into `graph`,
    /// the default graph or one named graph (see
    /// [`Fluree::stage_graph_insert_tracked`]).
    pub fn insert_graph_payload(mut self, graph: GraphSel, payload: GraphPayload<'a>) -> Self {
        self.core.set_operation(TransactOperation::Graph(GraphOp {
            graph,
            payload,
            write: GraphWrite::Insert,
        }));
        self
    }

    /// Set a pre-built transaction IR (bypasses JSON/Turtle parsing).
    ///
    /// This is used for SPARQL UPDATE where the transaction is already
    /// lowered to the IR representation.
    pub fn txn(mut self, txn: Txn) -> Self {
        self.core.set_pre_built_txn(txn);
        self
    }

    /// Attach a follow-up `Txn` staged into the same commit after the primary
    /// (per-row relationship `MERGE … ON MATCH SET`). Requires [`Self::txn`].
    pub fn txn_followup(mut self, txn: Txn) -> Self {
        self.core.set_pre_built_txn_followup(txn);
        self
    }

    // -- Option setters --

    /// Set transaction options (author, context, etc.). A verified identity
    /// recorded earlier with [`Self::server_identity`] is kept unless `opts`
    /// carries its own.
    pub fn txn_opts(mut self, opts: TxnOpts) -> Self {
        self.core.set_txn_opts(opts);
        self
    }

    /// Set commit options (message, author, etc.).
    pub fn commit_opts(mut self, opts: CommitOpts) -> Self {
        self.core.commit_opts = opts;
        self
    }

    /// Override the index configuration.
    pub fn index_config(mut self, config: IndexConfig) -> Self {
        self.core.index_config = Some(config);
        self
    }

    /// Enable tracking with custom options.
    pub fn tracking(mut self, opts: TrackingOptions) -> Self {
        self.core.tracking = Some(opts);
        self
    }

    /// Set policy enforcement for the transaction.
    pub fn policy(mut self, ctx: PolicyContext) -> Self {
        self.core.policy = Some(ctx);
        self
    }

    /// Record the auth-layer-verified caller identity, the value the SHACL
    /// group's `f:overrideControl` gates `opts.validationMode` on.
    ///
    /// This is distinct from the policy context: the policy identity may be
    /// a caller-supplied `opts.identity`, and it never authorizes an
    /// override. Only an auth layer should call this — the server does so
    /// from the verified bearer / credential DID; an embedding application
    /// that verifies identities itself is the auth layer for its deployment.
    /// Left unset, identity-restricted overrides are denied.
    pub fn server_identity(mut self, identity: Option<VerifiedIdentity>) -> Self {
        self.core.set_server_identity(identity);
        self
    }

    // -- Terminal operations --

    /// Validate the builder configuration without executing.
    ///
    /// Returns all accumulated errors at once.
    pub fn validate(&self) -> std::result::Result<(), BuilderErrors> {
        self.core.validate()
    }

    /// Stage + commit the transaction, returning the updated ledger state.
    pub async fn execute(self) -> Result<TransactResult> {
        self.core.validate().map_err(ApiError::Builder)?;

        let index_config = self
            .core
            .index_config
            .clone()
            .unwrap_or_else(crate::server_defaults::default_index_config);
        let store_raw_txn = self.core.txn_opts.store_raw_txn.unwrap_or(false);
        let tracker = self.core.tracker();

        let (staged, txn_type, commit_opts, _) = self
            .fluree
            .stage_core(
                self.ledger,
                self.core,
                &tracker,
                &index_config,
                store_raw_txn,
            )
            .await?;
        self.fluree
            .commit_stage_result(staged, txn_type, commit_opts, &index_config)
            .await
    }

    /// Stage the transaction without committing.
    ///
    /// Returns a [`Staged`] that can be queried and later committed.
    pub async fn stage(self) -> Result<Staged> {
        self.core.validate().map_err(ApiError::Builder)?;

        let index_config = self
            .core
            .index_config
            .clone()
            .unwrap_or_else(crate::server_defaults::default_index_config);
        let tracker = self.core.tracker();

        // No commit follows, so there is no raw transaction to upload.
        let (stage_result, ..) = self
            .fluree
            .stage_core(self.ledger, self.core, &tracker, &index_config, false)
            .await?;
        Ok(Staged {
            view: stage_result.view,
            ns_registry: stage_result.ns_registry,
            graph_delta: stage_result.graph_delta,
        })
    }
}

// ============================================================================
// RefTransactBuilder
// ============================================================================

/// Builder for transactions using a cached [`LedgerHandle`].
///
/// Created via [`Fluree::stage()`]. This is the recommended way to transact
/// in server/application contexts. The handle is borrowed and updated
/// in-place on successful commit, ensuring concurrent readers see the update.
///
/// # Example
///
/// ```ignore
/// let handle = fluree.ledger_cached("mydb:main").await?;
/// let result = fluree.stage(&handle)
///     .insert(&data)
///     .execute().await?;
/// ```
pub struct RefTransactBuilder<'a> {
    fluree: &'a Fluree,
    handle: &'a LedgerHandle,
    core: TransactCore<'a>,
}

impl<'a> RefTransactBuilder<'a> {
    /// Create a new builder (called by `Fluree::stage()`).
    pub(crate) fn new(fluree: &'a Fluree, handle: &'a LedgerHandle) -> Self {
        Self {
            fluree,
            handle,
            core: TransactCore::new(),
        }
    }

    // -- Operation setters --

    /// Set the operation to insert JSON-LD data.
    pub fn insert(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::InsertJson(data));
        self
    }

    /// Set the operation to upsert JSON-LD data.
    pub fn upsert(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::UpsertJson(data));
        self
    }

    /// Set the operation to update with WHERE/DELETE/INSERT semantics.
    pub fn update(mut self, data: &'a JsonValue) -> Self {
        self.core.set_operation(TransactOperation::UpdateJson(data));
        self
    }

    /// Set the operation to insert RDF text (Turtle, N-Triples, TriG or
    /// RDF/XML, as `input` says).
    pub fn insert_rdf(mut self, input: RdfInput<'a>) -> Self {
        self.core.set_operation(TransactOperation::InsertRdf(input));
        self
    }

    /// Set the operation to upsert RDF text (Turtle, N-Triples, TriG or
    /// RDF/XML, as `input` says).
    pub fn upsert_rdf(mut self, input: RdfInput<'a>) -> Self {
        self.core.set_operation(TransactOperation::UpsertRdf(input));
        self
    }

    /// Set the operation to insert Turtle data.
    pub fn insert_turtle(self, turtle: &'a str) -> Self {
        self.insert_rdf(RdfInput::turtle(turtle))
    }

    /// Set the operation to upsert Turtle data.
    pub fn upsert_turtle(self, turtle: &'a str) -> Self {
        self.upsert_rdf(RdfInput::turtle(turtle))
    }

    /// Set the operation to a graph sync: make `graph_iri`'s contents
    /// exactly `data`, committing only the delta (see
    /// [`fluree_db_transact::Txn::sync_graph`]).
    pub fn sync_graph(self, graph_iri: &'a str, data: &'a JsonValue) -> Self {
        let graph = GraphSel::Graph(graph_iri.to_string());
        self.sync_graph_payload(graph, GraphPayload::JsonLd(data), false)
    }

    /// [`Self::sync_graph`] for the default graph or a named graph, and any
    /// [`GraphPayload`]. `allow_empty` confirms that an empty RDF payload
    /// clears the graph; a JSON-LD `"@graph": []` payload is taken as meant.
    pub fn sync_graph_payload(
        mut self,
        graph: GraphSel,
        payload: GraphPayload<'a>,
        allow_empty: bool,
    ) -> Self {
        self.core.set_operation(TransactOperation::Graph(GraphOp {
            graph,
            payload,
            write: GraphWrite::Sync { allow_empty },
        }));
        self
    }

    /// Set the operation to an insert of `payload`'s triples into `graph`,
    /// the default graph or one named graph (see
    /// [`Fluree::stage_graph_insert_tracked`]).
    pub fn insert_graph_payload(mut self, graph: GraphSel, payload: GraphPayload<'a>) -> Self {
        self.core.set_operation(TransactOperation::Graph(GraphOp {
            graph,
            payload,
            write: GraphWrite::Insert,
        }));
        self
    }

    /// Set a pre-built transaction IR (bypasses JSON/Turtle parsing).
    ///
    /// This is used for SPARQL UPDATE where the transaction is already
    /// lowered to the IR representation.
    pub fn txn(mut self, txn: Txn) -> Self {
        self.core.set_pre_built_txn(txn);
        self
    }

    /// Attach a follow-up `Txn` staged into the same commit after the primary
    /// (per-row relationship `MERGE … ON MATCH SET`). Requires [`Self::txn`].
    pub fn txn_followup(mut self, txn: Txn) -> Self {
        self.core.set_pre_built_txn_followup(txn);
        self
    }

    /// Set the operation to a SPARQL UPDATE.
    ///
    /// Unlike [`txn`](Self::txn), the query is parsed and lowered during
    /// `execute()` — under the ledger write lock — so its namespace
    /// allocation and staging share one registry. This avoids the
    /// namespace-conflict retry that pre-lowering against an unlocked
    /// snapshot would require.
    pub fn sparql_update(mut self, sparql: &'a str) -> Self {
        self.core.set_sparql_update(sparql, None);
        self
    }

    /// [`Self::sparql_update`] with variables bound to values; see
    /// [`fluree_db_sparql::substitute_params`].
    pub fn sparql_update_with_params(
        mut self,
        sparql: &'a str,
        params: &'a fluree_db_sparql::ParamMap,
    ) -> Self {
        self.core.set_sparql_update(sparql, Some(params));
        self
    }

    /// Set the operation to a sequential (multi-clause) Cypher write plan.
    /// The driver stages it clause-by-clause under the write lock into one
    /// commit; a trailing RETURN surfaces on
    /// [`TransactResultRef::cypher_return`].
    pub fn cypher_sequential(mut self, input: crate::cypher_seq::CypherSeqInput) -> Self {
        self.core.set_cypher_sequential(input);
        self
    }

    // -- Option setters --

    /// Set transaction options (author, context, etc.). A verified identity
    /// recorded earlier with [`Self::server_identity`] is kept unless `opts`
    /// carries its own.
    pub fn txn_opts(mut self, opts: TxnOpts) -> Self {
        self.core.set_txn_opts(opts);
        self
    }

    /// Set commit options (message, author, etc.).
    pub fn commit_opts(mut self, opts: CommitOpts) -> Self {
        self.core.commit_opts = opts;
        self
    }

    /// Override the index configuration.
    pub fn index_config(mut self, config: IndexConfig) -> Self {
        self.core.index_config = Some(config);
        self
    }

    /// Enable tracking with custom options.
    pub fn tracking(mut self, opts: TrackingOptions) -> Self {
        self.core.tracking = Some(opts);
        self
    }

    /// Set policy enforcement for the transaction.
    pub fn policy(mut self, ctx: PolicyContext) -> Self {
        self.core.policy = Some(ctx);
        self
    }

    /// Record the auth-layer-verified caller identity, the value the SHACL
    /// group's `f:overrideControl` gates `opts.validationMode` on.
    ///
    /// This is distinct from the policy context: the policy identity may be
    /// a caller-supplied `opts.identity`, and it never authorizes an
    /// override. Only an auth layer should call this — the server does so
    /// from the verified bearer / credential DID; an embedding application
    /// that verifies identities itself is the auth layer for its deployment.
    /// Left unset, identity-restricted overrides are denied.
    pub fn server_identity(mut self, identity: Option<VerifiedIdentity>) -> Self {
        self.core.set_server_identity(identity);
        self
    }

    // -- Terminal operations --

    /// Validate the builder configuration without executing.
    pub fn validate(&self) -> std::result::Result<(), BuilderErrors> {
        self.core.validate()
    }

    /// Stage + commit the transaction, updating the handle in-place.
    pub async fn execute(self) -> Result<TransactResultRef> {
        self.fluree.commit_with_handle(self.handle, self.core).await
    }

    /// Dry-run terminal: stage the transaction and produce a
    /// [`StagedCommit`] without writing the commit blob or publishing
    /// to the nameservice.
    ///
    /// Returns the ledger's write guard alongside the staged commit —
    /// the caller holds the guard for the rest of the
    /// build-write-propose cycle and drops it when finished. This is
    /// what consensus-coordinated committers
    /// (e.g. `fluree-db-consensus::RaftCommitter`) use to produce a
    /// commit they then carry through Raft consensus themselves.
    ///
    /// Returns `Ok(None)` for a no-change transaction — a zero-flake
    /// update/upsert, or a graph sync whose payload already matches the
    /// graph — that registers nothing new. Nothing is written and the
    /// write guard is released; the caller reports the unchanged head.
    /// Without this, a no-change sync under consensus would surface as an
    /// `EmptyTransaction` failure instead of `committed: false`.
    pub async fn build_commit(
        self,
    ) -> Result<Option<(LedgerWriteGuard, fluree_db_transact::StagedCommit)>> {
        self.fluree
            .build_commit_with_handle(self.handle, self.core)
            .await
    }
}

// ============================================================================
// Shared commit helpers (used by RefTransactBuilder, GraphTransactBuilder,
// and the branch-graph operations: merge, rebase, revert)
// ============================================================================

/// A pre-parsed transaction operation, ready to be re-staged across the
/// optimistic-path retry loop without re-doing parse work.
/// Move `sid` to the namespace code its prefix has in the table a re-base
/// lands on, when the stage had minted it under a code that table gave to
/// something else.
fn remap_sid(sid: &mut Sid, remap: &HashMap<u16, u16>) {
    if let Some(code) = remap.get(&sid.namespace_code) {
        sid.namespace_code = *code;
    }
}

pub(crate) enum OpPlan<'a> {
    /// RDF text inserted on the direct flake path.
    InsertRdf(RdfInput<'a>),
    /// RDF text staged as templates (an upsert), parsed against whichever
    /// state it is staged on: parsing allocates namespace codes relative to
    /// that state's table.
    Rdf {
        txn_type: TxnType,
        input: RdfInput<'a>,
    },
    /// A SPARQL UPDATE request, parsed and lowered against whichever state
    /// it is staged on — lowering allocates namespace codes relative to
    /// that state's table.
    Sparql(&'a str, Option<&'a fluree_db_sparql::ParamMap>),
    JsonLike {
        txn_type: TxnType,
        txn_json: JsonValue,
    },
    /// A write scoped to one graph (see [`GraphOp`]).
    Graph(GraphOp<'a>),
}

impl<'a> OpPlan<'a> {
    /// Pre-parse a [`TransactOperation`] into an [`OpPlan`].
    pub(crate) fn from_op(op: TransactOperation<'a>) -> Result<Self> {
        match op {
            TransactOperation::InsertRdf(input) => Ok(OpPlan::InsertRdf(input)),
            TransactOperation::UpsertRdf(input) => Ok(OpPlan::Rdf {
                txn_type: TxnType::Upsert,
                input,
            }),
            TransactOperation::Graph(op) => Ok(OpPlan::Graph(op)),
            _ => {
                let txn_type = op.txn_type();
                Ok(OpPlan::JsonLike {
                    txn_type,
                    txn_json: op.to_json()?,
                })
            }
        }
    }
}

impl Fluree {
    /// Acquire the write lock on the cached ledger for `ledger_id`.
    ///
    /// Returns `None` when no ledger manager is configured (embedded use
    /// without a shared cache to protect). Callers in that mode should
    /// fall back to a fresh storage load.
    pub(crate) async fn lock_ledger(
        &self,
        ledger_id: &LedgerId,
    ) -> Result<Option<LedgerWriteGuard>> {
        match self.ledger_manager.as_ref() {
            Some(mgr) => Ok(Some(
                mgr.get_or_load(ledger_id).await?.lock_for_write().await,
            )),
            None => Ok(None),
        }
    }

    /// Acquire write-locked target state for a branch-graph operation, or
    /// fall back to a fresh storage load when no manager is configured.
    ///
    /// Returns the (optional) write guard alongside the target state.
    /// When the guard is `Some`, the state was cloned from the locked
    /// cache; when `None`, it was loaded fresh from storage via
    /// `fallback_store`/`fallback_record`.
    ///
    /// The state is of the activation `fallback_record` names, which the
    /// caller planned from: one cached from before a drop and recreate, or
    /// before an erasure, would stage that plan on other history and
    /// publish it under the record's fence. Such a state is evicted and
    /// loaded again.
    pub(crate) async fn lock_or_load<C>(
        &self,
        ledger_id: &LedgerId,
        fallback_store: C,
        fallback_record: NsRecord,
    ) -> Result<(Option<LedgerWriteGuard>, LedgerState)>
    where
        C: ContentStore + Clone + 'static,
    {
        for _ in 0..2 {
            let write_guard = self.lock_ledger(ledger_id).await?;
            let Some(guard) = write_guard.as_ref() else {
                let state = self
                    .load_queryable_state_with_store(fallback_store, fallback_record)
                    .await?;
                return Ok((None, state));
            };
            let state = guard.clone_state();
            if !other_activation(state.ns_record.as_ref(), &fallback_record) {
                return Ok((write_guard, state));
            }
            drop(write_guard);
            self.disconnect_ledger(ledger_id.as_str()).await;
        }
        Err(ApiError::http(
            409,
            format!("{ledger_id} changed while the operation was prepared; retry it"),
        ))
    }

    /// Finalize a successful commit against the cached [`LedgerHandle`].
    ///
    /// Performs the work every commit path sharing a handle must do — reattach
    /// the binary store for any new snapshot namespaces, sync the cached
    /// binary store, replace the cached state, and trigger background indexing
    /// when needed. Consumes the write guard, releasing the lock before the
    /// (potentially slow) reindex trigger so other writers aren't blocked
    /// behind it.
    pub async fn finalize_commit(
        &self,
        mut write_guard: LedgerWriteGuard,
        new_state: LedgerState,
        commit_t: i64,
        needs_reindex: bool,
    ) -> Result<()> {
        let ledger = write_guard.ledger().clone();

        self.install_committed_state(&mut write_guard, new_state)
            .await?;
        drop(write_guard);

        self.trigger_reindex_if_needed(&ledger, commit_t, needs_reindex)
            .await;

        Ok(())
    }

    /// Install a freshly committed state into the locked cache slot.
    ///
    /// Split out of [`finalize_commit`] so the cached-handle commit path can
    /// keep holding its [`DetachedCacheSlot`] across the install: that path has
    /// emptied the slot for the duration of the commit and must repair it if
    /// any step here fails, which it cannot do once the guard has been consumed.
    async fn install_committed_state(
        &self,
        write_guard: &mut LedgerWriteGuard,
        mut new_state: LedgerState,
    ) -> Result<()> {
        let ledger = write_guard.ledger().clone();

        self.refresh_index(&mut new_state).await?;

        // Sync binary_store BEFORE replacing state so concurrent readers never
        // observe the new state with a stale binary_store.
        ledger.sync_binary_store_from_state(&new_state).await;
        write_guard.replace(new_state);

        Ok(())
    }

    /// Kick background indexing after a commit that crossed the soft
    /// threshold. Call with the write lock already released — the trigger can
    /// be slow and must not block other writers.
    async fn trigger_reindex_if_needed(
        &self,
        ledger: &LedgerHandle,
        commit_t: i64,
        needs_reindex: bool,
    ) {
        if needs_reindex {
            if let IndexingMode::Background(h) = &self.indexing_mode {
                h.trigger(ledger.id(), commit_t).await;
            }
        }
    }

    /// Spawn an async upload of the raw transaction payload when opted-in
    /// and no prior upload is already set on `commit_opts`.
    fn maybe_spawn_txn_upload(
        &self,
        commit_opts: CommitOpts,
        namespace: &StorageNamespace,
        txn_payload: JsonValue,
        store_raw_txn: bool,
    ) -> CommitOpts {
        if commit_opts.raw_txn_upload.is_none() && store_raw_txn {
            let content_store = self.content_store(namespace);
            commit_opts
                .with_content_hash(self.content_hash())
                .with_raw_txn_spawned(content_store, txn_payload)
        } else {
            commit_opts
        }
    }

    /// Stage a builder's request against `ledger_state`.
    ///
    /// The owned builder's `execute()` and `stage()`, the graph builder's
    /// `stage()`, and the cached-handle commits that hold the write lock all
    /// dispatch here, so they cannot stage a payload differently. The
    /// lock-free cached-handle commit pre-parses into an [`OpPlan`] for its
    /// retry loop and stages through [`Self::stage_plan`], whose arms call the
    /// same staging functions.
    ///
    /// Handles pre-built `Txn` IR, pending SPARQL UPDATE text (parsed and
    /// lowered here so the namespace registry built from `ledger_state` IS
    /// the staging registry), and document operations (insert/upsert/
    /// update for JSON-LD or Turtle/TriG).
    pub(crate) async fn stage_core(
        &self,
        ledger_state: LedgerState,
        core: TransactCore<'_>,
        tracker: &Tracker,
        index_config: &IndexConfig,
        store_raw_txn: bool,
    ) -> Result<(StageResult, TxnType, CommitOpts, Option<JsonValue>)> {
        if let Some(input) = core.pre_built_cypher_seq {
            let ledger_id = ledger_state.ledger_id().to_string();
            let outcome = self
                .stage_cypher_sequential(
                    ledger_state,
                    &input.plan,
                    &ledger_id,
                    Some(&input.governance),
                    Some(index_config),
                    core.policy.as_ref(),
                    Some(tracker),
                    input.skolem_txn_id,
                    None,
                )
                .await?;
            // Answer the trailing RETURN against the final virtual state
            // (identical content to the state the commit publishes).
            let cypher_return = match outcome.returned {
                Some(answered) => {
                    let view = crate::GraphDb::from_ledger_state(&answered.final_state);
                    Some(
                        answered
                            .result
                            .to_cypher_json_async(view.as_graph_db_ref())
                            .await
                            .map_err(|e| {
                                ApiError::internal(format!(
                                    "sequential write RETURN formatting: {e}"
                                ))
                            })?,
                    )
                }
                None => None,
            };
            return Ok((
                outcome.stage_result,
                TxnType::Update,
                core.commit_opts,
                cypher_return,
            ));
        }

        if let Some(txn) = core.pre_built_txn {
            let txn_type = txn.txn_type;
            let stage_result = if let Some(followup) = core.pre_built_txn_followup {
                // Per-row relationship MERGE … ON MATCH SET: stage both branches
                // against the locked state and merge into one commit. Either both
                // stage and publish, or an error returns with nothing committed.
                self.stage_pair_from_txns(
                    ledger_state,
                    txn,
                    followup,
                    Some(index_config),
                    core.policy.as_ref(),
                    Some(tracker),
                    None,
                )
                .await?
            } else {
                self.stage_transaction_from_txn(
                    ledger_state,
                    txn,
                    Some(index_config),
                    core.policy.as_ref(),
                    Some(tracker),
                )
                .await?
            };
            return Ok((stage_result, txn_type, core.commit_opts, None));
        }

        if let Some(sparql) = core.pending_sparql {
            let txns = parse_and_lower_sparql_update(
                sparql,
                core.sparql_params,
                &ledger_state.snapshot,
                core.txn_opts,
            )?;
            // A single-op request reports its own type; a multi-op (or
            // empty no-op) request is reported as a generic update.
            let txn_type = match txns.as_slice() {
                [only] => only.txn_type,
                _ => TxnType::Update,
            };
            let stage_result = self
                .stage_transaction_from_txns(
                    ledger_state,
                    txns,
                    Some(index_config),
                    core.policy.as_ref(),
                    Some(tracker),
                )
                .await?;
            return Ok((stage_result, txn_type, core.commit_opts, None));
        }

        let op = core.operation.unwrap(); // safe: validate checks
        let namespace = ledger_state.storage_namespace();
        let tracker_ref = tracker.is_enabled().then_some(tracker);

        // Direct flake path for an RDF text insert (bypass JSON-LD / IR).
        if let TransactOperation::InsertRdf(input) = op {
            let stage_result = self
                .stage_rdf_insert_with_opts(
                    ledger_state,
                    input,
                    core.txn_opts,
                    Some(index_config),
                    tracker_ref,
                    core.policy.as_ref(),
                    None,
                )
                .await?;
            let commit_opts = self.maybe_spawn_txn_upload(
                core.commit_opts,
                &namespace,
                serde_json::Value::String(input.text.to_string()),
                store_raw_txn,
            );
            return Ok((stage_result, TxnType::Insert, commit_opts, None));
        }

        // RDF text upsert: parsed once into templates.
        if let TransactOperation::UpsertRdf(input) = op {
            let commit_opts = self.maybe_spawn_txn_upload(
                core.commit_opts,
                &namespace,
                serde_json::Value::String(input.text.to_string()),
                store_raw_txn,
            );
            let stage_result = self
                .stage_rdf_text_tracked(
                    ledger_state,
                    TxnType::Upsert,
                    input,
                    core.txn_opts,
                    Some(index_config),
                    tracker_ref,
                    core.policy.as_ref(),
                )
                .await?;
            return Ok((stage_result, TxnType::Upsert, commit_opts, None));
        }

        // Graph ops: dedicated staging (graph scope, sync retraction wave).
        // Must be dispatched before the JSON-like fallthrough, which would
        // otherwise stage the payload as a plain default-graph insert.
        if let TransactOperation::Graph(op) = op {
            let stage_result = self
                .stage_graph_op_tracked(
                    ledger_state,
                    &op,
                    core.txn_opts,
                    Some(index_config),
                    tracker_ref,
                    core.policy.as_ref(),
                    None,
                )
                .await?;
            let commit_opts = self.maybe_spawn_txn_upload(
                core.commit_opts,
                &namespace,
                op.payload.raw_txn(),
                store_raw_txn,
            );
            return Ok((stage_result, op.txn_type(), commit_opts, None));
        }

        // JSON-LD operation.
        let txn_type = op.txn_type();
        let txn_json = op.to_json()?;

        let commit_opts = self.maybe_spawn_txn_upload(
            core.commit_opts,
            &namespace,
            txn_json.clone(),
            store_raw_txn,
        );
        let stage_result = self
            .stage_transaction_tracked(
                ledger_state,
                txn_type,
                &txn_json,
                core.txn_opts,
                Some(index_config),
                tracker_ref,
                core.policy.as_ref(),
            )
            .await?;

        Ok((stage_result, txn_type, commit_opts, None))
    }

    /// Stage a pre-parsed [`OpPlan`] against a given [`LedgerState`] — one
    /// iteration of the optimistic-path retry loop.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_plan(
        &self,
        op_plan: &OpPlan<'_>,
        ledger_state: LedgerState,
        txn_opts: TxnOpts,
        commit_opts_base: &CommitOpts,
        tracker_ref: Option<&Tracker>,
        index_config: &IndexConfig,
        policy: Option<&PolicyContext>,
        request: Option<&crate::tx::RequestGovernance>,
    ) -> Result<(StageResult, TxnType, CommitOpts)> {
        let namespace = ledger_state.storage_namespace();
        let store_raw_txn = txn_opts.store_raw_txn.unwrap_or(false);
        match op_plan {
            OpPlan::Sparql(sparql, params) => {
                let txns = parse_and_lower_sparql_update(
                    sparql,
                    *params,
                    &ledger_state.snapshot,
                    txn_opts,
                )?;
                // A single-op request reports its own type; a multi-op (or
                // empty no-op) request is reported as a generic update.
                let txn_type = match txns.as_slice() {
                    [only] => only.txn_type,
                    _ => TxnType::Update,
                };
                let stage_result = self
                    .stage_txns_governed(
                        ledger_state,
                        txns,
                        Some(index_config),
                        policy,
                        tracker_ref,
                        request,
                    )
                    .await?;
                Ok((stage_result, txn_type, commit_opts_base.clone()))
            }
            OpPlan::InsertRdf(input) => {
                let commit_opts = self.maybe_spawn_txn_upload(
                    commit_opts_base.clone(),
                    &namespace,
                    serde_json::Value::String(input.text.to_string()),
                    store_raw_txn,
                );
                let stage_result = self
                    .stage_rdf_insert_with_opts(
                        ledger_state,
                        *input,
                        txn_opts,
                        Some(index_config),
                        tracker_ref,
                        policy,
                        request,
                    )
                    .await?;
                Ok((stage_result, TxnType::Insert, commit_opts))
            }
            OpPlan::Rdf { txn_type, input } => {
                let commit_opts = self.maybe_spawn_txn_upload(
                    commit_opts_base.clone(),
                    &namespace,
                    serde_json::Value::String(input.text.to_string()),
                    store_raw_txn,
                );
                let stage_result = self
                    .stage_rdf_text_governed(
                        ledger_state,
                        *txn_type,
                        *input,
                        txn_opts,
                        Some(index_config),
                        tracker_ref,
                        policy,
                        request,
                    )
                    .await?;
                Ok((stage_result, *txn_type, commit_opts))
            }
            OpPlan::JsonLike { txn_type, txn_json } => {
                let commit_opts = self.maybe_spawn_txn_upload(
                    commit_opts_base.clone(),
                    &namespace,
                    txn_json.clone(),
                    store_raw_txn,
                );
                let stage_result = self
                    .stage_transaction_governed(
                        ledger_state,
                        *txn_type,
                        txn_json,
                        txn_opts,
                        Some(index_config),
                        tracker_ref,
                        policy,
                        request,
                    )
                    .await?;
                Ok((stage_result, *txn_type, commit_opts))
            }
            OpPlan::Graph(op) => {
                let commit_opts = self.maybe_spawn_txn_upload(
                    commit_opts_base.clone(),
                    &namespace,
                    op.payload.raw_txn(),
                    store_raw_txn,
                );
                let stage_result = self
                    .stage_graph_op_tracked(
                        ledger_state,
                        op,
                        txn_opts,
                        Some(index_config),
                        tracker_ref,
                        policy,
                        request,
                    )
                    .await?;
                Ok((stage_result, op.txn_type(), commit_opts))
            }
        }
    }

    /// Stage a [`GraphOp`]: a sync or a graph insert.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_graph_op_tracked(
        &self,
        ledger: LedgerState,
        op: &GraphOp<'_>,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        tracker: Option<&Tracker>,
        policy: Option<&PolicyContext>,
        request: Option<&crate::tx::RequestGovernance>,
    ) -> Result<StageResult> {
        match op.write {
            GraphWrite::Sync { allow_empty } => {
                self.stage_sync_governed(
                    ledger,
                    &op.graph,
                    op.payload,
                    allow_empty,
                    txn_opts,
                    index_config,
                    tracker,
                    policy,
                    request,
                )
                .await
            }
            GraphWrite::Insert => {
                self.stage_graph_insert_governed(
                    ledger,
                    &op.graph,
                    op.payload,
                    txn_opts,
                    index_config,
                    tracker,
                    policy,
                    request,
                )
                .await
            }
        }
    }

    /// Commit a staged result and finalize the cache. Shared tail between
    /// the fast and optimistic paths in [`commit_with_handle`].
    ///
    /// Short-circuits a no-op stage ([`StageResult::is_noop`]) without
    /// touching the cache or triggering indexing.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_and_finalize(
        &self,
        write_guard: LedgerWriteGuard,
        stage_result: StageResult,
        txn_type: TxnType,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
        tally: Option<TrackingTally>,
        cypher_return: Option<JsonValue>,
    ) -> Result<TransactResultRef> {
        let noop = stage_result.is_noop(txn_type);
        let StageResult {
            view,
            ns_registry,
            txn_meta,
            graph_delta,
            ..
        } = stage_result;
        let commit_opts = commit_opts
            .with_txn_meta(txn_meta)
            .with_graph_iris(graph_delta.into_values());
        let staged = view.staged_flakes();
        // A commit that changes what staging depends on beyond its own
        // subjects records no subject set, which the ring reads as touching
        // everything: a stage computed before it stages again rather than
        // re-basing over it unvalidated. That is a shape, the class
        // hierarchy shapes target through, a property's uniqueness
        // declaration (`f:enforceUnique`, which uniqueness reads from the
        // data as well as from a constraints source), or anything in a named
        // graph, where shapes and the ledger's config live. Attachment
        // changes also affect a delete's cascade beyond its own subjects: an
        // upsert can attach an annotation while its unchanged base edge
        // cancels out of the staged flakes, leaving only the annotation
        // subject here.
        let enforce_unique = fluree_vocab::config_iris::ENFORCE_UNIQUE
            .strip_prefix(fluree_vocab::fluree::DB)
            .expect("a Fluree vocabulary IRI");
        let changes_dependencies = staged.iter().any(|flake| {
            use fluree_vocab::namespaces::{FLUREE_DB, RDFS, SHACL};
            flake.g.is_some()
                || fluree_db_core::is_annotation_predicate(&flake.p)
                || flake.p.namespace_code == SHACL
                || matches!(&flake.o, fluree_db_core::FlakeValue::Ref(o) if o.namespace_code == SHACL)
                || (flake.p.namespace_code == RDFS
                    && matches!(flake.p.name.as_ref(), "subClassOf" | "subPropertyOf"))
                || (flake.p.namespace_code == FLUREE_DB
                    && flake.p.name.as_ref() == enforce_unique)
        });
        let touched: Option<Arc<FxHashSet<Sid>>> = (!changes_dependencies
            && staged.len() <= crate::ledger_manager::MAX_FOOTPRINT_FLAKES)
            .then(|| Arc::new(staged.iter().map(|flake| flake.s.clone()).collect()));

        if noop {
            let (base, _) = view.into_parts();
            return Ok(TransactResultRef {
                receipt: fluree_db_transact::CommitReceipt::no_op(base.t()),
                indexing: IndexingStatus {
                    enabled: self.indexing_mode.is_enabled(),
                    needed: false,
                    novelty_size: base.novelty_size(),
                    index_t: base.index_t(),
                    commit_t: base.t(),
                },
                tally,
                cypher_return,
            });
        }

        // Run the commit on its own task and await the handle: the window where
        // the cache slot is empty MUST NOT be cancellable. See
        // [`Fluree::commit_shielded`]. `spawn_shielded` is the target seam:
        // `tokio::spawn` on native, `spawn_local` + oneshot on wasm32, where a
        // bare `tokio::spawn` panics (no runtime) — the same seam rationale as
        // `wasm_compat::spawn_detached`, but with the result awaited.
        // .instrument keeps the caller's span parentage on the spawned tail —
        // a bare spawn would orphan commit-side log events from the request's
        // transact span (request-id linkage).
        let shielded = crate::wasm_compat::spawn_shielded(tracing::Instrument::instrument(
            Self::commit_shielded(
                self.clone(),
                write_guard,
                view,
                ns_registry,
                index_config.clone(),
                commit_opts,
                touched,
            ),
            tracing::Span::current(),
        ));

        let (receipt, indexing) = shielded.await.map_err(|e| {
            // The commit task panicked. Its `DetachedCacheSlot` unwound with
            // it, so the cache is already being repaired out of band.
            ApiError::internal(format!("commit task failed: {e}"))
        })??;

        Ok(TransactResultRef {
            receipt,
            indexing,
            tally,
            cypher_return,
        })
    }

    /// The cancellation-shielded tail of a cached-handle commit: everything
    /// from emptying the cache slot through refilling it.
    ///
    /// Spawned by [`commit_and_finalize`] rather than awaited inline, because
    /// this span must not be cancellable. `LocalCommitter::transact` awaits the
    /// commit inside the HTTP request future and axum drops that future when a
    /// client disconnects (a `tokio::time::timeout` around `execute()` does the
    /// same). Dropping the caller's future mid-window would run the slot's
    /// `Drop`, which releases the write lock *before* its out-of-band reload
    /// lands — handing the genesis placeholder to every reader parked behind
    /// the commit, i.e. silently empty results at `t = 0` until the reload
    /// completes. Spawning means a cancelled caller abandons the *wait* for the
    /// commit, never the commit itself: the slot always runs to completion and
    /// the cache is always refilled. One task spawn is noise next to a commit's
    /// storage writes and nameservice publish.
    ///
    /// [`commit_and_finalize`]: Fluree::commit_and_finalize
    async fn commit_shielded(
        fluree: Fluree,
        write_guard: LedgerWriteGuard,
        view: StagedLedger,
        ns_registry: NamespaceRegistry,
        index_config: IndexConfig,
        commit_opts: CommitOpts,
        touched: Option<Arc<FxHashSet<Sid>>>,
    ) -> Result<(fluree_db_transact::CommitReceipt, IndexingStatus)> {
        let parent = write_guard.state().head_commit_id.clone();
        let pre_us = write_guard.held_for().as_micros() as u64;
        let hold_started = fluree_db_core::clock::Instant::now() - write_guard.held_for();
        let phase = fluree_db_core::clock::Instant::now();
        // Empty the cache slot for the commit window. `view`'s base was cloned
        // from it, so until the cache's copy is gone every `Arc::make_mut` in
        // the commit path copy-on-writes the ledger dictionaries instead of
        // extending them in place. See [`DetachedCacheSlot`].
        let mut slot = DetachedCacheSlot::detach(write_guard, fluree.ledger_manager.clone());
        let detach_us = phase.elapsed().as_micros() as u64;
        let phase = fluree_db_core::clock::Instant::now();

        let (receipt, new_state) = match fluree
            .commit_staged(view, ns_registry, &index_config, commit_opts)
            .await
        {
            Ok(committed) => committed,
            Err(e) => {
                slot.recover(&fluree).await;
                return Err(e);
            }
        };
        let commit_us = phase.elapsed().as_micros() as u64;
        let phase = fluree_db_core::clock::Instant::now();

        let indexing_status = IndexingStatus {
            enabled: fluree.indexing_mode.is_enabled(),
            needed: new_state.should_reindex(&index_config),
            novelty_size: new_state.novelty_size(),
            index_t: new_state.index_t(),
            commit_t: receipt.t,
        };
        let footprint = CommitFootprint {
            t: receipt.t,
            parent,
            id: receipt.commit_id.clone(),
            subjects: touched,
        };

        if let Err(e) = fluree
            .install_committed_state(slot.guard_mut(), new_state)
            .await
        {
            slot.recover(&fluree).await;
            return Err(e);
        }
        // Still under the lock: the footprint lands before any later writer
        // can ask about it.
        slot.guard_mut().ledger().record_commit(footprint);
        tracing::debug!(
            target: "fluree::write_path",
            ledger = %slot.guard_mut().ledger().id(),
            t = receipt.t,
            pre_us,
            detach_us,
            commit_us,
            install_us = phase.elapsed().as_micros() as u64,
            hold_us = hold_started.elapsed().as_micros() as u64,
            "commit"
        );

        // Lock released here, before the (potentially slow) reindex trigger.
        let ledger = slot.refilled();
        fluree
            .trigger_reindex_if_needed(&ledger, receipt.t, indexing_status.needed)
            .await;

        Ok((receipt, indexing_status))
    }

    /// Re-base a stage computed against `(base_t, base_head)` onto the state
    /// the guard now holds, if the commits in between touched nothing the
    /// stage read or wrote.
    ///
    /// Staged flakes name subjects by IRI and only get dictionary ids at
    /// finalize, under the lock, so the flakes themselves are as valid over
    /// the new state as over the old; what has to be re-checked is what the
    /// staging depended on. That is the stage's [`WriteScope`] — bounded to a
    /// subject set, or not — against the footprints of the intervening
    /// commits. The namespace codes the stage allocated against the old table
    /// are re-allocated against the new one: a commit in between may have
    /// given the same code to another prefix, or the same prefix another
    /// code, and every Sid and transaction-metadata namespace code the stage
    /// minted under a moved code is rewritten.
    /// On a pass the flakes are restamped to the new `t` and layered over a
    /// clone of the locked state; on a fail the stage is dropped and `None`
    /// says to stage again under the lock.
    pub(crate) fn rebase_stage(
        guard: &LedgerWriteGuard,
        stage: StageResult,
        base_t: i64,
        base_head: Option<&ContentId>,
    ) -> Option<StageResult> {
        let ledger_id = guard.ledger().id();
        let WriteScope::Subjects(touched) = &stage.scope else {
            tracing::debug!(target: "fluree::write_path", ledger = %ledger_id, base_t, reason = "unbounded", "restage");
            return None;
        };
        let current = guard.state();
        let Some(since) = guard.ledger().subjects_committed_between(
            base_t,
            base_head,
            current.t(),
            current.head_commit_id.as_ref(),
        ) else {
            tracing::debug!(target: "fluree::write_path", ledger = %ledger_id, base_t, current_t = current.t(), reason = "chain unknown", "restage");
            return None;
        };
        // Re-allocate this stage's new namespaces against the current table
        // before anything is compared: the commits in between name subjects
        // under the codes the ledger gave their prefixes, so the stage's
        // subjects have to be compared under those same codes, or a write
        // to one of them under a moved code reads as disjoint.
        let mut ns_registry = NamespaceRegistry::from_db(&current.snapshot);
        let mut remap: HashMap<u16, u16> = HashMap::new();
        let mut allocations: Vec<(&u16, &String)> = stage.ns_registry.delta().iter().collect();
        allocations.sort();
        for (code, prefix) in allocations {
            let now = ns_registry.get_or_allocate(prefix);
            if now == fluree_vocab::namespaces::OVERFLOW {
                tracing::debug!(target: "fluree::write_path", ledger = %ledger_id, base_t, reason = "namespace overflow", "restage");
                return None;
            }
            if now != *code {
                remap.insert(*code, now);
            }
        }
        let touched: std::borrow::Cow<'_, FxHashSet<Sid>> = if remap.is_empty() {
            std::borrow::Cow::Borrowed(touched)
        } else {
            std::borrow::Cow::Owned(
                touched
                    .iter()
                    .cloned()
                    .map(|mut sid| {
                        remap_sid(&mut sid, &remap);
                        sid
                    })
                    .collect(),
            )
        };
        for subjects in &since {
            let (small, large) = if subjects.len() < touched.len() {
                (subjects.as_ref(), &*touched)
            } else {
                (&*touched, subjects.as_ref())
            };
            if small.iter().any(|s| large.contains(s)) {
                tracing::debug!(target: "fluree::write_path", ledger = %ledger_id, base_t, current_t = current.t(), reason = "subject conflict", "restage");
                return None;
            }
        }

        let StageResult {
            view,
            ns_registry: _stale_registry,
            scope,
            mut txn_meta,
            graph_delta,
            sync_graph,
        } = stage;
        let mut view = view;
        let system_txn_meta = view.take_system_txn_meta();
        let (stale_base, mut flakes) = view.into_parts();
        drop(stale_base);
        let new_t = current.t() + 1;
        for flake in &mut flakes {
            flake.t = new_t;
            if !remap.is_empty() {
                remap_sid(&mut flake.s, &remap);
                remap_sid(&mut flake.p, &remap);
                remap_sid(&mut flake.dt, &remap);
                if let fluree_db_core::FlakeValue::Ref(sid) = &mut flake.o {
                    remap_sid(sid, &remap);
                }
            }
        }
        // Metadata is stored separately from the data flakes but uses the
        // same namespace table. Remap its predicates, IRI objects, and typed
        // literal datatypes before the commit envelope is built.
        if !remap.is_empty() {
            for entry in &mut txn_meta {
                if let Some(code) = remap.get(&entry.predicate_ns) {
                    entry.predicate_ns = *code;
                }
                match &mut entry.value {
                    TxnMetaValue::Ref { ns, .. } | TxnMetaValue::TypedLiteral { dt_ns: ns, .. } => {
                        if let Some(code) = remap.get(ns) {
                            *ns = *code;
                        }
                    }
                    TxnMetaValue::String(_)
                    | TxnMetaValue::LangString { .. }
                    | TxnMetaValue::Long(_)
                    | TxnMetaValue::Double(_)
                    | TxnMetaValue::Boolean(_) => {}
                }
            }
        }
        let scope = if remap.is_empty() {
            scope
        } else {
            match scope {
                WriteScope::Subjects(subjects) => WriteScope::Subjects(
                    subjects
                        .into_iter()
                        .map(|mut sid| {
                            remap_sid(&mut sid, &remap);
                            sid
                        })
                        .collect(),
                ),
                other => other,
            }
        };
        tracing::debug!(
            target: "fluree::write_path",
            ledger = %ledger_id,
            base_t,
            current_t = current.t(),
            behind = since.len(),
            remapped_namespaces = remap.len(),
            "rebase"
        );
        // A bounded scope has no named-graph flakes (see `write_scope`), so
        // the graph routing map is empty.
        let mut view = StagedLedger::new(guard.clone_state(), flakes, &HashMap::new()).ok()?;
        for entry in system_txn_meta {
            view.push_system_txn_meta(entry);
        }
        Some(StageResult {
            view,
            ns_registry,
            scope,
            txn_meta,
            graph_delta,
            sync_graph,
        })
    }

    /// Apply an already-built [`StagedCommit`] against the cached handle with
    /// the cache slot detached for the window — the branch-op counterpart of
    /// [`commit_and_finalize`]'s shielded tail, shared by the local merge and
    /// revert apply steps (`apply_merge` / `apply_revert`).
    ///
    /// Those flows stage against a `clone_state()` of the locked cache exactly
    /// like a transact does, so without the detach their `staged.apply()` —
    /// which runs the same `finalize_state_with_base` dictionary `make_mut`s —
    /// deep-clones the dictionaries once per operation. Spawned-and-awaited
    /// for the same reason as [`commit_shielded`]: merge and revert run inside
    /// HTTP request futures (`LocalCommitter::{merge,revert}`), and a client
    /// disconnect mid-window must abandon the wait, never the window.
    ///
    /// Failure repair is [`DetachedCacheSlot::evict`], not `recover`: both
    /// callers roll the nameservice head back (`reset_head`) *after* this
    /// returns `Err`, so reloading here would cache the head that rollback is
    /// about to withdraw.
    ///
    /// [`StagedCommit`]: fluree_db_transact::StagedCommit
    /// [`commit_and_finalize`]: Fluree::commit_and_finalize
    /// [`commit_shielded`]: Fluree::commit_shielded
    pub(crate) async fn apply_staged_detached(
        &self,
        write_guard: LedgerWriteGuard,
        staged: fluree_db_transact::StagedCommit,
    ) -> Result<fluree_db_transact::CommitReceipt> {
        let shielded = crate::wasm_compat::spawn_shielded(tracing::Instrument::instrument(
            Self::apply_staged_shielded(self.clone(), write_guard, staged),
            tracing::Span::current(),
        ));

        shielded.await.map_err(|e| {
            // The apply task panicked. Its `DetachedCacheSlot` unwound with
            // it, so the cache is already being repaired out of band.
            ApiError::internal(format!("branch-op commit task failed: {e}"))
        })?
    }

    /// The cancellation-shielded window of [`apply_staged_detached`]: detach
    /// the cache slot, apply the staged commit (blob writes + head publish +
    /// state finalization), install the result, refill the slot.
    ///
    /// [`apply_staged_detached`]: Fluree::apply_staged_detached
    async fn apply_staged_shielded(
        fluree: Fluree,
        write_guard: LedgerWriteGuard,
        staged: fluree_db_transact::StagedCommit,
    ) -> Result<fluree_db_transact::CommitReceipt> {
        // Resolve the publisher before detaching so a missing publisher fails
        // without ever emptying the slot.
        let publisher = fluree.publisher()?;
        let content_store = fluree.content_store(&write_guard.state().storage_namespace());

        let mut slot = DetachedCacheSlot::detach(write_guard, fluree.ledger_manager.clone());

        let (receipt, new_state) = match staged.apply(&content_store, publisher).await {
            Ok(committed) => committed,
            Err(e) => {
                slot.evict().await;
                return Err(e.into());
            }
        };

        let needs_reindex = new_state.should_reindex(&fluree.index_config);
        if let Err(e) = fluree
            .install_committed_state(slot.guard_mut(), new_state)
            .await
        {
            slot.evict().await;
            return Err(e);
        }

        // Lock released here, before the (potentially slow) reindex trigger.
        let ledger = slot.refilled();
        fluree
            .trigger_reindex_if_needed(&ledger, receipt.t, needs_reindex)
            .await;

        Ok(receipt)
    }

    /// Stage a transaction against a cached ledger handle and return
    /// the staged commit without writing the commit blob or
    /// publishing. The returned `LedgerWriteGuard` is held by the
    /// caller for the duration of the build → write → propose cycle
    /// (and dropped when finished).
    ///
    /// Always takes the fast path (write lock held throughout). The
    /// optimistic retry loop used by `commit_with_handle` doesn't fit
    /// the consensus-mediated flow — a successful build has to remain
    /// valid until the caller's `AdvanceRef` proposal applies, which
    /// requires holding the lock.
    pub(crate) async fn build_commit_with_handle(
        &self,
        ledger: &LedgerHandle,
        core: TransactCore<'_>,
    ) -> Result<Option<(LedgerWriteGuard, fluree_db_transact::StagedCommit)>> {
        core.validate().map_err(ApiError::Builder)?;

        let index_config = core
            .index_config
            .clone()
            .unwrap_or_else(crate::server_defaults::default_index_config);
        let store_raw_txn = core.txn_opts.store_raw_txn.unwrap_or(false);
        let tracker = core.tracker();

        read_dropped_class_tables_before_lock(ledger, &core).await;
        let mut write_guard = ledger.lock_for_write().await;
        // The dry-run/consensus path has no response channel for a trailing
        // Cypher RETURN — callers reject RETURN-carrying sequential
        // statements before submission.
        let (stage_result, txn_type, commit_opts, _cypher_return) = self
            .stage_core(
                write_guard.clone_state_for_staging(),
                core,
                &tracker,
                &index_config,
                store_raw_txn,
            )
            .await?;

        if stage_result.is_noop(txn_type) {
            return Ok(None);
        }
        let StageResult {
            mut view,
            ns_registry,
            txn_meta,
            graph_delta,
            ..
        } = stage_result;
        let mut commit_opts = commit_opts
            .with_txn_meta(txn_meta)
            .with_graph_iris(graph_delta.into_values());

        // Resolve head temporal metadata if it wasn't observed at load time
        // (index == head, no novelty walk): the event-time monotonicity
        // guard and sticky dual-stamp decision in `build_commit` need it.
        // Gated on `None` so it costs nothing once resolved; uses the
        // branch-aware store because a branched ledger's head commit may
        // live in an ancestor's namespace.
        if view.base().head_temporal.is_none() && view.base().head_commit_id.is_some() {
            let store = self
                .content_store_for_record_or_id(
                    view.base().ns_record.as_ref(),
                    &view.base().storage_namespace(),
                )
                .await?;
            view.base_mut()
                .ensure_head_temporal(store.as_ref())
                .await
                .map_err(fluree_db_transact::TransactError::from)?;
            tracing::debug!(ledger = %ledger.id(), "head commit temporal resolved");
        }

        // Resolve the raw-txn CID before invoking the build phase
        // (build_commit is now pure and does no I/O). A pre-resolved
        // `raw_txn_id` (carried e.g. through the Raft queue envelope
        // by a leader that already awaited the upload) wins over a
        // local pending upload — both pointing to the same CID would
        // be redundant work. The result CID ends up referenced by the
        // commit record.
        let mut txn_pin = fluree_db_core::Unpublished::new();
        let txn_id = if let Some(cid) = commit_opts.raw_txn_id.take() {
            // Drop any redundant pending upload — its blob (if it
            // landed) shares the same CID and stays content-addressed.
            commit_opts.raw_txn_upload.take();
            Some(cid)
        } else if let Some(pending) = commit_opts.raw_txn_upload.take() {
            let (cid, pin) = pending.finish().await.map_err(ApiError::from)?;
            tracing::debug!(ledger = %ledger.id(), raw_txn_cid = %cid, "raw txn upload finished");
            if let Some(pin) = pin {
                txn_pin.push(pin);
            }
            Some(cid)
        } else {
            None
        };

        // We hold the write guard for the entire build → propose →
        // apply window, so the staged base IS authoritative. There is
        // no nameservice race to verify against — derive the expected
        // head ref directly from the snapshot we staged on.
        let expected_head_ref =
            view.base()
                .head_commit_id
                .as_ref()
                .map(|cid| fluree_db_nameservice::RefValue {
                    id: Some(cid.clone()),
                    t: view.base().t(),
                });

        // A failed build never deletes the raw-txn blob: it is
        // content-addressed and may be shared with an already-published
        // commit (see `fluree_db_transact::raw_txn_upload`).
        let mut staged = fluree_db_transact::build_commit(
            view,
            ns_registry,
            expected_head_ref,
            txn_id,
            &index_config,
            commit_opts.with_content_hash(self.content_hash()),
        )
        .await
        .map_err(ApiError::from)?;
        staged.pins = txn_pin;
        tracing::debug!(
            ledger = %ledger.id(),
            t = staged.commit.t,
            commit_bytes = staged.commit_bytes.len(),
            referenced_blobs = staged.referenced_bytes.len(),
            "commit record built"
        );

        if tracker.is_enabled() {
            staged.tally = tracker.tally();
        }

        Ok(Some((write_guard, staged)))
    }

    /// Stage and commit a transaction against a cached ledger handle.
    ///
    /// This is the shared logic for `RefTransactBuilder::execute()` and
    /// `GraphTransactBuilder::commit()`.
    pub(crate) async fn commit_with_handle(
        &self,
        ledger: &LedgerHandle,
        mut core: TransactCore<'_>,
    ) -> Result<TransactResultRef> {
        core.validate().map_err(ApiError::Builder)?;

        let index_config = core
            .index_config
            .clone()
            .unwrap_or_else(crate::server_defaults::default_index_config);
        let store_raw_txn = core.txn_opts.store_raw_txn.unwrap_or(false);
        let tracker = core.tracker();

        // Fast path: pre-built Txn IR, Cypher sequences, or policy-gated
        // requests need the write lock held across the entire stage +
        // commit. These inputs can't be safely restaged on retry — a
        // pre-built `Txn` carries internal references — and policy
        // enforcement reads through the state it stages on.
        if core.pre_built_txn.is_some()
            || core.pre_built_cypher_seq.is_some()
            || core.policy.is_some()
        {
            read_dropped_class_tables_before_lock(ledger, &core).await;
            let mut write_guard = ledger.lock_for_write().await;
            let (stage_result, txn_type, commit_opts, cypher_return) = self
                .stage_core(
                    write_guard.clone_state_for_staging(),
                    core,
                    &tracker,
                    &index_config,
                    store_raw_txn,
                )
                .await?;
            return match self
                .commit_and_finalize(
                    write_guard,
                    stage_result,
                    txn_type,
                    commit_opts,
                    &index_config,
                    tracker.tally(),
                    cypher_return,
                )
                .await
            {
                Ok(r) => Ok(r),
                Err(e) if is_retryable_commit_conflict(&e) => {
                    // Fast-path inputs are already consumed and can't be
                    // re-staged in place, so we propagate the error. But
                    // `refresh` first so the cache stops trailing the
                    // durable head — a subsequent request from this same
                    // process will otherwise stay wedged on the same
                    // conflict. Reaching this branch requires an
                    // out-of-this-process writer or out-of-band storage
                    // mutation (see [`is_retryable_commit_conflict`]).
                    // The lock was released inside `commit_and_finalize`,
                    // so `refresh` can re-acquire it without deadlock.
                    if let Err(refresh_err) =
                        self.refresh(ledger.id(), RefreshOpts::default()).await
                    {
                        tracing::warn!(
                            error = %refresh_err,
                            "refresh after fast-path commit conflict failed"
                        );
                    }
                    Err(e)
                }
                Err(e) => Err(e),
            };
        }

        // Optimistic path: stage outside the lock against a snapshot, then
        // acquire the lock for the commit. If the cached state moved between
        // snapshot and lock, the stage is re-based over the commits in
        // between when none of them touched its subjects
        // ([`Self::rebase_stage`]), and otherwise staged again under the
        // held lock. Under steady contention the state has always moved —
        // the lock is FIFO and some commit is always in flight at snapshot
        // time — so the re-base is what keeps the lock hold down to the
        // commit itself. Later attempts take the lock first and stage under
        // it; they are for commit conflicts that `refresh` heals.
        let op_plan = match core.pending_sparql.take() {
            Some(sparql) => OpPlan::Sparql(sparql, core.sparql_params),
            None => OpPlan::from_op(core.operation.take().unwrap())?, // safe: validate checks
        };
        let txn_opts = core.txn_opts;
        let commit_opts_base = core.commit_opts;
        let tracker_ref = tracker.is_enabled().then_some(&tracker);

        const MAX_RETRIES: usize = 16;
        let attempts_span = tracing::debug_span!("txn_attempts", attempts = tracing::field::Empty);
        let committed = async {
            let mut attempt = 0;
            loop {
                tracing::Span::current().record("attempts", attempt + 1);
                let (write_guard, stage_result, txn_type, commit_opts) = if attempt == 0 {
                    let snapshot_started = fluree_db_core::clock::Instant::now();
                    let snap = ledger.snapshot().await;
                    let snapshot_us = snapshot_started.elapsed().as_micros() as u64;
                    let base_t = snap.t;
                    let base_head_id = snap.head_commit_id.clone();
                    let ledger_state = snap.to_ledger_state();

                    let stage_started = fluree_db_core::clock::Instant::now();
                    let (stage_result, txn_type, commit_opts) = self
                        .stage_plan(
                            &op_plan,
                            ledger_state,
                            txn_opts.clone(),
                            &commit_opts_base,
                            tracker_ref,
                            &index_config,
                            None,
                            None,
                        )
                        .await?;
                    let stage_us = stage_started.elapsed().as_micros() as u64;
                    if let Some(gate) = ledger.take_stage_gate() {
                        gate.park().await;
                    }

                    let lock_started = fluree_db_core::clock::Instant::now();
                    let mut write_guard = ledger.lock_for_write().await;
                    tracing::debug!(
                        target: "fluree::write_path",
                        ledger = %ledger.id(),
                        base_t,
                        snapshot_us,
                        stage_us,
                        lock_wait_us = lock_started.elapsed().as_micros() as u64,
                        "staged"
                    );
                    let unchanged = write_guard.state().t() == base_t
                        && write_guard.state().head_commit_id.as_ref() == base_head_id.as_ref();
                    if unchanged {
                        ledger.note_write_path(WritePath::Direct);
                        tracing::debug!(target: "fluree::write_path", ledger = %ledger.id(), base_t, "direct");
                        (write_guard, stage_result, txn_type, commit_opts)
                    } else if let Some(rebased) = Self::rebase_stage(
                        &write_guard,
                        stage_result,
                        base_t,
                        base_head_id.as_ref(),
                    ) {
                        ledger.note_write_path(WritePath::Rebased);
                        (write_guard, rebased, txn_type, commit_opts)
                    } else {
                        ledger.note_write_path(WritePath::Restaged);
                        let (stage_result, txn_type, commit_opts) = self
                            .stage_plan(
                                &op_plan,
                                write_guard.clone_state_for_staging(),
                                txn_opts.clone(),
                                &commit_opts_base,
                                tracker_ref,
                                &index_config,
                                None,
                                None,
                            )
                            .await?;
                        (write_guard, stage_result, txn_type, commit_opts)
                    }
                } else {
                    let mut write_guard = ledger.lock_for_write().await;
                    let (stage_result, txn_type, commit_opts) = self
                        .stage_plan(
                            &op_plan,
                            write_guard.clone_state_for_staging(),
                            txn_opts.clone(),
                            &commit_opts_base,
                            tracker_ref,
                            &index_config,
                            None,
                            None,
                        )
                        .await?;
                    (write_guard, stage_result, txn_type, commit_opts)
                };

                match self
                    .commit_and_finalize(
                        write_guard,
                        stage_result,
                        txn_type,
                        commit_opts,
                        &index_config,
                        tracker.tally(),
                        None,
                    )
                    .await
                {
                    Ok(r) => return Ok(r),
                    Err(e) if is_retryable_commit_conflict(&e) => {
                        if attempt + 1 == MAX_RETRIES {
                            return Err(ApiError::commit_contention(MAX_RETRIES, e));
                        }
                        // The cached writer state agreed with our snapshot under
                        // the lock yet `commit_staged` still failed — the cache
                        // and durable head moved out of sync from outside this
                        // committer (see [`is_retryable_commit_conflict`]).
                        // Reconcile via `refresh` and retry against the healed
                        // cache; `commit_and_finalize` has already dropped the
                        // write guard, so `refresh` can re-acquire it.
                        tracing::warn!(
                            attempt,
                            error = %e,
                            "commit conflict under matching snapshot; reconciling and retrying"
                        );
                        if let Err(refresh_err) =
                            self.refresh(ledger.id(), RefreshOpts::default()).await
                        {
                            tracing::warn!(
                                attempt,
                                error = %refresh_err,
                                "refresh during commit-conflict retry failed; retrying anyway"
                            );
                        }
                        attempt += 1;
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        tracing::Instrument::instrument(committed, attempts_span).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlureeBuilder;
    use serde_json::json;

    // ========================================================================
    // Validation tests
    // ========================================================================

    #[test]
    fn test_transact_core_missing_operation() {
        let core = TransactCore::new();
        let result = core.validate();
        assert!(result.is_err());
        let errs = result.unwrap_err();
        assert_eq!(errs.0.len(), 1);
        assert!(matches!(
            &errs.0[0],
            BuilderError::Missing {
                field: "operation",
                ..
            }
        ));
    }

    #[test]
    fn test_transact_core_double_operation_conflict() {
        let json1 =
            json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:a", "ex:name": "Alice"});
        let json2 =
            json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:b", "ex:name": "Bob"});
        let mut core = TransactCore::new();
        core.set_operation(TransactOperation::InsertJson(&json1));
        core.set_operation(TransactOperation::UpsertJson(&json2));
        let result = core.validate();
        assert!(result.is_err());
        let errs = result.unwrap_err();
        assert!(errs.0.iter().any(|e| matches!(
            e,
            BuilderError::Conflict {
                field: "operation",
                ..
            }
        )));
    }

    #[test]
    fn test_transact_core_valid_insert() {
        let json =
            json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:a", "ex:name": "Alice"});
        let mut core = TransactCore::new();
        core.set_operation(TransactOperation::InsertJson(&json));
        let result = core.validate();
        assert!(result.is_ok());
    }

    // ========================================================================
    // OwnedTransactBuilder validation tests
    // ========================================================================

    #[tokio::test]
    async fn test_owned_builder_missing_operation() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let result = fluree.stage_owned(ledger).execute().await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().status_code(), 400);
    }

    #[tokio::test]
    async fn test_owned_builder_double_operation() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data1 = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let data2 = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:b", "ex:name": "Bob"}]});

        let result = fluree
            .stage_owned(ledger)
            .insert(&data1)
            .upsert(&data2)
            .execute()
            .await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().status_code(), 400);
    }

    // ========================================================================
    // Integration tests
    // ========================================================================

    #[tokio::test]
    async fn test_owned_builder_insert() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let result = fluree.stage_owned(ledger).insert(&data).execute().await;
        assert!(result.is_ok());
        let txn_result = result.unwrap();
        assert_eq!(txn_result.receipt.t, 1);
    }

    #[tokio::test]
    async fn test_owned_builder_upsert() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let result = fluree.stage_owned(ledger).upsert(&data).execute().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_owned_builder_with_commit_opts() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let result = fluree
            .stage_owned(ledger)
            .insert(&data)
            .commit_opts(CommitOpts::default())
            .execute()
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_owned_builder_equivalence_with_convenience() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Via convenience method
        let ledger1 = fluree.create_ledger("testdb1").await.unwrap();
        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let result1 = fluree.insert(ledger1, &data).await.unwrap();

        // Via builder
        let ledger2 = fluree.create_ledger("testdb2").await.unwrap();
        let result2 = fluree
            .stage_owned(ledger2)
            .insert(&data)
            .execute()
            .await
            .unwrap();

        // Both should succeed at t=1
        assert_eq!(result1.receipt.t, 1);
        assert_eq!(result2.receipt.t, 1);
    }

    #[tokio::test]
    async fn test_owned_builder_stage_without_commit() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let staged = fluree.stage_owned(ledger).insert(&data).stage().await;
        assert!(staged.is_ok());
        let staged = staged.unwrap();
        assert!(staged.view.has_staged());
    }

    #[tokio::test]
    async fn test_owned_builder_execute_pre_built_txn_ir() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        // Seed data at t=1
        let seed = json!({
            "insert": [{
                "@id": "http://example.org/a",
                "http://example.org/seq": 1
            }]
        });
        let seeded = fluree
            .stage_owned(ledger)
            .insert(&seed)
            .execute()
            .await
            .unwrap();
        assert_eq!(seeded.receipt.t, 1);

        // Build a SPARQL UPDATE Txn IR (Modify) and execute via stage_owned().txn(txn).execute().
        // This must NOT panic (regression for OwnedTransactBuilder::execute unwrap bug).
        let sparql_update = r"
            INSERT { <http://example.org/counter> <http://example.org/next> ?next }
            WHERE  {
              <http://example.org/a> <http://example.org/seq> ?n .
              BIND((?n + 1) AS ?next)
            }
        ";
        let parsed = fluree_db_sparql::parse_sparql(sparql_update);
        assert!(
            !parsed.has_errors(),
            "SPARQL parse failed: {:?}",
            parsed.diagnostics
        );
        let ast = parsed.ast.expect("expected SPARQL AST");

        let mut ns = NamespaceRegistry::from_db(&seeded.ledger.snapshot);
        let txn = fluree_db_transact::lower_sparql_update_ast(&ast, &mut ns, TxnOpts::default())
            .expect("lower SPARQL UPDATE AST to Txn IR");

        let result = fluree
            .stage_owned(seeded.ledger)
            .txn(txn)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.receipt.t, 2);
    }

    #[tokio::test]
    async fn test_owned_builder_validate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("testdb").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});

        // Valid builder
        let builder = fluree.stage_owned(ledger).insert(&data);
        assert!(builder.validate().is_ok());
    }

    #[tokio::test]
    async fn test_ref_builder_insert() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();
        let handle = fluree.ledger_cached("testdb:main").await.unwrap();

        let data = json!({"@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}]});
        let result = fluree.stage(&handle).insert(&data).execute().await;
        assert!(result.is_ok());
        let txn_result = result.unwrap();
        assert_eq!(txn_result.receipt.t, 1);

        // Handle should be updated
        let snapshot = handle.snapshot().await;
        assert_eq!(snapshot.t, 1);
    }

    /// A revert or merge plans from the branch's record and stages on the
    /// state [`Fluree::lock_or_load`] returns. Each evicts the branch first,
    /// but a load racing a drop and recreate can cache the old ledger's state
    /// again after that: it is not staged on, the new ledger is loaded, and
    /// nothing of the old one lands in it.
    #[tokio::test]
    async fn the_state_staged_on_is_the_activation_the_record_names() {
        let dir = tempfile::tempdir().unwrap();
        let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
            .without_indexing()
            .build()
            .unwrap();
        let id = "t/recreated:main";
        let insert = |subject: &'static str| {
            let fluree = &fluree;
            async move {
                fluree
                    .graph(id)
                    .transact()
                    .insert(&json!({
                        "@id": format!("http://example.org/{subject}"),
                        "http://example.org/n": 1
                    }))
                    .commit()
                    .await
                    .unwrap();
            }
        };
        let ledger_id = LedgerId::parse(id).unwrap();
        // The old ledger's state, cached as a racing load would leave it.
        let cache_stale = |stale: LedgerState| {
            let fluree = &fluree;
            let ledger_id = &ledger_id;
            async move {
                fluree
                    .lock_ledger(ledger_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .replace(stale);
            }
        };
        fluree.create_ledger("t/recreated").await.unwrap();
        insert("old1").await;
        insert("old2").await;
        insert("old3").await;
        let stale = fluree
            .lock_ledger(&ledger_id)
            .await
            .unwrap()
            .unwrap()
            .clone_state();
        fluree
            .drop_ledger("t/recreated", crate::DropMode::Soft)
            .await
            .unwrap();
        fluree.create_ledger("t/recreated").await.unwrap();
        insert("new1").await;
        insert("new2").await;

        cache_stale(stale.clone()).await;
        let record = fluree.nameservice().lookup(id).await.unwrap().unwrap();
        let store = fluree.content_store(&record.storage_namespace());
        let (guard, state) = fluree
            .lock_or_load(&ledger_id, store, record.clone())
            .await
            .unwrap();
        assert!(guard.is_some());
        assert_eq!(state.t(), 2);
        assert_eq!(state.ns_record.as_ref().unwrap().fence, record.fence);
        drop(guard);

        // And through a revert, the old state cached again.
        cache_stale(stale).await;
        fluree
            .revert_commit(
                "t/recreated",
                "main",
                crate::CommitRef::T(2),
                crate::ConflictStrategy::Abort,
            )
            .await
            .unwrap();
        let record = fluree.nameservice().lookup(id).await.unwrap().unwrap();
        assert_eq!(
            record.commit_t, 3,
            "the revert followed the new ledger's head"
        );
        let subjects = fluree
            .query_connection(&json!({
                "from": id,
                "select": "?s",
                "where": {"@id": "?s", "http://example.org/n": 1}
            }))
            .await
            .unwrap();
        let ledger = fluree.ledger(id).await.unwrap();
        let subjects = subjects.to_jsonld(&ledger.snapshot).unwrap().to_string();
        assert!(!subjects.contains("old"), "{subjects}");
        assert!(subjects.contains("new1"), "{subjects}");
        assert!(!subjects.contains("new2"), "{subjects}");
    }
}
