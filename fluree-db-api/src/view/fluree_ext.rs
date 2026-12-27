//! Fluree extension methods for view construction
//!
//! Provides convenience methods on `Fluree` for loading and wrapping views.

use fluree_db_core::VerifiedIdentity;
use std::sync::Arc;

use crate::cross_ledger::ModelHeads;
use crate::view::{GraphDb, ReasoningModePrecedence};
use crate::{
    config_resolver, time_resolve, ApiError, Fluree, GovernanceOptions, LedgerHandle, LedgerView,
    Result, TimeSpec,
};
use fluree_db_binary_index::{BinaryIndexStore, HeadGraphNames};
use fluree_db_core::ids::GraphId;
use fluree_db_core::{
    ContentId, ContentStore, DictNovelty, GraphSel, IndexType, LedgerId, LedgerRef, TargetLedger,
    DEFAULT_GRAPH_ID,
};
use fluree_db_query::ir::ReasoningModes;
use fluree_db_query::BinaryRangeProvider;
use tracing::Instrument;

// ============================================================================
// View Loading
// ============================================================================

/// The ledgers one dataset has loaded, by ledger and time.
///
/// Every source of a dataset that names a ledger at one time reads one load
/// of it ([`Fluree::load_graph_db_in_dataset`]), so the graphs a dataset takes from one
/// ledger share that load's binary index store and dictionary novelty, as the
/// members of a ledger's union default graph and of a within-ledger `FROM`
/// dataset do. The index lanes read several graphs as one ledger only when
/// they share both (`ExecutionContext::index_scope`).
///
/// Loading each source on its own gave each graph a store of its own wherever
/// the ledger cache did not serve the load (a `t` below the head; a
/// connection built `without_ledger_caching`, as the CLI's is), and could read
/// one ledger at two `t`s when a commit landed between two loads.
///
/// Keyed by the parsed [`LedgerId`], so `ledger` and `ledger:main` are one
/// ledger here.
///
/// It also holds the head each model ledger is read at: the first member to
/// read a model captures its head, and every other member reads it there.
#[derive(Default)]
pub(crate) struct LedgerLoads {
    loads: Vec<(LedgerId, Option<TimeSpec>, GraphDb)>,
    model_heads: Arc<ModelHeads>,
}

impl LedgerLoads {
    fn get(&self, ledger_id: &LedgerId, spec: Option<&TimeSpec>) -> Option<GraphDb> {
        self.loads
            .iter()
            .find(|(id, at, _)| id == ledger_id && at.as_ref() == spec)
            .map(|(_, _, view)| view.clone())
    }

    fn insert(&mut self, ledger_id: LedgerId, spec: Option<&TimeSpec>, view: &GraphDb) {
        self.loads.push((ledger_id, spec.cloned(), view.clone()));
    }

    /// The model heads the members so far have captured.
    pub(crate) fn model_heads(&self) -> &Arc<ModelHeads> {
        &self.model_heads
    }

    /// Keep the model heads `view` captured. One already kept stays.
    pub(crate) fn keep_model_heads(&mut self, view: &GraphDb) {
        let policy_schema = view.policy_schema_heads.iter().flat_map(|h| h.iter());
        for (model, head) in view
            .cross_ledger_resolved_heads()
            .iter()
            .chain(policy_schema)
        {
            if !self.model_heads.contains_key(model) {
                Arc::make_mut(&mut self.model_heads).insert(model.clone(), head.clone());
            }
        }
    }
}

/// A view of a cached handle's head, with its binary store attached.
/// The drops the cached head `snap` knows, for a view below its index.
fn head_drops(snap: &LedgerView) -> Option<fluree_db_ledger::HeadDrops<'_>> {
    fluree_db_ledger::HeadDrops::of(snap.head_commit_id.as_ref(), &snap.snapshot.graph_registry)
}

/// A model ledger and the version of it a governed source's view reads.
pub(crate) type ModelVersion = (fluree_db_core::LedgerId, crate::cross_ledger::ModelHead);

/// What a result is formatted against: the ledger or graph source it came
/// from, without its config. It has no policy to query under, so it lends only
/// the [`GraphDbRef`](fluree_db_core::GraphDbRef) a formatter reads, never a
/// view to query.
pub(crate) struct FormattingView(GraphDb);

impl FormattingView {
    pub(crate) fn as_graph_db_ref(&self) -> fluree_db_core::GraphDbRef<'_> {
        self.0.as_graph_db_ref()
    }
}

fn graph_db_from_cached_head(snap: LedgerView) -> GraphDb {
    let binary_store = snap.binary_store.clone();
    let ledger = snap.to_ledger_state();
    let view = GraphDb::from_ledger_state(&ledger);
    match binary_store {
        Some(store) => view.with_binary_store(store),
        None => view,
    }
}

impl Fluree {
    /// Parse a ledger-position string (`[urn:fluree:]name[:branch][#graph]`)
    /// for a loader that takes the time as an argument, so a `@` pin in the
    /// text is refused rather than silently read at head.
    ///
    /// The graph is a keyword (`txn-meta`, `config`, `default`) or an absolute
    /// graph IRI ([`GraphSel`]).
    fn parse_unpinned(ledger_id: &str) -> Result<LedgerRef> {
        let address = LedgerRef::parse(ledger_id)?;
        if address.at().is_some() {
            return Err(ApiError::invalid_query(format!(
                "'{ledger_id}' carries a time pin, which this call does not take; \
                 pass the time separately (db_at / graph_at)"
            )));
        }
        Ok(address)
    }

    /// Apply a graph selection to a loaded view: one graph of the view's
    /// ledger.
    ///
    /// A keyword selects its reserved slot. An IRI selects the graph the
    /// registry holds under exactly that IRI (reserved slots included: a
    /// branch inherits its source's `urn:fluree:<source>#config` entry), else
    /// this ledger's own `urn:fluree:<id>#config` / `#txn-meta`. Any other IRI
    /// is a graph the ledger does not have: a 404, not an internal error.
    ///
    /// Re-scopes the view's `Db.range_provider` and sets `view.graph_id` so
    /// both range queries and binary scans use the same graph.
    fn select_graph(view: GraphDb, sel: &GraphSel) -> Result<GraphDb> {
        let g_id: GraphId = {
            let names =
                HeadGraphNames::new(&view.snapshot.graph_registry, view.binary_store.as_deref());
            TargetLedger::new(&view.snapshot.ledger_id, &names)
                .graph(sel)
                .map_err(ApiError::from)?
                .g_id
        };
        Self::select_graph_id(view, g_id)
    }

    /// Re-scope a view to a graph id already resolved against its ledger.
    ///
    /// A graph dropped as of the view is not there to select: a 404, saying
    /// so when the view is from before the drop, whose history it took.
    pub(crate) fn select_graph_id(mut view: GraphDb, g_id: GraphId) -> Result<GraphDb> {
        let registry = &view.snapshot.graph_registry;
        if g_id != DEFAULT_GRAPH_ID && !registry.visible_at(g_id, view.t) {
            let iri = registry.iri_for_graph_id(g_id).unwrap_or_default();
            return Err(ApiError::GraphNotFound(
                match registry.drop_after(g_id, view.t) {
                    Some(floor) => format!(
                        "graph <{iri}> was dropped at t={floor}; what it held as of t={} is no \
                         longer queryable",
                        view.t
                    ),
                    None => format!("graph <{iri}> was dropped and does not exist"),
                },
            ));
        }
        if g_id != DEFAULT_GRAPH_ID && view.binary_store.is_some() && view.dict_novelty.is_some() {
            let store = view.binary_store.clone().unwrap();
            let dict_novelty = view.dict_novelty.clone().unwrap();
            let runtime_small_dicts = view.runtime_small_dicts.clone().unwrap_or_else(|| {
                crate::runtime_dicts::build_runtime_small_dicts(&store, view.novelty.as_ref())
            });
            let provider = BinaryRangeProvider::new(
                store,
                dict_novelty,
                runtime_small_dicts,
                view.snapshot.shared_namespaces(),
            );
            let mut db = (*view.snapshot).clone();
            db.range_provider = Some(Arc::new(provider));
            view.snapshot = Arc::new(db);
        }

        Ok(view.with_graph_id(g_id))
    }

    /// Read the config graph (g_id=2) and attach effective config to the view.
    ///
    /// This is called after graph selection so the resolved config reflects
    /// the correct per-graph overrides. Returns the view unchanged if the
    /// config graph is empty.
    ///
    /// Note: Reasoning defaults are NOT applied here — they are applied at
    /// query preparation by [`complete_config_defaults`](Self::complete_config_defaults),
    /// via `config_resolver::merge_reasoning()`, which applies override
    /// control against whatever server-verified identity the caller supplies.
    pub(crate) async fn resolve_and_attach_config(&self, view: GraphDb) -> Result<GraphDb> {
        if view.config_is_resolved() {
            return Ok(view);
        }
        // A read failure must never become an unrestricted policy view.
        // Resolved through the same marker-keyed cache the write path uses:
        // query preparation completes config defaults on every view that
        // arrives without them, which for the ledger-scoped server routes is
        // every request, and a configured ledger would otherwise pay the full
        // config-graph read each time. The cache serves a value only on an
        // exact `config_write_t` match at head, so a stale read is not
        // possible; a miss costs the resolve this used to do unconditionally.
        // `view.novelty()` is passed explicitly because a read view's overlay
        // may be a composed reasoning overlay rather than a bare `Novelty`, in
        // which case the resolver's own downcast would find no marker and
        // silently stop caching.
        let config = crate::policy_view::resolve_ledger_config_cached(
            self,
            &view.snapshot,
            &*view.overlay,
            view.novelty().map(|n| &**n),
            view.t,
        )
        .await?;

        let Some(config) = config else {
            let mut view = view;
            view.config_absent = true;
            return Ok(view);
        };

        // Resolve effective config for this view's graph
        let graph_iri = super::graph_policy::config_graph_iri(&view.snapshot, view.graph_id);
        let resolved = config_resolver::resolve_effective_config(&config, graph_iri);

        // Pre-resolve `f:rulesSource` to a local graph id so the
        // datalog rule extractor scans the configured graph rather
        // than the query graph. Identity-independent, so done here
        // and not in apply_config_datalog (override gates affect
        // *whether* datalog runs, not where rules live).
        //
        // Cross-ledger references (`f:ledger` set) skip this path
        // and dispatch through the cross-ledger resolver at query
        // time. Misconfigured same-ledger references (unknown
        // graph IRI, or unsupported `GraphSourceRef` dimensions
        // like `f:atT` / `f:trustPolicy` / `f:rollbackGuard`) fail
        // here — silently dropping a configured rules source would
        // let a typo or premature feature use silently disable
        // governance the operator believed to be in effect.
        let rules_source_g_id =
            resolve_local_rules_source_g_id(resolved.datalog.as_ref(), &view.snapshot, view.t)?;

        Ok(view
            .with_ledger_config(config)
            .with_resolved_config(resolved)
            .with_rules_source_g_id(rules_source_g_id))
    }

    /// Load the current view (immutable snapshot) from a ledger.
    ///
    /// Uses the connection-level ledger cache when available (check cache first,
    /// load + cache if not present). Falls back to a fresh load when caching
    /// is disabled.
    ///
    /// This is the internal loading method. For the public API, use
    /// [`graph()`](Self::graph) which returns a lazy [`Graph`](crate::Graph) handle.
    pub(crate) async fn load_graph_db_impl(
        &self,
        ledger_id: &str,
        include_default_context: bool,
    ) -> Result<GraphDb> {
        // This is the multi-second phase between a request span and
        // query_prepare on cold ledgers (commit/novelty load + binary index
        // attach) — span it so traces can attribute that gap.
        let span = tracing::debug_span!(
            "ledger_view_load",
            ledger_id = ledger_id,
            cold_binary_store = tracing::field::Empty,
        );
        async move {
            let span = tracing::Span::current();
            self.load_graph_db_inner(ledger_id, include_default_context, &span)
                .await
        }
        .instrument(span)
        .await
    }

    async fn load_graph_db_inner(
        &self,
        ledger_id: &str,
        include_default_context: bool,
        span: &tracing::Span,
    ) -> Result<GraphDb> {
        let handle = self.ledger_cached(ledger_id).await?;
        self.graph_db_of_head(&handle, include_default_context, span)
            .await
    }

    /// A view of `handle`'s head: the loaded state, with its binary index
    /// store attached when the load did not attach it (a `Fluree` with no
    /// ledger cache), and the ledger's default context when asked for.
    async fn graph_db_of_head(
        &self,
        handle: &LedgerHandle,
        include_default_context: bool,
        span: &tracing::Span,
    ) -> Result<GraphDb> {
        let mut snapshot = handle.snapshot().await;

        // If no binary store attached but nameservice has an index address,
        // load the BinaryIndexStore and attach BinaryRangeProvider.
        // This handles the non-cached path (FlureeBuilder::file() without ledger_manager).
        if snapshot.binary_store.is_none() {
            if let Some(index_cid) = snapshot
                .ns_record
                .as_ref()
                .and_then(|r| r.index_head_id.as_ref())
                .cloned()
            {
                span.record("cold_binary_store", true);
                // Branch-aware store so leaf/branch/history blobs inherited
                // from the source branch namespace resolve on a fresh branch.
                let cs = self
                    .content_store_for_record_or_id(
                        snapshot.ns_record.as_ref(),
                        &snapshot.storage_namespace(),
                    )
                    .await?;
                let bytes = cs
                    .get(&index_cid)
                    .await
                    .map_err(|e| ApiError::internal(format!("read index root: {e}")))?;
                let mut store = BinaryIndexStore::load_from_root_bytes(
                    cs,
                    &bytes,
                    Some(Arc::clone(&self.leaflet_cache)),
                )
                .await
                .map_err(|e| ApiError::internal(format!("load binary index: {e}")))?;

                // Sync namespace codes between store and snapshot (bimap validation).
                crate::ns_helpers::sync_store_and_snapshot_ns(
                    &mut store,
                    Arc::make_mut(&mut snapshot.snapshot),
                )?;

                let arc_store = Arc::new(store);
                let dn = snapshot.dict_novelty.clone();
                let runtime_small_dicts = crate::runtime_dicts::build_runtime_small_dicts(
                    &arc_store,
                    Some(&snapshot.novelty),
                );
                let provider = BinaryRangeProvider::new(
                    Arc::clone(&arc_store),
                    dn,
                    Arc::clone(&runtime_small_dicts),
                    snapshot.snapshot.shared_namespaces(),
                );
                Arc::make_mut(&mut snapshot.snapshot).range_provider = Some(Arc::new(provider));
                snapshot.binary_store = Some(arc_store);
                snapshot.runtime_small_dicts = runtime_small_dicts;
            }
        }

        // Default context is loaded lazily on the opt-in path only. The
        // plain `db()` route returns a view with `default_context = None`
        // so query parsing sees no auto-injection unless the caller went
        // through `db_with_default_context`.
        let default_context = if include_default_context {
            match snapshot.ns_record.as_ref() {
                Some(record) => self.load_default_context_blob(record).await.ok().flatten(),
                None => None,
            }
        } else {
            None
        };

        let binary_store = snapshot.binary_store.clone();
        let ledger = snapshot.to_ledger_state();
        let view = GraphDb::from_ledger_state(&ledger).with_default_context(default_context);
        Ok(match binary_store {
            Some(store) => view.with_binary_store(store),
            None => view,
        })
    }

    /// Load a view at current head (no default context injection).
    pub(crate) async fn load_graph_db(&self, ledger_id: &str) -> Result<GraphDb> {
        self.load_graph_db_impl(ledger_id, false).await
    }

    /// Load a view at current head with the ledger's default context attached.
    pub(crate) async fn load_graph_db_with_default_context(
        &self,
        ledger_id: &str,
    ) -> Result<GraphDb> {
        self.load_graph_db_impl(ledger_id, true).await
    }

    /// Load a historical view at a specific transaction time.
    ///
    /// For named graph queries (e.g., `#txn-meta`), this also loads the binary
    /// index store if available, enabling graph-scoped queries.
    ///
    /// It reads what the graph stored, also at the head: whoever names a time gets the
    /// same answer once later ones exist, and no API can be asked for an earlier one.
    pub(crate) async fn load_graph_db_at_t(
        &self,
        ledger_id: &str,
        target_t: i64,
    ) -> Result<GraphDb> {
        // Fast path: time travel to the current head is equivalent to no time travel.
        //
        // Avoid the historical loader (which may fetch index roots / binary stores)
        // when the requested t is already the latest ledger version.
        let handle = self.ledger_cached(ledger_id).await?;
        let snap = handle.snapshot().await;
        let view = match target_t == snap.t {
            true => graph_db_from_cached_head(snap),
            false => {
                self.load_graph_db_historical(ledger_id, target_t, head_drops(&snap))
                    .await?
            }
        };
        Ok(view.reading_stored())
    }

    /// Load a ledger at `t`, where its head commit is `commit_id`.
    ///
    /// Unlike [`Self::load_graph_db_at_t`], the cached handle serves it only
    /// when its head is that commit. `t` alone does not name the history: an
    /// instance sharing this one's storage can drop the ledger and create it
    /// again, and a handle cached here before the drop sits at the same `t`
    /// until it is reloaded. The historical loader reads the nameservice.
    pub(crate) async fn load_graph_db_at_commit(
        &self,
        ledger_id: &str,
        t: i64,
        commit_id: Option<&ContentId>,
    ) -> Result<GraphDb> {
        let handle = self.ledger_cached(ledger_id).await?;
        let snap = handle.snapshot().await;
        if t == snap.t && commit_id == snap.head_commit_id.as_ref() {
            return Ok(graph_db_from_cached_head(snap));
        }

        self.load_graph_db_historical(ledger_id, t, head_drops(&snap))
            .await
    }

    /// Open a ledger at a past `t` through the historical loader: no ledger
    /// cache, so no cache lock is taken. [`Self::load_graph_db_at_t`] uses
    /// this once it knows `t` is not the cached head. `head`, a state the
    /// caller holds, spares the loader reading the commits after the index
    /// for their drops when it is at the ledger's head commit.
    pub(crate) async fn load_graph_db_historical(
        &self,
        ledger_id: &str,
        target_t: i64,
        head: Option<fluree_db_ledger::HeadDrops<'_>>,
    ) -> Result<GraphDb> {
        let mut view = self
            .load_graph_db_historical_unresolved(ledger_id, target_t, head)
            .await?;
        resolve_historical_by_value(&mut view).await?;
        Ok(view)
    }

    /// [`Self::load_graph_db_historical`] without reading what the commits
    /// staged by value its novelty holds retract of big integers.
    async fn load_graph_db_historical_unresolved(
        &self,
        ledger_id: &str,
        target_t: i64,
        head: Option<fluree_db_ledger::HeadDrops<'_>>,
    ) -> Result<GraphDb> {
        let historical = self
            .ledger_view_at_from_head(ledger_id, target_t, head)
            .await?;
        let mut view = GraphDb::from_historical(&historical);

        // Attach dict_novelty derived from the historical Db's watermarks.
        //
        // Historical views can have an overlay (novelty) even when the binary index
        // is behind the view's `t`. We must populate DictNovelty from the overlay
        // flakes so binary overlay translation can assign subject/string IDs for
        // novelty-only entities (e.g., newly inserted subjects after the last index).
        let mut dict_novelty = DictNovelty::with_watermarks(
            view.snapshot.subject_watermarks.clone(),
            view.snapshot.string_watermark,
        );
        // NOTE: If we successfully attach a BinaryIndexStore below, we will populate
        // dict_novelty using persisted-first routing to avoid allocating IDs for
        // already-indexed entries. For overlay-only historical views (no binary store),
        // we populate without a store (everything is treated as novel).

        // Load the binary index store (for index-backed historical queries only).
        //
        // When the historical view is overlay-only (genesis Db + commit replay),
        // we intentionally skip attaching a binary store so the query engine
        // takes the overlay/range path instead of the binary scan path.
        if view.snapshot.t > 0 {
            // The record supplies branch ancestry only. An index can publish
            // since the historical snapshot was loaded: using its new root with
            // the snapshot's old watermarks would make novelty IDs shadow
            // persisted strings. Keep the store bound to the snapshot's root.
            if let Some(record) = self.nameservice().lookup(ledger_id).await? {
                if let Some(index_cid) = view.snapshot.index_root_id() {
                    // Branch-aware store so historical queries on a branch
                    // can resolve inherited leaf/branch/history blobs that
                    // live under the source branch's namespace.
                    let cs = fluree_db_nameservice::branched_content_store_for_record(
                        self.backend(),
                        self.nameservice(),
                        &record,
                    )
                    .await
                    .map_err(ApiError::from)?;
                    let bytes = cs.get(index_cid).await.map_err(|e| {
                        ApiError::internal(format!("failed to read index root {index_cid}: {e}"))
                    })?;
                    let mut store = BinaryIndexStore::load_from_root_bytes(
                        cs,
                        &bytes,
                        Some(Arc::clone(&self.leaflet_cache)),
                    )
                    .await
                    .map_err(|e| {
                        ApiError::internal(format!("load binary index store from {index_cid}: {e}"))
                    })?;

                    // The snapshot was loaded from this root and holds its
                    // table, extended by the commits replayed after index_t.
                    store
                        .adopt_namespaces(view.snapshot.shared_namespaces())
                        .map_err(|e| ApiError::internal(format!("index namespace table: {e}")))?;
                    // The class stats the root keeps in its statistics store,
                    // as the head's loader attaches them.
                    let index_t = store.max_t();
                    crate::ledger_manager::attach_store_class_stats(
                        &mut view.snapshot,
                        &store,
                        index_t,
                    )
                    .await;
                    // What the root still holds of a graph dropped after it.
                    let store = Arc::new(fluree_db_transact::store_without_dropped_graphs(
                        store,
                        &view.snapshot.graph_registry,
                    ));
                    if view.snapshot.has_annotations {
                        if let Some(novelty) = view.novelty.as_mut() {
                            let base = fluree_db_novelty::LinkBase::new(
                                Arc::new(fluree_db_query::IndexAttachments::new(Arc::clone(
                                    &store,
                                ))),
                                view.snapshot.t,
                            );
                            Arc::make_mut(novelty)
                                .set_attachment_base(base)
                                .map_err(|e| {
                                    ApiError::internal(format!("derive reification links: {e}"))
                                })?;
                            // The view reads novelty through `overlay`, which
                            // still holds the copy without links.
                            view.overlay =
                                Arc::clone(novelty) as Arc<dyn fluree_db_core::OverlayProvider>;
                        }
                    }

                    // Populate dict novelty safely (persisted dict wins).
                    populate_dict_novelty_from_view(
                        &mut dict_novelty,
                        Some(&store),
                        view.novelty.as_ref(),
                    )?;
                    view.dict_novelty = Some(Arc::new(dict_novelty));
                    view.binary_store = Some(store);

                    // Historical views loaded from an index root are metadata-only by default
                    // (`LedgerSnapshot::from_root_bytes` sets `range_provider = None`).
                    // If we loaded a BinaryIndexStore, attach a BinaryRangeProvider so
                    // range-based operators (joins, index lookups) work correctly.
                    if view.snapshot.range_provider.is_none() {
                        let (Some(store), Some(dict_novelty)) =
                            (view.binary_store.as_ref(), view.dict_novelty.as_ref())
                        else {
                            return Ok(view);
                        };
                        let store = Arc::clone(store);
                        let dict_novelty = Arc::clone(dict_novelty);
                        let runtime_small_dicts =
                            view.runtime_small_dicts.clone().unwrap_or_else(|| {
                                crate::runtime_dicts::build_runtime_small_dicts(
                                    &store,
                                    view.novelty.as_ref(),
                                )
                            });
                        let provider = BinaryRangeProvider::new(
                            Arc::clone(&store),
                            dict_novelty,
                            Arc::clone(&runtime_small_dicts),
                            view.snapshot.shared_namespaces(),
                        );
                        let mut db = (*view.snapshot).clone();
                        db.range_provider = Some(Arc::new(provider));
                        view.snapshot = Arc::new(db);
                        view.runtime_small_dicts = Some(runtime_small_dicts);
                    }
                } else {
                    // Commits exist but no index is available — populate without a store.
                    populate_dict_novelty_from_view(
                        &mut dict_novelty,
                        None,
                        view.novelty.as_ref(),
                    )?;
                    view.dict_novelty = Some(Arc::new(dict_novelty));
                }
            } else {
                // Snapshot has commits but nameservice record is missing.
                populate_dict_novelty_from_view(&mut dict_novelty, None, view.novelty.as_ref())?;
                view.dict_novelty = Some(Arc::new(dict_novelty));
            }
        } else {
            // Overlay-only historical view: no persisted dictionaries available.
            populate_dict_novelty_from_view(&mut dict_novelty, None, view.novelty.as_ref())?;
            view.dict_novelty = Some(Arc::new(dict_novelty));
        }

        Ok(view)
    }

    /// Load a view at a flexible time specification.
    ///
    /// Resolves `@t:`, `@time:`, `@recorded:`, `@commit:`, or `latest` time
    /// specifications.
    pub(crate) async fn load_graph_db_at(
        &self,
        ledger_id: &str,
        spec: TimeSpec,
    ) -> Result<GraphDb> {
        match spec {
            TimeSpec::Latest => self.load_graph_db(ledger_id).await,
            TimeSpec::AtT(t) => self.load_graph_db_at_t(ledger_id, t).await,
            // Every other spec resolves against the ledger's head state through
            // the one shared resolver. `ledger_cached` runs first, so an alias that
            // is not a ledger surfaces NotFound and the callers' graph-source
            // fallback still fires (a `@snapshot:` on a real ledger is refused
            // by the resolver).
            spec => {
                let handle = self.ledger_cached(ledger_id).await?;
                let snapshot = handle.snapshot().await;
                let ledger = snapshot.to_ledger_state();
                let resolved_t = time_resolve::resolve_time_spec(&ledger, &spec).await?;
                self.load_graph_db_at_t(ledger_id, resolved_t).await
            }
        }
    }

    /// Load the view a typed address names: its ledger at `spec`, re-scoped to
    /// its graph, with that graph's config attached. The loader behind `db()`
    /// and the lazy [`graph()`](Self::graph) handle. `spec` is the time to
    /// read; the address's own pin is the caller's to fold into it.
    pub(crate) async fn load_address_at(
        &self,
        address: &LedgerRef,
        spec: TimeSpec,
    ) -> Result<GraphDb> {
        let view = self.load_graph_db_at(address.id(), spec).await?;
        let view = Self::select_graph(view, address.graph())?;
        self.resolve_and_attach_config(view).await
    }

    /// Load the current snapshot from a ledger.
    ///
    /// Returns a [`GraphDb`] — an immutable, point-in-time snapshot. The
    /// address may name a graph (`mydb:main#txn-meta`, `mydb#<graph IRI>`)
    /// and a time (`mydb@t:5`).
    /// For the lazy API, use [`graph()`](Self::graph) instead.
    pub async fn db(&self, ledger_id: &str) -> Result<GraphDb> {
        let address = LedgerRef::parse(ledger_id)?;
        let spec = address.at().cloned().unwrap_or(TimeSpec::Latest);
        self.load_address_at(&address, spec).await
    }

    /// Load a historical snapshot at a specific transaction time.
    pub async fn db_at_t(&self, ledger_id: &str, target_t: i64) -> Result<GraphDb> {
        let address = Self::parse_unpinned(ledger_id)?;
        let view = self.load_graph_db_at_t(address.id(), target_t).await?;
        let view = Self::select_graph(view, address.graph())?;
        self.resolve_and_attach_config(view).await
    }

    /// Load a snapshot at a flexible time specification.
    pub async fn db_at(&self, ledger_id: &str, spec: TimeSpec) -> Result<GraphDb> {
        let address = Self::parse_unpinned(ledger_id)?;
        let view = self.load_graph_db_at(address.id(), spec).await?;
        let view = Self::select_graph(view, address.graph())?;
        self.resolve_and_attach_config(view).await
    }

    /// The view of `ledger_id` at `spec` (head when `None`), loaded once per
    /// ledger and time for a whole dataset through `loads`: every source of
    /// the dataset that names that ledger at that time selects its graph from
    /// this one load.
    pub(crate) async fn load_graph_db_in_dataset(
        &self,
        ledger_id: &LedgerId,
        spec: Option<&TimeSpec>,
        loads: &mut LedgerLoads,
    ) -> Result<GraphDb> {
        if let Some(view) = loads.get(ledger_id, spec) {
            return Ok(view);
        }
        let view = match spec {
            None => self.load_graph_db(ledger_id).await?,
            Some(spec) => self.load_graph_db_at(ledger_id, spec.clone()).await?,
        };
        loads.insert(ledger_id.clone(), spec, &view);
        Ok(view)
    }

    /// Like [`db()`](Self::db) but includes the ledger's default context.
    ///
    /// Use this at compatibility entrypoints (server HTTP, CLI) where queries
    /// that omit `@context` / `PREFIX` should still resolve prefixes from the
    /// ledger's stored default context.
    pub async fn db_with_default_context(&self, ledger_id: &str) -> Result<GraphDb> {
        let address = Self::parse_unpinned(ledger_id)?;
        let view = self
            .load_graph_db_with_default_context(address.id())
            .await?;
        let view = Self::select_graph(view, address.graph())?;
        self.resolve_and_attach_config(view).await
    }

    /// [`db_with_default_context`](Self::db_with_default_context) for the
    /// ledger a handle from [`ledger_cached`](Self::ledger_cached) holds: the
    /// view is built from that head, which is not loaded a second time. A
    /// caller that reads the head before it decides how to query (the CLI
    /// routes a query on its graph names) loads the ledger once, also on a
    /// `Fluree` with no ledger cache, where every `ledger_cached` is a load.
    pub async fn db_with_default_context_from_handle(
        &self,
        handle: &LedgerHandle,
    ) -> Result<GraphDb> {
        let span = tracing::debug_span!(
            "ledger_view_load",
            ledger_id = handle.id().as_str(),
            cold_binary_store = tracing::field::Empty,
        );
        let view = async {
            let span = tracing::Span::current();
            self.graph_db_of_head(handle, true, &span).await
        }
        .instrument(span)
        .await?;
        self.resolve_and_attach_config(view).await
    }

    /// [`db_at_with_default_context`](Self::db_at_with_default_context) for
    /// the ledger `handle` holds: the time resolves against that head, and a
    /// time at the head reads it, without loading the ledger again (see
    /// [`db_with_default_context_from_handle`](Self::db_with_default_context_from_handle)).
    /// An earlier time loads that snapshot, as `db_at` does.
    pub async fn db_at_with_default_context_from_handle(
        &self,
        handle: &LedgerHandle,
        spec: TimeSpec,
    ) -> Result<GraphDb> {
        let ledger_id = handle.id().as_str();
        let view = match spec {
            TimeSpec::Latest => {
                let span = tracing::debug_span!(
                    "ledger_view_load",
                    ledger_id = ledger_id,
                    cold_binary_store = tracing::field::Empty,
                );
                async {
                    let span = tracing::Span::current();
                    self.graph_db_of_head(handle, false, &span).await
                }
                .instrument(span)
                .await?
            }
            spec => {
                let t = match spec {
                    TimeSpec::AtT(t) => t,
                    spec => {
                        let head = handle.snapshot().await.to_ledger_state();
                        time_resolve::resolve_time_spec(&head, &spec).await?
                    }
                };
                let snapshot = handle.snapshot().await;
                let view = if t == snapshot.t {
                    graph_db_from_cached_head(snapshot)
                } else {
                    self.load_graph_db_historical(ledger_id, t, head_drops(&snapshot))
                        .await?
                };
                // As `load_graph_db_at_t`.
                view.reading_stored()
            }
        };
        let view = self.resolve_and_attach_config(view).await?;
        Ok(if view.default_context.is_none() {
            view.with_default_context(self.get_default_context(ledger_id).await?)
        } else {
            view
        })
    }

    /// Like [`db_at()`](Self::db_at) but includes the ledger's default context.
    pub async fn db_at_with_default_context(
        &self,
        ledger_id: &str,
        spec: TimeSpec,
    ) -> Result<GraphDb> {
        let address = Self::parse_unpinned(ledger_id)?;
        let mut view = self.db_at(ledger_id, spec).await?;
        // Historical views don't load default_context through their own
        // load path. Fetch it explicitly via the branch-aware helper using
        // the cached current-head record.
        if view.default_context.is_none() {
            view = view.with_default_context(self.get_default_context(address.id()).await?);
        }
        Ok(view)
    }

    /// Select one graph of a loaded view's ledger: the shared primitive behind
    /// `db("ledger#graph")`, a dataset member's graph, and a within-ledger
    /// `FROM`. See [`Self::select_graph`].
    pub(crate) fn apply_graph_selector(view: GraphDb, selector: &GraphSel) -> Result<GraphDb> {
        Self::select_graph(view, selector)
    }
}

// ============================================================================
// Graph Source Resolution (requires GraphSourcePublisher)
// ============================================================================

impl Fluree {
    /// Like [`db()`](Self::db) but falls back to graph-source resolution when no
    /// ledger exists under the alias.
    ///
    /// Used where an alias may name a registered mapped graph source (Iceberg,
    /// R2RML, SQL, Delta) rather than a native ledger — e.g. resolving a view
    /// for result formatting after a `FROM <alias>` query. A source no query
    /// reads as a graph (an index, an unmapped one) is refused with its typed
    /// error. Native ledgers keep the full `db()` resolution (graph-ref
    /// selection + config attachment).
    pub async fn db_or_graph_source(&self, ledger_id: &str) -> Result<GraphDb> {
        self.db_or_graph_source_address(&Self::parse_unpinned(ledger_id)?)
            .await
    }

    /// What to format a result over `source` against, at head, without reading
    /// its config or its model ledger. A member that names no ledger (a bare
    /// graph IRI or graph keyword) has nothing to load here.
    pub(crate) async fn formatting_view(
        &self,
        source: &crate::dataset::GraphSource,
    ) -> Result<FormattingView> {
        let address = source.address().ok_or_else(|| {
            ApiError::invalid_query(format!(
                "'{}' names no ledger to format the result against",
                source.written()
            ))
        })?;
        let view = match self.load_graph_db(address.id()).await {
            Ok(view) => view,
            Err(ref e) if e.is_not_found() => {
                self.graph_source_base(address.id(), &TimeSpec::Latest)
                    .await?
                    .ok_or_else(|| ApiError::NotFound(address.id().to_string()))?
                    .0
            }
            Err(e) => return Err(e),
        };
        Self::select_graph(view, address.graph()).map(FormattingView)
    }

    async fn db_or_graph_source_address(&self, address: &LedgerRef) -> Result<GraphDb> {
        match self.load_graph_db(address.id()).await {
            Ok(view) => {
                let view = Self::select_graph(view, address.graph())?;
                self.resolve_and_attach_config(view).await
            }
            Err(ref e) if e.is_not_found() => self
                .resolve_graph_source_address(address, &TimeSpec::Latest)
                .await?
                .ok_or_else(|| ApiError::NotFound(address.id().to_string())),
            Err(e) => Err(e),
        }
    }

    /// Resolve `ledger_id` as a registered graph source, returning a minimal
    /// genesis view tagged with the graph source id, or `Ok(None)` when no graph
    /// source is registered under the alias.
    ///
    /// The `graph_source_id` tag causes query execution to auto-wrap patterns in
    /// `GRAPH <gs_id> { ... }` so the configured provider resolves them. This is
    /// the single source of truth for the genesis graph-source view; see
    /// [`db_or_graph_source`](Self::db_or_graph_source) and the dataset path's
    /// `resolve_as_graph_source`.
    /// The config a governed virtual source presents to `wrap_policy` (see
    /// `graph_source::r2rml::source_resolved_config`); `None` when the record
    /// sets neither a model ledger nor a `default-allow`.
    ///
    /// A governed source honors its model's override control: the model
    /// ledger's own resolved `f:overrideControl` for its policy defaults
    /// governs whether a request may replace the source's policy defaults, as
    /// a native ledger's does for it, including what naming none means. A
    /// model with no policy defaults at all leaves a source registered
    /// without a default-allow open to overrides, as a native ledger with no
    /// policy defaults is. No other model setting is taken.
    ///
    /// Also returns the model version the override control was read at, for
    /// the view to carry: the source's policies are then read at that version
    /// too. A model in `model_heads` is read at its head there, and otherwise
    /// at `current`, the version [`Self::check_source_model`] checked.
    pub(crate) async fn graph_source_model_config(
        &self,
        record: &fluree_db_nameservice::GraphSourceRecord,
        model_heads: &ModelHeads,
        current: Option<ModelVersion>,
    ) -> Result<(
        Option<fluree_db_core::ledger_config::ResolvedConfig>,
        Option<ModelVersion>,
    )> {
        #[cfg(feature = "iceberg")]
        {
            let policy = crate::graph_source::r2rml::policy_config_of(record);
            let mut config = crate::graph_source::r2rml::source_resolved_config(
                policy.model.as_deref(),
                policy.default_allow,
            );
            let mut version = None;
            if let (Some(model), Some(defaults)) = (
                policy.model.as_deref(),
                config.as_mut().and_then(|c| c.policy.as_mut()),
            ) {
                let (model_defaults, read_at) =
                    Box::pin(self.model_policy_defaults(model, model_heads, current)).await?;
                defaults.override_control = match model_defaults {
                    Some(model_defaults) => model_defaults.override_control,
                    // A model with no policy defaults writes nothing for a
                    // request to weaken, as a native ledger with none does
                    // not; the source's registered default-allow does.
                    None if defaults.default_allow.is_none() => {
                        Some(fluree_db_core::ledger_config::OverrideControl::AllowAll)
                    }
                    None => None,
                };
                version = read_at;
            }
            Ok((config, version))
        }
        #[cfg(not(feature = "iceberg"))]
        {
            let _ = (record, model_heads, current);
            Ok((None, None))
        }
    }

    /// The policy defaults the model ledger `model` configures, and the model
    /// version they were read at: its head in `model_heads`, or else
    /// `current`, the version its nameservice record names, as for every
    /// cross-ledger reference. `None` when it configures none. A model that
    /// is not a ledger yet configures none, at no version: the source's policy
    /// cannot be read from it either, so a governed request fails there.
    ///
    /// The cached model does not name the version. A request for a governed
    /// source does not name its model, so nothing else in the request brings
    /// this instance's copy up to another instance's commits.
    #[cfg(feature = "iceberg")]
    async fn model_policy_defaults(
        &self,
        model: &str,
        model_heads: &ModelHeads,
        current: Option<ModelVersion>,
    ) -> Result<(
        Option<fluree_db_core::ledger_config::PolicyDefaults>,
        Option<ModelVersion>,
    )> {
        let id = LedgerId::parse(model)?;
        let (id, head) = match (model_heads.get(&id), current) {
            (Some(head), _) => (id, head.clone()),
            (None, Some(current)) => {
                self.catch_up_cached_model(&current).await;
                current
            }
            (None, None) => return Ok((None, None)),
        };
        // Serves the cached model only at that commit.
        let view = self
            .load_graph_db_at_commit(&id, head.t, head.commit_id.as_ref())
            .await?;
        let view = self.resolve_and_attach_config(view).await?;
        let defaults = view
            .resolved_config()
            .and_then(|config| config.policy.clone());
        Ok((defaults, Some((id, head))))
    }

    /// Bring a cached copy of the model behind `version` up to it, so the
    /// reads of a governed source's model are served from the cache rather
    /// than each loading the version it is pinned at. Best effort: a read at
    /// the pinned commit is right without it.
    #[cfg(feature = "iceberg")]
    async fn catch_up_cached_model(&self, (model, head): &ModelVersion) {
        let Some(manager) = &self.ledger_manager else {
            return;
        };
        if let Err(error) = Box::pin(manager.catch_up_to(model, head.t)).await {
            tracing::warn!(
                %model,
                %error,
                "could not bring the cached model ledger up to its nameservice record"
            );
        }
    }

    /// Validate a graph source's `--model` reference at registration, and
    /// return the model ledger's instance, for the source to record, with
    /// user-facing warnings about it.
    ///
    /// The model must be an existing native ledger (a typo would otherwise
    /// surface only as a 502 on every governed query). Policies in it that use
    /// `f:query` are reported: a virtual source cannot evaluate them, so they
    /// deny their targets.
    ///
    /// Only graph-source registration calls this, and both entry points are
    /// feature-gated, so the method is gated the same way — a wasm32
    /// `--no-default-features` build would otherwise lint it as dead.
    #[cfg(any(feature = "iceberg", feature = "sql"))]
    pub(crate) async fn validate_source_model(
        &self,
        model: Option<&str>,
    ) -> Result<(Option<String>, Vec<String>)> {
        let Some(model) = model else {
            return Ok((None, Vec::new()));
        };
        let id = fluree_db_core::LedgerId::parse(model)?;
        let ns = self.nameservice();
        if ns
            .lookup_graph_source(&id)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .is_some()
        {
            return Err(ApiError::config(format!(
                "model '{model}' is a graph source; a model must be a native ledger \
                 holding the policies and class hierarchy"
            )));
        }
        let instance = match ns.lookup(&id).await {
            Ok(Some(record)) if !record.retracted => record.instance().map(|i| i.to_string()),
            Ok(_) => {
                return Err(ApiError::config(format!(
                    "model ledger '{model}' not found; create it first (`fluree create`) \
                     or check the name"
                )));
            }
            Err(e) => return Err(ApiError::internal(e.to_string())),
        };

        let probe = serde_json::json!({
            "from": id,
            "select": ["?policy"],
            "where": { "@id": "?policy", "https://ns.flur.ee/db#query": "?q" },
        });
        let rows = self.query_from().jsonld(&probe).execute_formatted().await?;
        let mut warnings: Vec<String> = rows
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row.get(0).and_then(|v| v.as_str()))
            .map(|policy| {
                format!(
                    "policy {policy} in model '{model}' uses f:query, which a virtual source \
                     cannot evaluate; its targets will be denied"
                )
            })
            .collect();
        warnings.sort();
        warnings.dedup();
        Ok((instance, warnings))
    }

    /// Whether `ledger_id` names a registered graph source, and the graph it
    /// selects, if any, is there. Refuses what
    /// [`resolve_graph_source`](Self::resolve_graph_source) refuses, without
    /// reading the source's model ledger.
    pub async fn is_graph_source(&self, ledger_id: &str) -> Result<bool> {
        let address = Self::parse_unpinned(ledger_id)?;
        match self
            .graph_source_base(address.id(), &TimeSpec::Latest)
            .await?
        {
            Some((view, _)) => Self::select_graph(view, address.graph()).map(|_| true),
            None => Ok(false),
        }
    }

    pub async fn resolve_graph_source(&self, ledger_id: &str) -> Result<Option<GraphDb>> {
        self.resolve_graph_source_at(ledger_id, &TimeSpec::Latest)
            .await
    }

    /// [`Self::resolve_graph_source`] for a time-specified alias. The view
    /// carries the table state the query reads; the two routes that resolve a
    /// pinned alias (the `from`-driven dataset builder and the lazy `graph_at()`
    /// handle) both come through here, so refusals live in one place: `@t:` /
    /// `@commit:` on any graph source, and any pin on a source that is not an
    /// Iceberg- or Delta-backed table (SQL), which reads its current state and
    /// would otherwise accept the pin and ignore it. A source no query reads
    /// as a graph (an index, an unmapped one) is refused before its pin is
    /// considered.
    pub(crate) async fn resolve_graph_source_at(
        &self,
        ledger_id: &str,
        spec: &TimeSpec,
    ) -> Result<Option<GraphDb>> {
        // A graph-source alias may carry a graph fragment (`{ds}#txn-meta`) or an
        // explicit `:branch`; the same address grammar as the native `db()` path.
        let address = Self::parse_unpinned(ledger_id)?;
        self.resolve_graph_source_address(&address, spec).await
    }

    /// Refuse the graph source `id` names when this build cannot answer a query
    /// from it ([`crate::graph_source::require_readable`]). `Ok` when it names
    /// none, or one that can be read.
    #[cfg(not(feature = "iceberg"))]
    pub(crate) async fn refuse_unreadable_graph_source(
        &self,
        id: &fluree_db_core::LedgerId,
    ) -> Result<()> {
        let record = self
            .nameservice()
            .lookup_graph_source(id)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        match record {
            // A drop leaves the record as a tombstone.
            Some(record) if !record.retracted => {
                Ok(crate::graph_source::require_readable(&record)?)
            }
            _ => Ok(()),
        }
    }

    /// [`Self::resolve_graph_source_at`] for an already-parsed address: the
    /// graph source is looked up by the address's id, and the address's graph
    /// selected on the genesis view.
    pub(crate) async fn resolve_graph_source_address(
        &self,
        address: &LedgerRef,
        spec: &TimeSpec,
    ) -> Result<Option<GraphDb>> {
        self.resolve_graph_source_in_dataset(address, spec, &LedgerLoads::default())
            .await
    }

    /// [`Self::resolve_graph_source_address`] for one source of a dataset: a
    /// model another member has read is read at the same head.
    pub(crate) async fn resolve_graph_source_in_dataset(
        &self,
        address: &LedgerRef,
        spec: &TimeSpec,
        loads: &LedgerLoads,
    ) -> Result<Option<GraphDb>> {
        let Some((mut db, record)) = self.graph_source_base(address.id(), spec).await? else {
            return Ok(None);
        };

        // The default graph routes to the virtual provider and uses its model
        // configuration. Shared graph selection removes both when selecting an
        // empty system graph, for fragments and explicit dataset selectors alike.
        #[cfg(feature = "iceberg")]
        let current = self.check_source_model(&record).await?;
        #[cfg(not(feature = "iceberg"))]
        let current = None;
        let (config, model_version) = self
            .graph_source_model_config(&record, loads.model_heads(), current)
            .await?;
        db.resolved_config = config;
        #[cfg(feature = "http")]
        {
            db.rules_ledger = self.rules_ledger_of(&record).await?;
        }
        db.cross_ledger_resolved_heads = Arc::clone(loads.model_heads());
        if let Some((model, head)) = model_version {
            Arc::make_mut(&mut db.cross_ledger_resolved_heads).insert(model, head);
        }
        Self::select_graph(db, address.graph()).map(Some)
    }

    /// The genesis view of the graph source `gs_id` at `spec`, and its record.
    ///
    /// The view has no config, so a governed source's policy would not apply to
    /// a query on it. Only [`Self::resolve_graph_source_in_dataset`], which
    /// attaches the config, may return it for querying.
    async fn graph_source_base(
        &self,
        gs_id: &LedgerId,
        spec: &TimeSpec,
    ) -> Result<Option<(GraphDb, fluree_db_nameservice::GraphSourceRecord)>> {
        // A drop leaves the record as a tombstone.
        let Some(record) = self
            .nameservice()
            .lookup_graph_source(gs_id)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .filter(|record| !record.retracted)
        else {
            return Ok(None);
        };

        // A source this build cannot answer from (a mapped source with no
        // mapping, or of a family whose reader is not compiled in). Every route
        // that names a graph source (a direct target, `FROM`, `FROM NAMED`, the
        // server's query routes) resolves it here, so refusing it here keeps
        // the genesis view below, which would read as an empty graph, from
        // ever standing in for it.
        crate::graph_source::require_readable(&record)?;

        let graph_source_time = crate::graph_source::source_time_for(spec)?;
        if graph_source_time.is_some()
            && !matches!(
                record.source_type,
                fluree_db_nameservice::GraphSourceType::Iceberg
                    | fluree_db_nameservice::GraphSourceType::R2rml
                    | fluree_db_nameservice::GraphSourceType::Delta
            )
        {
            return Err(ApiError::invalid_query(format!(
                "graph source '{gs_id}' ({}) does not support time-pinned reads; only \
                 Iceberg- and Delta-backed graph sources do. Remove the time specification \
                 to query its current state.",
                record.source_type.to_type_string()
            )));
        }

        let snapshot = fluree_db_core::LedgerSnapshot::genesis(gs_id);
        let state =
            fluree_db_ledger::LedgerState::new(snapshot, fluree_db_novelty::Novelty::new(0));
        let mut db = GraphDb::from_ledger_state(&state);
        db.graph_source_id = Some(gs_id.to_string().into());
        db.graph_source_time = graph_source_time;
        db.over_graph_source = true;
        Ok(Some((db, record)))
    }
}

// ============================================================================
// Policy Wrapping
// ============================================================================

impl Fluree {
    /// Apply configured policy defaults when no request policy was selected.
    /// Unconfigured views keep their plain-query path. Unlike a synthetic
    /// `default_allow: true`, empty governance lets config supply its classes.
    pub async fn wrap_policy_defaults(&self, view: GraphDb) -> Result<GraphDb> {
        if view.has_policy() {
            return Ok(view);
        }
        if view.rules_ledger.is_some() {
            return self
                .wrap_ledger_policy(view, crate::view::ViewGovernance::Defaults)
                .await;
        }
        let view = self.resolve_and_attach_config(view).await?;
        let mut view = if view
            .resolved_config()
            .is_some_and(|config| config.policy.is_some())
        {
            self.build_policy_wrapper(view, &GovernanceOptions::default())
                .await?
        } else {
            view
        };
        view.governance = Some(crate::view::ViewGovernance::Defaults);
        match Self::live_sources(&view) {
            None => Ok(view),
            // Boxed: every request would carry its state otherwise.
            Some(live) => Box::pin(self.with_live_sources(view, live)).await,
        }
    }

    /// The sources whose values a query of `view` reads. Nearly every graph has none.
    fn live_sources(view: &GraphDb) -> Option<fluree_db_core::ledger_config::LiveDefaults> {
        let live = view.resolved_config()?.live.as_ref();
        let live = live.filter(|live| live.is_on())?;
        let is_system = view.graph_id != DEFAULT_GRAPH_ID
            && view.graph_id < fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID;
        let is_read = !(view.stored_only || view.historical || view.over_graph_source || is_system);
        is_read.then(|| live.clone())
    }

    /// `view`, just put under policy, with what `live` supplies.
    async fn with_live_sources(
        &self,
        view: GraphDb,
        live: fluree_db_core::ledger_config::LiveDefaults,
    ) -> Result<GraphDb> {
        #[cfg(feature = "http")]
        return self.attach_sources(view, &live).await;
        #[cfg(not(feature = "http"))]
        Err(crate::view::cannot_ask(&view.ledger_id, &live))
    }

    /// `view`, for the reads that decide what a write does: under the policy of
    /// `governance`, if it gives any, and of what the graph stores. One of a live
    /// property is refused, as in the WHERE of an update.
    pub(crate) async fn view_for_write(
        &self,
        view: GraphDb,
        governance: Option<&GovernanceOptions>,
    ) -> Result<GraphDb> {
        let view = view.reading_stored();
        let view = match governance {
            Some(governance) if governance.has_any_policy_inputs() => {
                self.wrap_policy(view, governance).await?
            }
            _ => self.resolve_and_attach_config(view).await?,
        };
        let live = view
            .resolved_config()
            .and_then(|config| config.live.as_ref());
        let Some(live) = live.filter(|live| live.is_on()).cloned() else {
            return Ok(view);
        };
        #[cfg(feature = "http")]
        return Box::pin(self.refuse_sources(view, &live)).await;
        #[cfg(not(feature = "http"))]
        Err(crate::view::cannot_ask(&view.ledger_id, &live))
    }

    /// Apply the request's policy to `view`, another ledger's, as
    /// `governance` says it was applied to the ledger the request queries.
    pub(crate) async fn wrap_policy_as(
        &self,
        view: GraphDb,
        governance: &crate::view::ViewGovernance,
    ) -> Result<GraphDb> {
        match governance {
            crate::view::ViewGovernance::Defaults => self.wrap_policy_defaults(view).await,
            crate::view::ViewGovernance::Request(opts) => self.wrap_policy(view, opts).await,
        }
    }

    /// Build policy from options and wrap a view.
    ///
    /// If the view has a `ResolvedConfig`, config defaults are merged with query
    /// opts and override control is checked against `opts.server_identity`.
    ///
    /// `opts.server_identity` is the auth-layer-verified identity — NOT
    /// `opts.identity`, which is the user-settable policy evaluation context.
    /// Server routes populate it from the verified credential or bearer; an
    /// embedding application that runs its own auth may set it. Left `None`,
    /// `f:IdentityRestricted` override control denies the request.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let view = fluree.db("mydb:main").await?;
    /// let opts = GovernanceOptions {
    ///     identity: Some("did:example:user".into()),
    ///     server_identity: Some(VerifiedIdentity::new("did:example:user")),
    ///     ..Default::default()
    /// };
    /// let view = fluree.wrap_policy(view, &opts).await?;
    /// ```
    pub async fn wrap_policy(&self, view: GraphDb, opts: &GovernanceOptions) -> Result<GraphDb> {
        if view.rules_ledger.is_some() {
            let governance = crate::view::ViewGovernance::Request(Arc::new(opts.clone()));
            return self.wrap_ledger_policy(view, governance).await;
        }
        let mut view = self.build_policy_wrapper(view, opts).await?;
        // A ledger the request reads on the caller's behalf (a `rulesFrom`)
        // is governed by the same inputs.
        view.governance = Some(crate::view::ViewGovernance::Request(Arc::new(opts.clone())));
        match Self::live_sources(&view) {
            None => Ok(view),
            // Boxed: every request would carry its state otherwise.
            Some(live) => Box::pin(self.with_live_sources(view, live)).await,
        }
    }

    /// Read `view`, a graph source that follows the policy of a ledger, under what
    /// that policy is for a read of the ledger itself. The ledger decides what it
    /// is: whatever its config and the request select there holds here.
    async fn wrap_ledger_policy(
        &self,
        view: GraphDb,
        governance: crate::view::ViewGovernance,
    ) -> Result<GraphDb> {
        let Some(version) = view.rules_ledger.clone() else {
            return Err(ApiError::internal("the view follows no ledger's policy"));
        };
        #[cfg(feature = "iceberg")]
        self.catch_up_cached_model(&version).await;
        let (id, head) = version;
        let mut ledger = self
            .load_graph_db_at_commit(&id, head.t, head.commit_id.as_ref())
            .await?;
        // Its rules, and its subjects, are what it stores.
        ledger.stored_only = true;
        // A model of the ledger's is read at the head the request reads it at.
        ledger.cross_ledger_resolved_heads = Arc::clone(&view.cross_ledger_resolved_heads);
        let ledger = Box::pin(self.wrap_policy_as(ledger, &governance)).await?;
        let mut view = match ledger.policy() {
            Some(policy) => {
                let graph = fluree_db_policy::RulesGraph {
                    snapshot: Arc::clone(&ledger.snapshot),
                    overlay: Arc::clone(&ledger.overlay),
                    t: ledger.t,
                    g_id: ledger.graph_id,
                };
                view.with_policy(Arc::new(policy.clone().decided_in(graph)))
            }
            None => view,
        };
        view.governance = Some(governance);
        view.cross_ledger_resolved_heads = Arc::clone(&ledger.cross_ledger_resolved_heads);
        view.rules_view = Some(Arc::new(ledger));
        Ok(view)
    }

    async fn build_policy_wrapper(
        &self,
        view: GraphDb,
        opts: &GovernanceOptions,
    ) -> Result<GraphDb> {
        // Callers may construct a view directly from staged/loaded ledger state.
        // Such a view must not bypass ledger override controls just because
        // config has not been attached yet (for example GraphQL read-back).
        let mut view = self.resolve_and_attach_config(view).await?;
        // Borrowed where no policy config applies, which `merge_policy_opts`
        // would hand back unchanged: `wrap_policy` already keeps a copy.
        let effective_opts = match view.resolved_config.as_ref() {
            Some(resolved) if resolved.policy.is_some() => {
                std::borrow::Cow::Owned(config_resolver::merge_policy_opts(resolved, opts)?)
            }
            _ => std::borrow::Cow::Borrowed(opts),
        };

        // Cross-ledger detection: if the resolved config's
        // f:policySource carries an f:ledger reference, route through
        // the cross-ledger resolver. Same-ledger configs continue
        // through the unchanged local path.
        let source = view
            .resolved_config
            .as_ref()
            .and_then(|c| c.policy.as_ref())
            .and_then(|p| p.policy_source.as_ref());

        let is_cross_ledger = source.is_some_and(|s| s.ledger.is_some());

        if is_cross_ledger {
            let source = source.expect("checked above");
            // Seed from any prior governance-context capture stored
            // on the view (e.g., an earlier `wrap_policy` in the
            // same logical request). The merged resolved_heads is
            // written back below so the subsequent `query` call's
            // own ResolveCtx observes the same per-ledger head.
            //
            // `ledger_id_owned` keeps the id alive past the
            // eventual `view` move at the end of this branch.
            let ledger_id_owned = view.snapshot.ledger_id.clone();
            let mut ctx = crate::cross_ledger::ResolveCtx::with_resolved_heads(
                &ledger_id_owned,
                self,
                view.model_heads(),
            );
            // The class-filter chain, identity contract (bind-only, never a
            // rule selector), and PolicyRules dispatch all live in the shared
            // helper so read and write paths can't drift. The config's
            // policy_class is passed separately: where the ledger lets the
            // request override, merge_policy_opts keeps the request's own
            // policy inputs, so an identity-only request would otherwise never
            // see the config's f:policyClass. (Where it does not, the merge
            // applies the configured classes itself.)
            //
            // f:defaultAllow used to need the same sidecar and no longer does —
            // it is tri-state, so merge_policy_opts fills an unset request from
            // config. policy_class could follow, but folding it into the merge
            // would also start applying config's f:policyClass to
            // identity-carrying requests a ledger lets override on the *local*
            // path, which this sidecar never did. That is a behavior change,
            // not a refactor; left alone deliberately.
            let config_policy_class = view
                .resolved_config
                .as_ref()
                .and_then(|c| c.policy.as_ref())
                .and_then(|p| p.policy_class.as_deref());
            let restrictions = crate::policy_view::resolve_cross_ledger_policy_restrictions(
                &view.snapshot,
                &effective_opts,
                config_policy_class,
                source,
                &mut ctx,
                view.graph_source_id.is_some(),
            )
            .await?;

            // Cross-ledger ontology (f:schemaSource with f:ledger) merges the
            // model ledger's hierarchy into policy class/property expansion.
            let cross_ledger_schema = match view
                .resolved_config
                .as_ref()
                .and_then(|c| c.reasoning.as_ref())
            {
                Some(reasoning) => crate::cross_ledger::resolve_schema_closure_bundle(
                    reasoning,
                    view.snapshot.as_ref(),
                    &mut ctx,
                )
                .await
                .map_err(|e| {
                    crate::error::ApiError::config(format!(
                        "cross-ledger f:schemaSource resolution failed: {e}"
                    ))
                })?,
                None => None,
            };

            let policy_ctx =
                crate::policy_builder::build_policy_context_from_opts_with_cross_ledger(
                    &view.snapshot,
                    view.overlay.as_ref(),
                    view.novelty_for_stats(),
                    view.t,
                    &effective_opts,
                    &[0], // identity-mode uses [0]; unused under cross-ledger
                    restrictions,
                    cross_ledger_schema,
                )
                .await?;
            // Carry the per-ledger head-t captures forward onto
            // the returned view so any later `query()` in this same
            // logical request sees the same M version policy did.
            let view = view
                .with_policy(Arc::new(policy_ctx))
                .with_cross_ledger_resolved_heads(Arc::new(ctx.resolved_heads));
            return Ok(view);
        }

        let policy_graphs = if let Some(ref resolved) = view.resolved_config {
            let source = resolved
                .policy
                .as_ref()
                .and_then(|p| p.policy_source.as_ref());
            crate::policy_builder::resolve_policy_source_g_ids(source, &view.snapshot, view.t)?
        } else {
            vec![0]
        };

        // Local policies may still entail through a cross-ledger ontology
        // (f:schemaSource with f:ledger) — resolve it so f:onClass /
        // f:onProperty expansion sees the model ledger's hierarchy.
        let cross_ledger_schema = match view
            .resolved_config
            .as_ref()
            .and_then(|c| c.reasoning.as_ref())
            .filter(|r| r.schema_source.as_ref().is_some_and(|s| s.ledger.is_some()))
        {
            Some(reasoning) => {
                let ledger_id_owned = view.snapshot.ledger_id.clone();
                let mut ctx = crate::cross_ledger::ResolveCtx::with_resolved_heads(
                    &ledger_id_owned,
                    self,
                    view.model_heads(),
                );
                let schema = crate::cross_ledger::resolve_schema_closure_bundle(
                    reasoning,
                    view.snapshot.as_ref(),
                    &mut ctx,
                )
                .await
                .map_err(|e| {
                    crate::error::ApiError::config(format!(
                        "cross-ledger f:schemaSource resolution failed: {e}"
                    ))
                })?;
                // For the query's own reads of these models.
                view.policy_schema_heads = Some(Arc::new(ctx.resolved_heads));
                schema
            }
            None => None,
        };

        let policy_ctx = crate::policy_builder::build_policy_context_from_opts_with_schema(
            &view.snapshot,
            view.overlay.as_ref(),
            view.novelty_for_stats(),
            view.t,
            &effective_opts,
            &policy_graphs,
            cross_ledger_schema,
        )
        .await?;
        Ok(view.with_policy(Arc::new(policy_ctx)))
    }

    /// Load a view at head with policy applied.
    ///
    /// Convenience method that combines `db()` + `wrap_policy()`. Override
    /// control reads `opts.server_identity`.
    pub async fn db_with_policy(
        &self,
        ledger_id: &str,
        opts: &GovernanceOptions,
    ) -> Result<GraphDb> {
        let view = self.db(ledger_id).await?;
        self.wrap_policy(view, opts).await
    }

    /// Load a db at a specific time with policy applied. Override control
    /// reads `opts.server_identity`.
    pub async fn db_at_t_with_policy(
        &self,
        ledger_id: &str,
        target_t: i64,
        opts: &GovernanceOptions,
    ) -> Result<GraphDb> {
        let view = self.db_at_t(ledger_id, target_t).await?;
        self.wrap_policy(view, opts).await
    }
}

// ============================================================================
// Reasoning Wrapping
// ============================================================================

impl Fluree {
    /// Wrap a view with default reasoning modes.
    ///
    /// This is a pure function (no async) since it just attaches metadata.
    /// Uses `DefaultUnlessQueryOverrides` precedence.
    pub fn wrap_reasoning(&self, view: GraphDb, modes: ReasoningModes) -> GraphDb {
        view.with_reasoning(modes)
    }

    /// Wrap a view with reasoning modes and explicit precedence.
    pub fn wrap_reasoning_with_precedence(
        &self,
        view: GraphDb,
        modes: ReasoningModes,
        precedence: ReasoningModePrecedence,
    ) -> GraphDb {
        view.with_reasoning_precedence(modes, precedence)
    }

    /// Apply config-graph reasoning defaults to a view.
    ///
    /// Reads `ResolvedConfig.reasoning` and converts to reasoning wrapper
    /// with the appropriate precedence based on override control.
    ///
    /// `server_identity` is the auth-layer-verified identity (NOT opts.identity).
    /// Pass `None` when no auth layer is present (Phase 1).
    pub fn apply_config_reasoning(
        &self,
        view: GraphDb,
        server_identity: Option<&VerifiedIdentity>,
    ) -> GraphDb {
        let resolved = match &view.resolved_config {
            Some(r) => r,
            None => return view,
        };

        // The materialization budget applies independently of mode defaults:
        // a ledger can cap (or extend) the OWL2-RL budget without forcing
        // reasoning on, and the cap must hold even when the query brings its
        // own modes.
        let budget = config_resolver::config_reasoning_budget(resolved, server_identity);

        let view = match config_resolver::merge_reasoning(resolved, server_identity) {
            // Config supplies *defaults*, so it must not overwrite reasoning
            // the caller attached to the view. `with_reasoning_precedence`
            // replaces `reasoning` outright, and `effective_reasoning`
            // arbitrates only between the wrapper and the query's own modes,
            // so a wrapper discarded here cannot be recovered downstream --
            // not even one set with `Force`. The budget below still applies:
            // a ledger's materialization cap governs whichever modes win.
            Some(_) if view.reasoning().is_some() => view,
            Some((mode_strings, precedence)) => {
                let modes = ReasoningModes::from_mode_strings(&mode_strings);
                // Always wrap if modes has enabled flags or explicit_none=true
                // (config can force-disable reasoning via "none").
                // Only skip if from_mode_strings produced a truly empty default.
                if modes.has_any_enabled() || modes.is_disabled() {
                    view.with_config_reasoning(modes, precedence)
                } else {
                    view
                }
            }
            None => view,
        };

        match budget {
            Some(budget) => view.with_config_reasoning_budget(budget),
            None => view,
        }
    }

    /// Apply all config-graph defaults (reasoning + datalog) to a view.
    ///
    /// Convenience wrapper that calls both `apply_config_reasoning` and
    /// `apply_config_datalog` in sequence.
    pub fn apply_config_defaults(
        &self,
        view: GraphDb,
        server_identity: Option<&VerifiedIdentity>,
    ) -> GraphDb {
        let view = self.apply_config_reasoning(view, server_identity);
        self.apply_config_datalog(view, server_identity)
    }

    /// Return `view` with its ledger's config-graph defaults in force,
    /// resolving the config graph first when the view doesn't carry it yet.
    ///
    /// Views reach query preparation in two states. One built through
    /// [`db()`](Self::db) carries a resolved config; one built straight from a
    /// `LedgerState` via `GraphDb::from_ledger_state` — the sync constructor
    /// the ledger-scoped server routes use — carries none, because config
    /// resolution is async. Neither carries the reasoning/datalog wrappers
    /// derived from that config. Completing both here rather than at each
    /// view-construction site is what keeps a configured `f:reasoningDefaults`
    /// from being silently dropped by whichever route built the view
    /// (fluree/db#1577).
    ///
    /// A ledger with an empty config graph re-resolves on every query, but
    /// `resolve_ledger_config` short-circuits that case before it scans.
    ///
    /// `server_identity` is the auth-layer-verified identity that
    /// `f:overrideControl` gates on. It is not `opts.identity`, which is the
    /// caller-settable policy evaluation context. On the query path it
    /// travels as `QueryExecutionOptions::server_identity` from the request
    /// boundary through `build_executable_for_view` /
    /// `build_executable_for_dataset` to here. `None` is anonymous, which
    /// `f:IdentityRestricted` denies; entry points with no execution options
    /// (the CLI, internal probes) are anonymous by design.
    pub(crate) async fn complete_config_defaults(
        &self,
        view: &GraphDb,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<GraphDb> {
        let view = self.resolve_and_attach_config(view.clone()).await?;
        Ok(self.apply_config_defaults(view, server_identity))
    }

    /// Apply config-graph datalog defaults to a view.
    ///
    /// Stores resolved datalog config on the view. Enforcement happens
    /// at query execution time, not here.
    pub fn apply_config_datalog(
        &self,
        view: GraphDb,
        server_identity: Option<&VerifiedIdentity>,
    ) -> GraphDb {
        let resolved = match &view.resolved_config {
            Some(r) => r,
            None => return view,
        };

        let Some(config) = config_resolver::merge_datalog_opts(resolved, server_identity) else {
            return view;
        };

        // `rules_source_g_id` is pre-resolved by
        // `resolve_and_attach_config` (identity-independent), so
        // we don't reapply it here.
        view.with_datalog_enabled(config.enabled)
            .with_query_time_rules_allowed(config.allow_query_time_rules)
            .with_datalog_override_allowed(config.override_allowed)
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// Resolve a same-ledger `f:rulesSource` selector to a local graph id.
///
/// Returns:
/// - `Ok(Some(g_id))` for a valid local reference (named graph or
///   `f:defaultGraph` → `g_id=0`).
/// - `Ok(None)` when there is no `f:datalogDefaults` block or no
///   `f:rulesSource` inside it, or when the reference is
///   cross-ledger (handled by the resolver at query time).
/// - `Err(ApiError)` for misconfigurations the operator would
///   want to know about: unsupported `GraphSourceRef` dimensions
///   (`f:atT`, `f:trustPolicy`, `f:rollbackGuard`), or a
///   `f:graphSelector` IRI that the snapshot's graph registry
///   doesn't recognise.
///
/// Failing closed here matches the SHACL same-ledger resolver
/// (`tx::resolve_shapes_source_g_ids`) — a typo in the config
/// graph shouldn't silently downgrade the configured reasoning
/// model.
fn resolve_local_rules_source_g_id(
    datalog: Option<&fluree_db_core::ledger_config::DatalogDefaults>,
    snapshot: &fluree_db_core::LedgerSnapshot,
    t: i64,
) -> Result<Option<fluree_db_core::GraphId>> {
    let Some(src) = datalog.and_then(|d| d.rules_source.as_ref()) else {
        return Ok(None);
    };
    if src.ledger.is_some() {
        // Cross-ledger — query-time resolver handles it.
        return Ok(None);
    }
    if src.at_t.is_some() {
        return Err(ApiError::ledger_config(
            "f:rulesSource with f:atT (temporal pinning) is not yet supported",
        ));
    }
    if src.trust_policy.is_some() {
        return Err(ApiError::ledger_config(
            "f:rulesSource with f:trustPolicy is not yet supported",
        ));
    }
    if src.rollback_guard.is_some() {
        return Err(ApiError::ledger_config(
            "f:rulesSource with f:rollbackGuard is not yet supported",
        ));
    }
    let g_id = match src.graph_selector.as_deref() {
        Some(iri) if iri == fluree_vocab::config_iris::DEFAULT_GRAPH => Some(0),
        Some(iri) => snapshot
            .graph_registry
            .existing_graph_id(iri, t)
            .map_err(|floor| {
                crate::policy_builder::dropped_source("f:rulesSource", iri, floor, t)
            })?,
        None => Some(0),
    };
    match g_id {
        Some(id) => Ok(Some(id)),
        None => Err(ApiError::ledger_config(format!(
            "f:rulesSource graph '{}' not found in this ledger's graph registry",
            src.graph_selector.as_deref().unwrap_or("<none>"),
        ))),
    }
}

/// Populate `DictNovelty` from a view's novelty overlay, routing through the
/// persisted dictionaries when a `BinaryIndexStore` is available.
///
/// This is the common pattern used across all historical view load paths.
fn populate_dict_novelty_from_view(
    dict_novelty: &mut DictNovelty,
    store: Option<&BinaryIndexStore>,
    novelty: Option<&Arc<fluree_db_novelty::Novelty>>,
) -> crate::Result<()> {
    if let Some(novelty) = novelty {
        fluree_db_binary_index::dict_novelty_safe::populate_dict_novelty_safe(
            dict_novelty,
            store,
            novelty.iter_flakes(IndexType::Spot),
        )
        .map_err(|e| ApiError::internal(format!("populate_dict_novelty_safe: {e}")))?;
    }
    Ok(())
}

/// Add to a historical view's novelty what the commits staged by value it
/// holds retract of big integers, read through the view's index, as a loaded
/// ledger's novelty has them ([`fluree_db_transact::resolve_by_value_retractions`]).
async fn resolve_historical_by_value(view: &mut GraphDb) -> Result<()> {
    let Some(novelty) = view.novelty.as_ref() else {
        return Ok(());
    };
    if novelty.by_value_ops().is_empty() {
        return Ok(());
    }
    let mut state =
        fluree_db_ledger::LedgerState::new((*view.snapshot).clone(), (**novelty).clone());
    fluree_db_transact::resolve_by_value_retractions(&mut state).await?;
    view.overlay = Arc::clone(&state.novelty) as Arc<dyn fluree_db_core::OverlayProvider>;
    view.novelty = Some(state.novelty);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlureeBuilder;

    /// A query over a view that arrives without a resolved config resolves it
    /// through the shared marker-keyed cache, so the next such query on the
    /// same ledger state hits instead of re-reading the config graph. Lives
    /// here rather than in `tests/` because `config_cache_get` is crate-private.
    ///
    /// Both memo shapes are covered: a resolved config on a configured ledger,
    /// and the "no config" result on an unconfigured one, which is what lets
    /// unconfigured ledgers skip the scan after the first miss.
    #[tokio::test]
    async fn read_path_populates_the_config_cache() {
        let fluree = FlureeBuilder::memory().build_memory();
        assert!(
            fluree.ledger_manager().is_some(),
            "harness: the cache lives on the ledger manager, which this builder must attach"
        );

        // --- configured ledger: memoizes Some(config) ---
        let configured = "cfgcache/configured:main";
        let ledger = fluree.create_ledger(configured).await.expect("create");
        let trig = format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <urn:fluree:{configured}#config> {{
                <urn:config:main> rdf:type f:LedgerConfig .
                <urn:config:main> f:reasoningDefaults <urn:config:reasoning> .
                <urn:config:reasoning> f:reasoningModes f:rdfs .
            }}
            "
        );
        fluree
            .stage_owned(ledger)
            .upsert_turtle(&trig)
            .execute()
            .await
            .expect("write config");

        let handle = fluree
            .ledger_cached(configured)
            .await
            .expect("cached handle");
        let state = fluree.ledger(configured).await.expect("ledger state");
        let key = state.novelty.config_write_t;
        assert!(
            handle.config_cache_get(key).await.is_none(),
            "nothing has resolved config yet, so the marker must miss"
        );

        let db = GraphDb::from_ledger_state(&state);
        let q = serde_json::json!({"select": "?s", "where": {"@id": "?s"}});
        fluree.query(&db, &q).await.expect("query");

        assert!(
            matches!(handle.config_cache_get(key).await, Some(Some(_))),
            "a read over a config-less view must resolve through the cache and memoize the config"
        );

        // --- unconfigured ledger: memoizes None ---
        let bare = "cfgcache/bare:main";
        let ledger = fluree.create_ledger(bare).await.expect("create");
        fluree
            .insert(
                ledger,
                &serde_json::json!({"@id": "http://example.org/a", "http://example.org/p": "v"}),
            )
            .await
            .expect("insert");
        let handle = fluree.ledger_cached(bare).await.expect("cached handle");
        let state = fluree.ledger(bare).await.expect("ledger state");
        let key = state.novelty.config_write_t;
        assert!(
            handle.config_cache_get(key).await.is_none(),
            "unconfigured: cold"
        );

        let db = GraphDb::from_ledger_state(&state);
        fluree.query(&db, &q).await.expect("query");

        assert!(
            matches!(handle.config_cache_get(key).await, Some(None)),
            "a read over an unconfigured ledger must memoize the no-config result"
        );
    }

    #[tokio::test]
    async fn test_view_not_found() {
        let fluree = FlureeBuilder::memory().build_memory();

        let result = fluree.db("nonexistent:main").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_view_after_create() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create a ledger
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        // Load as view
        let view = fluree.db("testdb:main").await.unwrap();

        assert_eq!(&*view.ledger_id, "testdb:main");
        assert_eq!(view.t, 0); // Genesis
        assert!(view.novelty().is_some());
    }

    #[tokio::test]
    async fn test_view_at_t() {
        use serde_json::json;

        let fluree = FlureeBuilder::memory().build_memory();

        // Create and transact
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let txn = json!({ "@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}] });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        // Load at t=0 (before transaction)
        let view = fluree.db_at_t("testdb:main", 0).await.unwrap();
        assert_eq!(view.t, 0);

        // Load at t=1 (after transaction)
        let view = fluree.db_at_t("testdb:main", 1).await.unwrap();
        assert_eq!(view.t, 1);
    }

    #[tokio::test]
    async fn test_view_at_future_time_error() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create a ledger at t=0
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        // Try to load at t=100 (future)
        let result = fluree.db_at_t("testdb:main", 100).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_wrap_reasoning() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        let view = fluree.db("testdb:main").await.unwrap();
        assert!(view.reasoning().is_none());

        let view = fluree.wrap_reasoning(view, ReasoningModes::owl2ql());
        assert!(view.reasoning().is_some());
        assert!(view.reasoning().unwrap().owl2ql);
    }
}
