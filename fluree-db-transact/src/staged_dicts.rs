//! Dictionary coverage for reads over uncommitted state.
//!
//! A [`BinaryRangeProvider`] resolves overlay flakes through the persisted
//! dictionaries plus the ledger's [`DictNovelty`]. Both are committed-state
//! artefacts: the subjects and strings a transaction is *introducing* are in
//! neither, so any binary-lane read over a [`StagedLedger`] — SHACL
//! validation, `f:postState` policy conditions — fails to translate exactly
//! the flakes the transaction is about, logs a WARN per probe, and falls back
//! to raw-flake merging of the whole graph novelty.
//!
//! [`attach_staged_dicts`] gives a staged view a provider whose dictionaries
//! are the base ones extended by the staged flakes: a
//! [`DictNovelty::layered_over`] delta over a shared `Arc` of the committed
//! dictionary, so the cost is proportional to the staged flakes however far
//! the indexer trails the head. The extension is view-local: commit rebuilds
//! the provider from the ledger's canonical dictionaries (see `commit_txn`),
//! so the ids minted here never reach a committed state, and the staged
//! view's own [`content_version`](fluree_db_core::OverlayProvider::content_version)
//! keeps every cross-query translation cache from serving its products for
//! the committed state.
//!
//! [`detach_binary_provider`] / [`attach_binary_provider`] bracket in-place
//! dictionary mutation on a [`LedgerState`] whose snapshot already carries a
//! provider: the provider pins `Arc` clones of the dictionaries, so mutating
//! with it attached both deep-clones them (`Arc::make_mut`) and leaves the
//! provider reading the pre-mutation copies.

use crate::error::{Result, TransactError};
use fluree_db_binary_index::dict_novelty_safe::populate_dict_novelty_safe;
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::{DictNovelty, Flake, RuntimeSmallDicts};
use fluree_db_ledger::{LedgerState, StagedLedger};
use fluree_db_query::BinaryRangeProvider;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) fn provider_of(state: &LedgerState) -> Option<&BinaryRangeProvider> {
    state
        .snapshot
        .range_provider
        .as_ref()
        .and_then(|rp| rp.as_any().downcast_ref::<BinaryRangeProvider>())
}

/// A base state's dictionaries extended, view-locally, by a set of staged
/// flakes (see [`staged_dicts`]).
pub struct StagedDicts {
    pub store: Arc<BinaryIndexStore>,
    pub dict_novelty: Arc<DictNovelty>,
    pub runtime_small_dicts: Arc<RuntimeSmallDicts>,
}

impl StagedDicts {
    /// A range provider over these dictionaries.
    pub fn provider(
        &self,
        namespace_codes_fallback: Arc<HashMap<u16, String>>,
    ) -> Arc<BinaryRangeProvider> {
        Arc::new(BinaryRangeProvider::new(
            Arc::clone(&self.store),
            Arc::clone(&self.dict_novelty),
            Arc::clone(&self.runtime_small_dicts),
            Some(namespace_codes_fallback),
        ))
    }
}

/// Extend `base`'s dictionaries with the subjects and strings `staged`
/// introduces.
///
/// `None` when there is nothing to cover: no staged flakes, no binary
/// provider on the base (genesis / overlay-only state — the range path there
/// never translates), or an uninitialized dictionary. The extension is a
/// layer over the base dictionary, populated persisted-first, so an id is
/// minted only for entries in neither the persisted dictionary nor the
/// committed novelty layer, and nothing of the base is copied.
pub fn staged_dicts(base: &LedgerState, staged: &[Flake]) -> Result<Option<StagedDicts>> {
    if staged.is_empty() {
        return Ok(None);
    }
    let Some(brp) = provider_of(base) else {
        return Ok(None);
    };
    if !brp.dict_novelty().is_initialized() {
        return Ok(None);
    }
    let store = Arc::clone(brp.store());
    let mut dict_novelty = DictNovelty::layered_over(Arc::clone(brp.dict_novelty()));
    populate_dict_novelty_safe(&mut dict_novelty, Some(&store), staged.iter())
        .map_err(|e| TransactError::FlakeGeneration(format!("staged dict novelty layer: {e}")))?;
    let mut runtime_small_dicts = (**brp.runtime_small_dicts()).clone();
    runtime_small_dicts.populate_from_flakes(staged);
    Ok(Some(StagedDicts {
        store,
        dict_novelty: Arc::new(dict_novelty),
        runtime_small_dicts: Arc::new(runtime_small_dicts),
    }))
}

/// Attach a range provider whose dictionaries cover the staged flakes.
///
/// No-op when [`staged_dicts`] has nothing to cover or when it has already
/// been attached. Runs only before a read of the staged view (SHACL
/// validation, post-state policy conditions), so a transaction that never
/// reads its own staged state pays nothing.
pub fn attach_staged_dicts(view: &mut StagedLedger) -> Result<()> {
    if view.dicts_cover_staged() {
        return Ok(());
    }
    let Some(dicts) = staged_dicts(view.base(), view.staged_flakes())? else {
        return Ok(());
    };
    let provider = dicts.provider(view.base().snapshot.shared_namespaces());
    Arc::make_mut(&mut view.base_mut().snapshot).range_provider = Some(provider);
    view.set_dicts_cover_staged();
    Ok(())
}

/// Detach the snapshot's binary range provider, returning its store so
/// [`attach_binary_provider`] can rebuild it once the dictionaries have been
/// mutated in place. `None` when no binary provider was attached — callers
/// must then leave the state provider-less, preserving the genesis /
/// no-index shape.
pub fn detach_binary_provider(state: &mut LedgerState) -> Option<Arc<BinaryIndexStore>> {
    let store = provider_of(state).map(|brp| Arc::clone(brp.store()))?;
    Arc::make_mut(&mut state.snapshot).range_provider = None;
    Some(store)
}

/// Rebuild the binary range provider over `store` and the state's current
/// dictionaries, so reads through the snapshot resolve every subject and
/// string the state's `dict_novelty` now knows.
pub fn attach_binary_provider(state: &mut LedgerState, store: Arc<BinaryIndexStore>) {
    let provider = Arc::new(BinaryRangeProvider::new(
        store,
        Arc::clone(&state.dict_novelty),
        Arc::clone(&state.runtime_small_dicts),
        Some(state.snapshot.shared_namespaces()),
    ));
    Arc::make_mut(&mut state.snapshot).range_provider = Some(provider);
}

/// The graphs `store` still indexes that a drop after its `max_t` took: what
/// it holds of them is no longer visible. Empty on every ledger that never
/// dropped a graph, and once an index build past the drop purged them.
pub fn graphs_to_hide(
    store: &BinaryIndexStore,
    registry: &fluree_db_core::GraphRegistry,
) -> Vec<fluree_db_core::GraphId> {
    if !registry.has_drops() {
        return Vec::new();
    }
    registry
        .dropped_after(store.max_t())
        .into_iter()
        .filter(|g_id| store.has_graph_index(*g_id))
        .collect()
}

/// `store` less the graphs [`graphs_to_hide`] names, for a store about to be
/// attached to a ledger whose registry is `registry`.
pub fn store_without_dropped_graphs(
    store: BinaryIndexStore,
    registry: &fluree_db_core::GraphRegistry,
) -> BinaryIndexStore {
    let hidden = graphs_to_hide(&store, registry);
    if hidden.is_empty() {
        store
    } else {
        store.without_graphs(&hidden)
    }
}

/// Read the class tables of `g_ids` from `store`'s statistics store, when the
/// index keeps them there, so dropping those graphs takes their tables out of
/// the ledger-wide union ([`fluree_db_core::LedgerSnapshot::forget_graph_stats`]).
/// Call before applying the drops; a table that cannot be read leaves the
/// union as it was.
pub async fn read_dropped_class_tables(
    snapshot: &fluree_db_core::LedgerSnapshot,
    store: &BinaryIndexStore,
    g_ids: &[fluree_db_core::GraphId],
) {
    let spilled = snapshot
        .stats
        .as_ref()
        .is_some_and(|s| s.class_placement.detail_in_store());
    if !spilled || g_ids.is_empty() {
        return;
    }
    if let Err(e) = store
        .load_class_tables(g_ids, snapshot.stats_predicate_keys(), None)
        .await
    {
        tracing::warn!(error = %e, "class tables of dropped graphs unreadable; union kept");
    }
}

/// Make `state` read the graphs a drop took after its index's `max_t` from
/// novelty alone, by swapping in a store without them
/// ([`BinaryIndexStore::without_graphs`]) for the range provider and
/// `binary_store` both. Call after anything that applies a commit's drops or
/// attaches a store; a no-op when there is nothing to hide. Returns whether
/// it swapped the store, which a holder of the store elsewhere then follows.
pub fn hide_dropped_graphs(state: &mut LedgerState) -> bool {
    let Some(brp) = provider_of(state) else {
        return false;
    };
    let hidden = graphs_to_hide(brp.store(), &state.snapshot.graph_registry);
    if hidden.is_empty() {
        return false;
    }
    let masked = Arc::new(brp.store().without_graphs(&hidden));
    let provider = Arc::new(BinaryRangeProvider::new(
        Arc::clone(&masked),
        Arc::clone(brp.dict_novelty()),
        Arc::clone(brp.runtime_small_dicts()),
        Some(state.snapshot.shared_namespaces()),
    ));
    Arc::make_mut(&mut state.snapshot).range_provider = Some(provider);
    if state.binary_store.is_some() {
        state.binary_store = Some(fluree_db_ledger::TypeErasedStore(masked));
    }
    true
}
