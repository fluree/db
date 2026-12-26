//! Transaction APIs (stage + commit) for Fluree DB
//!
//! This module wires `fluree-db-transact` + nameservice publishing + optional
//! indexing triggers into the high-level `fluree-db-api` surface.

use std::collections::HashMap;
use std::sync::Arc;

use crate::config_resolver;
use crate::wasm_compat::IndexerHandle;
use crate::{ApiError, Result};
use crate::{TrackedErrorResponse, Tracker, TrackingOptions, TrackingTally};
use fluree_db_core::ledger_config::LedgerConfig;
use fluree_db_core::LedgerId;
use fluree_db_core::{
    range_with_overlay, FlakeValue, GraphId, IndexType, RangeMatch, RangeOptions, RangeTest, Sid,
};
use fluree_db_ledger::{IndexConfig, LedgerState, StagedLedger};
use fluree_db_novelty::TxnMetaEntry;
use fluree_db_query::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
#[cfg(feature = "shacl")]
use fluree_db_shacl::ShaclEngine;
use fluree_db_transact::stage_with_graph_delta as stage_txn;
#[cfg(feature = "shacl")]
use fluree_db_transact::validate_view_with_shacl;
use fluree_db_transact::{
    commit as commit_txn, parse_transaction, CommitOpts, CommitReceipt, GraphSel,
    NamespaceRegistry, Placement, StageOptions, Txn, TxnOpts, TxnType,
};
use fluree_vocab::config_iris;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Routing stamp site for the streaming Turtle insert: `proceed` when the
/// document parsed as Turtle, a fallback when it was TriG.
pub const TURTLE_INSERT_SITE: &str = "turtle_insert";

/// Stable id for a JSON-LD upsert payload, used as its blank-node skolem
/// scope. (RDF text derives its scope from the parsed statements instead;
/// see [`fluree_db_transact::parse_rdf_text_txn`].)
///
/// Streams the JSON through the hasher rather than serializing it to a
/// `String` first, so a bulk payload does not pay a second full copy of
/// itself.
fn upsert_payload_id(txn_json: &JsonValue) -> u64 {
    use std::io::Write;
    use xxhash_rust::xxh64::Xxh64;

    struct HashWriter(Xxh64);
    impl Write for HashWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut w = HashWriter(Xxh64::new(0));
    let _ = w.write_all(b"fluree:upsert\0");
    let _ = serde_json::to_writer(&mut w, txn_json);
    w.0.digest()
}

/// Stages an ordered sequence of transactions into ONE commit, each observing
/// the previous ones' writes through a *virtual state* — the machinery behind
/// SPARQL 1.1 `;`-separated updates (roadmap D-10) and the Cypher sequential
/// write driver.
///
/// Per staged operation:
/// 1. the op stages against the current virtual state with the FULL pipeline
///    (namespace adoption, policy, SHACL, uniqueness) — per-op validation is a
///    documented semantics choice (see `stage_transaction_from_txns`). Its
///    config, shapes and uniqueness constraints come from the state before
///    the request ([`RequestGovernance`]), read once for all operations;
/// 2. its flakes fold into the merged set re-stamped to the final commit `t`
///    (`base.t() + 1`), last-wins per fact identity `(g, s, p, o, dt, m)`,
///    less the facts a later operation reversed (see [`Self::finish`]);
/// 3. (when `advance`) the flakes overlay onto the state as committed novelty
///    (a commit-record-less "virtual commit",
///    [`LedgerState::apply_staged_flakes_for_sequential_staging`]) so the next
///    operation — or a caller's probe query via [`Self::state`] — observes
///    them.
///
/// [`Self::finish`] layers the merged fold over the ORIGINAL base, so
/// `build_commit` stamps `t+1` and applies the union envelope deltas exactly
/// as a single-operation commit would, and runs the config guard over it once.
pub(crate) struct SequentialStager {
    original: LedgerState,
    final_t: i64,
    folded: Vec<fluree_db_core::Flake>,
    /// The op each folded fact was FIRST staged with, by `folded` index. A
    /// fact whose first and last ops differ may net to no change; see
    /// [`Self::finish`].
    first_ops: Vec<bool>,
    /// The retraction each fact first staged as a retraction was staged
    /// with, by `folded` index, kept once a later operation overwrote it.
    /// That retraction was staged against the base, so it names the fact as
    /// the base stores it; a later one may name it as an earlier operation
    /// wrote it. See [`Self::drop_reversed_facts`].
    first_retractions: FxHashMap<usize, fluree_db_core::Flake>,
    fold_index: FxHashMap<SequentialFactKey, usize>,
    /// Simulated sequential per-op graph-id assignment, so the merged view's
    /// routing matches the ids each op's staging (and each intermediate
    /// envelope apply) used.
    sim_registry: fluree_db_core::GraphRegistry,
    /// Graphs of the ORIGINAL base an operation dropped, which the commit
    /// records. `original` reads without them from the first such drop on.
    drops: std::collections::BTreeSet<GraphId>,
    merged_graph_iris: Vec<String>,
    seen_graph_iris: std::collections::HashSet<String>,
    txn_meta: Vec<TxnMetaEntry>,
    last_ns_registry: Option<NamespaceRegistry>,
    /// Union of every operation's namespace allocations, relative to the
    /// ORIGINAL base. The per-op staging registry allocates namespaces the
    /// lowering delta never saw (most importantly the namespace of a
    /// `GRAPH <iri>` name, split off at staging-time routing) — those must
    /// (i) reach the virtual state so the between-ops apply can route the
    /// op's own flakes (a graph flake's Sid is unresolvable otherwise),
    /// (ii) be baked into the next op's registry base so code assignment
    /// stays globally consistent, and (iii) reach the final commit
    /// envelope even when a later op's registry re-derives them from the
    /// virtual snapshot (which makes them look pre-existing and drop out
    /// of that op's delta).
    union_ns_delta: std::collections::HashMap<u16, String>,
    /// The virtual state. `None` only after a `stage(…, advance: false)`
    /// consumed it (the caller declared no further reads).
    current: Option<LedgerState>,
    /// Every operation's scope merged; bounded only while all of them are.
    scope: WriteScope,
    /// What governs every operation: the state before the request.
    governance: RequestGovernance,
    /// Staged as one operation of an enclosing request, which shares this
    /// governance and runs the config guard over its own merged result.
    nested: bool,
    /// The planner stats every virtual state plans from: those of the state
    /// the request began on, estimates only. Built at the first operation
    /// that advances the state (`None` until then).
    planner_stats: Option<Option<Arc<fluree_db_core::StatsView>>>,
}

/// Fact identity for the sequential fold: `(g, s, p)` and the object as
/// storage tells it apart ([`fluree_db_transact::FactTerm`]). A delete that
/// retracts the stored term and an insert that writes the same value with
/// more detail than the index keeps are one fact, as they are to storage.
type SequentialFactKey = (Option<Sid>, Sid, Sid, fluree_db_transact::FactTerm);

impl SequentialStager {
    pub(crate) fn new(ledger: LedgerState, policy: Option<&crate::PolicyContext>) -> Self {
        let final_t = ledger.t() + 1;
        Self {
            original: ledger.clone(),
            final_t,
            folded: Vec::new(),
            first_ops: Vec::new(),
            first_retractions: FxHashMap::default(),
            fold_index: FxHashMap::default(),
            sim_registry: ledger.snapshot.graph_registry.clone(),
            drops: std::collections::BTreeSet::new(),
            merged_graph_iris: Vec::new(),
            seen_graph_iris: std::collections::HashSet::new(),
            txn_meta: Vec::new(),
            last_ns_registry: None,
            union_ns_delta: std::collections::HashMap::new(),
            governance: RequestGovernance::new(ledger.clone(), policy),
            nested: false,
            current: Some(ledger),
            scope: WriteScope::Subjects(FxHashSet::default()),
            planner_stats: None,
        }
    }

    /// A stager for one operation of an enclosing request (a multi-operation
    /// SPARQL update or Cypher statement staged in a [`crate::Transaction`]):
    /// its operations are governed by the enclosing request's state, and the
    /// config guard is left to the enclosing request's merged result.
    pub(crate) fn within(ledger: LedgerState, request: &RequestGovernance) -> Self {
        Self {
            governance: request.clone(),
            nested: true,
            ..Self::new(ledger, None)
        }
    }

    /// A stager for the same request staged again from the base it began on
    /// (after a failed operation, or to roll back to a savepoint): it keeps
    /// the request's governance, the model-ledger heads it read included.
    pub(crate) fn resume(ledger: LedgerState, governance: RequestGovernance) -> Self {
        Self {
            governance,
            ..Self::new(ledger, None)
        }
    }

    /// What governs the request's operations.
    pub(crate) fn governance(&self) -> &RequestGovernance {
        &self.governance
    }

    /// Whether the virtual state is built: false only after a
    /// `stage(…, advance: false)`.
    pub(crate) fn has_state(&self) -> bool {
        self.current.is_some()
    }

    /// The current virtual state (base + every staged operation so far).
    /// Probe queries against it observe earlier operations' writes.
    pub(crate) fn state(&self) -> &LedgerState {
        self.current
            .as_ref()
            .expect("virtual state consumed by a final non-advancing stage")
    }

    /// Stage one transaction against the virtual state and fold its flakes.
    /// `advance: false` skips the virtual-state apply — valid only for the
    /// final operation of a run whose caller does no further probes. Returns
    /// the number of flakes the operation staged.
    pub(crate) async fn stage(
        &mut self,
        fluree: &crate::Fluree,
        txn: Txn,
        index_config: Option<&IndexConfig>,
        tracker: Option<&Tracker>,
        advance: bool,
    ) -> Result<usize> {
        self.stage_with(advance, |state, request| async move {
            fluree
                .stage_txn_governed(
                    state,
                    txn,
                    index_config,
                    request.policy(),
                    tracker,
                    Some(&request),
                )
                .await
        })
        .await
    }

    /// [`Self::stage`] for an operation staged by any staging entry point:
    /// `stage` receives the virtual state and the request's governance, which
    /// it must stage under (the staging entry points take it as `request`),
    /// and returns its [`StageResult`]. A stage that fails, or whose future is
    /// dropped, before `stage` returns leaves the stager as it was. One that
    /// fails or is dropped after it, applying the result (a read of the
    /// index's dictionaries can fail there), leaves it with no state
    /// ([`Self::has_state`] is false), to be staged again from the base.
    pub(crate) async fn stage_with<F, Fut>(&mut self, advance: bool, stage: F) -> Result<usize>
    where
        F: FnOnce(LedgerState, RequestGovernance) -> Fut,
        Fut: std::future::Future<Output = Result<StageResult>>,
    {
        let state = self
            .current
            .clone()
            .expect("virtual state consumed by a final non-advancing stage");
        let result = stage(state, self.governance.clone()).await?;
        // Released before the apply below, whose copy-on-write would
        // otherwise deep-copy everything this pre-operation state shares.
        self.current = None;
        if !result.view.graph_drops().is_empty() {
            let mut ns_registry = result.ns_registry.clone();
            self.drop_graphs(result.view.graph_drops(), &mut ns_registry)
                .await;
        }
        // The staged delta, which includes graphs `GRAPH ?g` templates resolved
        // to; needed to advance the virtual state between operations.
        let graph_iris: Vec<String> = result.graph_delta.values().cloned().collect();

        // The op's FULL namespace delta: lowering allocations (adopted into
        // the staging registry) PLUS staging-time allocations — relative to
        // the op's base, i.e. the virtual state, which the union re-bases
        // onto the original snapshot.
        let ns_delta = result.ns_registry.delta().clone();
        for (code, prefix) in &ns_delta {
            self.union_ns_delta
                .entry(*code)
                .or_insert_with(|| prefix.clone());
        }

        for iri in &graph_iris {
            if self.seen_graph_iris.insert(iri.clone()) {
                self.merged_graph_iris.push(iri.clone());
            }
        }
        self.sim_registry.apply_delta(graph_iris.iter());

        self.txn_meta.extend(result.txn_meta);
        self.last_ns_registry = Some(result.ns_registry);
        self.scope = std::mem::replace(&mut self.scope, WriteScope::Unbounded).merge(result.scope);

        let (mut state_i, flakes_i) = result.view.into_parts();
        let staged_count = flakes_i.len();
        let ids = fluree_db_transact::FactIdentity::new(&self.original);
        for flake in &flakes_i {
            let mut merged = flake.clone();
            merged.t = self.final_t;
            let key: SequentialFactKey = (
                merged.g.clone(),
                merged.s.clone(),
                merged.p.clone(),
                ids.of_flake(&merged),
            );
            match self.fold_index.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => {
                    let i = *entry.get();
                    let replaced = std::mem::replace(&mut self.folded[i], merged);
                    if !self.first_ops[i] {
                        self.first_retractions.entry(i).or_insert(replaced);
                    }
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(self.folded.len());
                    self.first_ops.push(merged.op);
                    self.folded.push(merged);
                }
            }
        }

        if advance {
            // Detach the range provider around the in-place dictionary
            // mutation: attached, it pins the dictionaries (so `make_mut`
            // deep-clones them) and would keep reading the pre-op copies,
            // leaving the next operation's WHERE unable to translate the
            // subjects this one introduced.
            let store = fluree_db_transact::detach_binary_provider(&mut state_i);
            // The `t` this operation staged at, which its own drops took: the
            // virtual state's next, past the request's commit `t` once earlier
            // operations advanced it.
            let op_t = state_i.t() + 1;
            state_i.apply_staged_flakes_for_sequential_staging(
                flakes_i,
                &ns_delta,
                graph_iris.iter().map(String::as_str),
                // Against the index, as a commit registers them.
                |dict, flakes| {
                    fluree_db_binary_index::dict_novelty_safe::populate_dict_novelty_safe(
                        dict,
                        store.as_deref(),
                        flakes.iter(),
                    )
                },
            )?;
            // A graph an earlier operation dropped exists again once this one
            // writes it, as it will once the request commits.
            state_i.revive_graphs(graph_iris.iter().map(String::as_str), op_t);
            if let Some(store) = store {
                fluree_db_transact::attach_binary_provider(&mut state_i, store);
            }
            // The next operation, and any probe of this state, plans from the
            // base state's stats rather than assembling them over the whole
            // novelty window again: the state differs from the base only by
            // this request's own flakes. Estimates only, so a licence the
            // stats grant the base (a property's objects all refs) can't be
            // read for this state.
            if staged_count > 0 {
                let original = &self.original;
                let pinned = self.planner_stats.get_or_insert_with(|| {
                    let base = crate::view::GraphDb::from_ledger_state(original);
                    fluree_db_query::planner_stats_view(base.as_graph_db_ref())
                        .map(|view| Arc::new((*view).clone().estimates_only()))
                });
                if let Some(stats) = pinned {
                    state_i.pin_planner_stats(Arc::clone(stats));
                }
            }
            self.current = Some(state_i);
        }
        Ok(staged_count)
    }

    /// An operation dropped `g_ids`: what earlier operations wrote to them is
    /// gone with the rest of what they held, and a graph of the ORIGINAL base
    /// among them is dropped by the commit, so `original` — what the merged
    /// fold is judged against and layered over — reads without it. A graph
    /// the request itself introduced is simply not registered, unless a later
    /// operation writes it again.
    async fn drop_graphs(&mut self, g_ids: &[GraphId], ns_registry: &mut NamespaceRegistry) {
        let mut graphs: FxHashSet<Option<Sid>> = FxHashSet::default();
        let mut of_original: Vec<GraphId> = Vec::new();
        for &g_id in g_ids {
            if g_id == fluree_db_core::DEFAULT_GRAPH_ID {
                graphs.insert(None);
                of_original.push(g_id);
                continue;
            }
            let Some(iri) = self.sim_registry.iri_for_graph_id(g_id).map(str::to_string) else {
                continue;
            };
            graphs.insert(Some(ns_registry.sid_for_iri(&iri)));
            if self
                .original
                .snapshot
                .graph_registry
                .assigned_graph_id(&iri)
                == Some(g_id)
            {
                of_original.push(g_id);
            }
            if self.seen_graph_iris.remove(&iri) {
                self.merged_graph_iris.retain(|seen| *seen != iri);
            }
        }

        let folded = std::mem::take(&mut self.folded);
        let first_ops = std::mem::take(&mut self.first_ops);
        let mut first_retractions = std::mem::take(&mut self.first_retractions);
        for (i, (flake, first_op)) in folded.into_iter().zip(first_ops).enumerate() {
            if graphs.contains(&flake.g) {
                continue;
            }
            if let Some(retraction) = first_retractions.remove(&i) {
                self.first_retractions.insert(self.folded.len(), retraction);
            }
            self.folded.push(flake);
            self.first_ops.push(first_op);
        }

        if !of_original.is_empty() {
            self.original
                .apply_graph_drops(&of_original, self.final_t)
                .await;
            fluree_db_transact::hide_dropped_graphs(&mut self.original);
            self.drops.extend(of_original);
        }
        let ids = fluree_db_transact::FactIdentity::new(&self.original);
        self.fold_index = self
            .folded
            .iter()
            .enumerate()
            .map(|(i, flake)| {
                let key: SequentialFactKey = (
                    flake.g.clone(),
                    flake.s.clone(),
                    flake.p.clone(),
                    ids.of_flake(flake),
                );
                (key, i)
            })
            .collect();
    }

    /// Drop the folded facts that a later operation reversed back to how the
    /// ORIGINAL base had them: asserted then retracted when the base lacks
    /// the fact, or retracted then re-asserted when it has it. Last-wins
    /// alone would commit the final op — a retraction of a fact the ledger
    /// never held, for `INSERT x ; DELETE x`. Only facts whose first and last
    /// ops differ are looked up for that; the base decides because staging
    /// still stages an assert of a fact already present, so a first-op assert
    /// does not say what the base held. (A first-op retraction does: staging
    /// only retracts a stored fact.)
    ///
    /// The base is asked through [`CurrentFacts::all_named_by`], by the
    /// identity the fold keyed the fact by. Every retraction that stays
    /// retracts the fact as the base stores it, under every term the base
    /// holds it by: an earlier operation may have written the value with
    /// more detail than the index keeps (a `main` root keeps no big integer
    /// subtype), so the fold's one retraction can stand for several stored
    /// terms. A fact whose first op retracted is that first retraction
    /// again, which staging read from the base.
    ///
    /// [`CurrentFacts::all_named_by`]: fluree_db_transact::CurrentFacts::all_named_by
    async fn drop_reversed_facts(&mut self) -> Result<()> {
        for (i, first) in std::mem::take(&mut self.first_retractions) {
            if !self.folded[i].op {
                self.folded[i] = first;
            }
        }
        let asked: Vec<usize> = (0..self.folded.len())
            .filter(|&i| {
                let f = &self.folded[i];
                f.op != self.first_ops[i]
            })
            .collect();
        if asked.is_empty() {
            return Ok(());
        }
        // A graph the base does not have holds nothing: no slot to ask.
        let slots: Vec<(usize, fluree_db_transact::Slot)> = asked
            .iter()
            .filter_map(|&i| {
                let f = &self.folded[i];
                fluree_db_transact::Slot::in_ledger(&self.original, &f.g, &f.s, &f.p)
                    .map(|slot| (i, slot))
            })
            .collect();
        let items: Vec<(fluree_db_transact::Slot, &fluree_db_core::Flake)> = slots
            .iter()
            .map(|(i, slot)| (slot.clone(), &self.folded[*i]))
            .collect();
        let named = fluree_db_transact::CurrentFacts::new(&self.original)
            .all_named_by(&items)
            .await?;
        let mut stored: HashMap<usize, Vec<fluree_db_transact::StoredFact>> = slots
            .iter()
            .zip(named)
            .map(|((i, _), facts)| (*i, facts))
            .collect();
        let mut keep = vec![true; self.folded.len()];
        let mut more = Vec::new();
        for i in asked {
            let held = stored.remove(&i).unwrap_or_default();
            if self.folded[i].op {
                // Retracted then re-asserted: a restatement when the base
                // holds the fact.
                keep[i] = held.is_empty();
                continue;
            }
            let mut retractions = held
                .into_iter()
                .map(|fact| fact.retract(self.final_t).into_flake());
            match retractions.next() {
                Some(first) => {
                    self.folded[i] = first;
                    more.extend(retractions);
                }
                // Asserted then retracted, of a fact the base lacks.
                None => keep[i] = false,
            }
        }
        if keep.iter().any(|k| !k) {
            let mut keep = keep.into_iter();
            self.folded.retain(|_| keep.next().unwrap_or(true));
        }
        self.folded.extend(more);
        Ok(())
    }

    /// Merge every staged operation into one [`StageResult`] over the
    /// ORIGINAL base, and run the config guard over it: the request is
    /// judged by what it commits, not by the order of its operations. Valid
    /// with zero staged operations (an all-no-op run): the result is an empty
    /// staged view.
    pub(crate) async fn finish(mut self) -> Result<StageResult> {
        let graphs_staged: FxHashSet<Option<Sid>> =
            self.folded.iter().map(|flake| flake.g.clone()).collect();
        self.drop_reversed_facts().await?;
        let graphs_kept: FxHashSet<Option<Sid>> =
            self.folded.iter().map(|flake| flake.g.clone()).collect();
        // Graphs whose every staged fact a later operation reversed.
        let netted_away: FxHashSet<Sid> = graphs_staged
            .difference(&graphs_kept)
            .filter_map(Clone::clone)
            .collect();
        let mut ns_registry = match self.last_ns_registry {
            Some(reg) => reg,
            None => NamespaceRegistry::from_db(&self.original.snapshot),
        };
        // Re-adopt the union so the commit envelope's `take_delta` carries
        // EVERY operation's allocations relative to the original base — the
        // last op's own delta omits whatever the virtual snapshot already
        // baked in from earlier ops.
        ns_registry
            .adopt_delta_for_persistence(&self.union_ns_delta)
            .map_err(|e| {
                ApiError::internal(format!(
                    "multi-op namespace delta union conflicts with final registry: {e}"
                ))
            })?;

        // Graph routing for the merged view + the union graph delta the
        // commit envelope persists (values drive the registry apply; ids
        // are the simulated sequential assignment for view-consistency).
        let mut reverse_graph: HashMap<Sid, GraphId> = HashMap::new();
        for (g_id, iri) in self.sim_registry.iter_entries() {
            reverse_graph.insert(ns_registry.sid_for_iri(iri), g_id);
        }
        let mut graph_delta: FxHashMap<fluree_db_core::GraphId, String> = FxHashMap::default();
        for iri in &self.merged_graph_iris {
            if let Some(g_id) = self.sim_registry.assigned_graph_id(iri) {
                graph_delta.insert(g_id, iri.clone());
            }
        }
        // A graph the request introduced and then emptied again is not
        // registered, as a reversed fact in the default graph is not
        // committed. The ids here are the simulation's; the commit registers
        // graphs by IRI, so leaving one out renumbers nothing.
        graph_delta.retain(|_, iri| !netted_away.contains(&ns_registry.sid_for_iri(iri)));

        let mut view = StagedLedger::new(self.original, self.folded, &reverse_graph)?
            .with_graph_drops(self.drops.into_iter().collect());
        if !self.nested {
            let policy = self.governance.policy();
            guard_request_view(&mut view, &ns_registry, &graph_delta, policy).await?;
        }
        Ok(StageResult {
            view,
            ns_registry,
            scope: self.scope,
            txn_meta: self.txn_meta,
            graph_delta,
            sync_graph: None,
        })
    }
}

fn ledger_id_from_txn(txn_json: &JsonValue) -> Result<&str> {
    let obj = txn_json
        .as_object()
        .ok_or_else(|| ApiError::config("Invalid transaction, missing required key: ledger."))?;
    obj.get("ledger")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ApiError::config("Invalid transaction, missing required key: ledger."))
}

/// Input parameters for tracked transactions with policy enforcement.
///
/// Bundles the common transaction parameters to reduce argument count.
pub struct TrackedTransactionInput<'a> {
    /// Transaction type (insert, delete, etc.)
    pub txn_type: TxnType,
    /// Transaction JSON body
    pub txn_json: &'a JsonValue,
    /// Transaction options
    pub txn_opts: TxnOpts,
    /// Policy context for access control
    pub policy: &'a crate::PolicyContext,
}

impl<'a> TrackedTransactionInput<'a> {
    /// Create new tracked transaction input.
    pub fn new(
        txn_type: TxnType,
        txn_json: &'a JsonValue,
        txn_opts: TxnOpts,
        policy: &'a crate::PolicyContext,
    ) -> Self {
        Self {
            txn_type,
            txn_json,
            txn_opts,
            policy,
        }
    }
}

/// A document that does not parse is a Turtle parse error (HTTP 400,
/// `TURTLE_PARSE`), whichever part of it failed; anything else the document
/// raised stays the transaction error it is.
fn rdf_text_error(e: fluree_db_transact::TransactError) -> ApiError {
    match e {
        fluree_db_transact::TransactError::Turtle(e) => ApiError::Turtle(e),
        other => other.into(),
    }
}

/// Create a tracker for fuel limits only (no time/policy tracking).
///
/// This mirrors query behavior: even non-tracked transactions respect max-fuel.
fn tracker_for_limits(txn_json: &JsonValue) -> Tracker {
    let opts = txn_json.as_object().and_then(|o| o.get("opts"));
    let tracking = TrackingOptions::from_opts_value(opts);
    match tracking.max_fuel.filter(|limit| *limit > 0) {
        Some(limit) => Tracker::new(TrackingOptions {
            track_time: false,
            track_fuel: true,
            track_policy: false,
            max_fuel: Some(limit),
        }),
        None => Tracker::disabled(),
    }
}

// =============================================================================
// Config-driven transaction helpers (shacl feature only)
// =============================================================================

/// Load config from the pre-transaction ledger state.
///
/// INVARIANT: Reads config as-of the input `LedgerState` only (head t
/// before staging). Config mutations inside the staged transaction
/// CANNOT relax constraints for that same transaction. A multi-operation
/// request reads it once, from the state before the request
/// ([`RequestGovernance`]), so no operation relaxes another's.
///
/// A read failure fails the transaction: without the config there is no
/// telling what SHACL or uniqueness would have enforced, and reading it as
/// "no config" would admit the write unchecked.
pub(crate) async fn load_transaction_config(
    ledger: &LedgerState,
) -> std::result::Result<Option<Arc<LedgerConfig>>, fluree_db_transact::TransactError> {
    config_resolver::resolve_ledger_config(&ledger.snapshot, &*ledger.novelty, ledger.t())
        .await
        .map(|config| config.map(Arc::new))
        .map_err(|e| fluree_db_transact::TransactError::ConfigUnavailable(e.to_string()))
}

/// How `ledger` stores lists, read from its config at its head, the state a
/// transaction stages on. A data model this release does not know refuses
/// the write: storing under the wrong model would corrupt the ledger.
pub(crate) async fn list_storage_for_write(
    ledger: &LedgerState,
) -> std::result::Result<
    fluree_db_core::ledger_config::ListStorage,
    fluree_db_transact::TransactError,
> {
    let model = config_resolver::resolve_data_model(&ledger.snapshot, &*ledger.novelty, ledger.t())
        .await
        .map_err(|e| fluree_db_transact::TransactError::ConfigUnavailable(e.to_string()))?;
    match model {
        None => Ok(fluree_db_core::ledger_config::ListStorage::Compact),
        Some(model) => model.list_storage().map_err(|unknown| {
            fluree_db_transact::TransactError::UnsupportedFeature(format!(
                "the ledger's data model holds {}, which this release does not know, so it \
                 writes nothing to the ledger",
                unknown.join(", ")
            ))
        }),
    }
}

/// [`list_storage_for_write`], memoized on the ledger's handle. The setting
/// is read from the config graph, which changes only when the config-write
/// marker advances; the index `t` in the key covers a reindex resetting it.
async fn list_storage_cached(
    fluree: &crate::Fluree,
    ledger: &LedgerState,
) -> std::result::Result<
    fluree_db_core::ledger_config::ListStorage,
    fluree_db_transact::TransactError,
> {
    let handle = match fluree.ledger_manager() {
        Some(mgr) => mgr.get_loaded_handle(&ledger.snapshot.ledger_id).await,
        None => None,
    };
    let key = (ledger.snapshot.t, ledger.novelty.config_write_t);
    if let Some(hit) = match &handle {
        Some(handle) => handle.list_storage_cache_get(key).await,
        None => None,
    } {
        return Ok(hit);
    }
    let storage = list_storage_for_write(ledger).await?;
    if let Some(handle) = handle {
        handle.list_storage_cache_put(key, storage).await;
    }
    Ok(storage)
}

/// How a write stores lists: as the ledger stored them before the request
/// the write is an operation of, else at the head it stages on.
async fn write_list_storage(
    fluree: &crate::Fluree,
    ledger: &LedgerState,
    request: Option<&RequestGovernance>,
) -> std::result::Result<
    fluree_db_core::ledger_config::ListStorage,
    fluree_db_transact::TransactError,
> {
    match request {
        Some(request) => request.list_storage().await,
        None => list_storage_cached(fluree, ledger).await,
    }
}

/// The config SHACL and uniqueness enforce a staged transaction under, read
/// once per transaction from its pre-transaction state. A transaction that
/// writes only system graphs reads none: neither governs `#config` or
/// `#txn-meta`, so there is nothing to enforce, and a config repair never
/// depends on reading the config it repairs.
pub(crate) async fn enforcement_config(
    view: &StagedLedger,
) -> std::result::Result<Option<Arc<LedgerConfig>>, fluree_db_transact::TransactError> {
    if !writes_user_graph(view) {
        return Ok(None);
    }
    load_transaction_config(view.base()).await
}

/// Whether a staged write touches a user graph (the default graph or a named
/// graph; not `#config` or `#txn-meta`). Only such a write is governed by
/// SHACL or uniqueness, so only it reads the config.
fn writes_user_graph(view: &StagedLedger) -> bool {
    view.staged_flakes_by_graph()
        .any(|(g_id, _)| !crate::export::is_system_graph(g_id))
}

/// A write's config, read at most once ([`load_transaction_config`]) and
/// shared by every check that needs it: by the operations of one request, or
/// by a fast-forward's governance test and its checks.
#[derive(Clone, Default)]
pub(crate) struct ConfigRead(Arc<tokio::sync::OnceCell<Option<Arc<LedgerConfig>>>>);

impl ConfigRead {
    /// A config already read.
    pub(crate) fn resolved(config: Option<Arc<LedgerConfig>>) -> Self {
        Self(Arc::new(tokio::sync::OnceCell::new_with(Some(config))))
    }

    /// The config `state` holds, read on first use.
    async fn get(
        &self,
        state: &LedgerState,
    ) -> std::result::Result<Option<Arc<LedgerConfig>>, fluree_db_transact::TransactError> {
        self.0
            .get_or_try_init(|| load_transaction_config(state))
            .await
            .cloned()
    }
}

/// What governs every operation of a multi-operation request: the ledger as
/// it was before the request. Each operation reads the config, the shapes and
/// the uniqueness constraints from this state, so an earlier operation in the
/// request cannot change what governs a later one (the rule a single
/// transaction follows by reading them from its own pre-transaction state).
/// The config is read once for the whole request, and a cross-ledger model
/// ledger is read at one head: the one the request's first lookup of it found,
/// as within one transaction. Built only where the request's merged view is
/// checked by the config guard ([`SequentialStager::finish`],
/// [`crate::Fluree::stage_pair_from_txns`]).
#[derive(Clone)]
pub(crate) struct RequestGovernance {
    state: LedgerState,
    config: ConfigRead,
    /// How the ledger stores lists, read from `state` on first use: an
    /// operation that rewrites the setting does not change how a later one
    /// stores its lists.
    list_storage: Arc<tokio::sync::OnceCell<fluree_db_core::ledger_config::ListStorage>>,
    /// The model-ledger heads the request has read, shared by its clones.
    model_heads: Arc<parking_lot::Mutex<HashMap<LedgerId, crate::cross_ledger::ModelHead>>>,
    /// The policy every operation, and the request's merged result, is
    /// checked against.
    policy: Option<Arc<crate::PolicyContext>>,
}

impl RequestGovernance {
    pub(crate) fn new(state: LedgerState, policy: Option<&crate::PolicyContext>) -> Self {
        Self {
            state,
            config: ConfigRead::default(),
            list_storage: Arc::default(),
            model_heads: Arc::default(),
            policy: policy.cloned().map(Arc::new),
        }
    }

    pub(crate) fn policy(&self) -> Option<&crate::PolicyContext> {
        self.policy.as_deref()
    }

    async fn list_storage(
        &self,
    ) -> std::result::Result<
        fluree_db_core::ledger_config::ListStorage,
        fluree_db_transact::TransactError,
    > {
        self.list_storage
            .get_or_try_init(|| list_storage_for_write(&self.state))
            .await
            .copied()
    }

    /// The resolution context for one of the request's operations: it reads
    /// each model ledger at the head the request pinned, and a model that is
    /// the data ledger itself from the state before the request.
    fn resolve_ctx<'a>(
        &self,
        ledger_id: &'a LedgerId,
        fluree: &'a crate::Fluree,
    ) -> crate::cross_ledger::ResolveCtx<'a> {
        crate::cross_ledger::ResolveCtx::with_resolved_heads(
            ledger_id,
            fluree,
            self.model_heads.lock().clone(),
        )
        .with_data_state(self.state.clone())
    }

    /// Pin the heads an operation's lookups found, for the operations after it.
    fn pin_model_heads(&self, ctx: &crate::cross_ledger::ResolveCtx<'_>) {
        let mut heads = self.model_heads.lock();
        for (ledger, head) in &ctx.resolved_heads {
            heads.entry(ledger.clone()).or_insert_with(|| head.clone());
        }
    }
}

/// The config guard over a multi-operation request's merged view: it checks
/// what the request commits as a whole, against the config graph as it was
/// before the request, so a request is judged by its result rather than by
/// the order of its operations.
async fn guard_request_view(
    view: &mut StagedLedger,
    ns: &NamespaceRegistry,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
    policy: Option<&crate::PolicyContext>,
) -> Result<()> {
    let refused = |e| {
        ApiError::from(fluree_db_transact::TransactError::from(
            StagedWriteError::from(e),
        ))
    };
    let retention = crate::config_guard::validate_staged_config(
        view,
        ns,
        graph_delta,
        crate::config_guard::GuardScope::Authoring,
    )
    .await
    .map_err(refused)?;
    crate::retention::validate::check_staged(view, retention, policy, None, true)
        .await
        .map_err(refused)
}

/// The user graphs (the default graph and named graphs; never `#config` or
/// `#txn-meta`) a staged transaction writes, in id order.
#[cfg(feature = "shacl")]
fn written_user_graphs(view: &StagedLedger) -> std::collections::BTreeSet<GraphId> {
    view.staged_flakes_by_graph()
        .map(|(g_id, _)| g_id)
        .filter(|g_id| !crate::export::is_system_graph(*g_id))
        .collect()
}

/// The graphs stored shapes validate, with each graph's mode: the user graphs
/// the transaction writes whose effective SHACL config enables SHACL
/// (three-tier precedence: the request's mode, the graph's override, the
/// ledger-wide baseline, under override control). `None` when no written
/// graph has SHACL enabled, so validation, and every shapes, schema or
/// model-ledger lookup it would need, is skipped.
///
/// The system graphs (`#config`, `#txn-meta`) never participate: a
/// transaction that writes only config is not validated against the shapes
/// that config names.
#[cfg(feature = "shacl")]
fn stored_shacl_policy(
    view: &StagedLedger,
    config: &LedgerConfig,
    ctx: &StagedShaclContext<'_>,
) -> std::result::Result<
    Option<HashMap<GraphId, fluree_db_transact::ShaclGraphPolicy>>,
    fluree_db_transact::TransactError,
> {
    let mut map = HashMap::new();
    for g_id in written_user_graphs(view) {
        let graph_iri = if g_id == fluree_db_core::DEFAULT_GRAPH_ID {
            None
        } else {
            // A named graph whose IRI nothing records has no config to read.
            let Some(iri) = named_graph_iri(view, ctx.graph_delta, g_id) else {
                continue;
            };
            Some(iri)
        };
        let resolved = config_resolver::resolve_effective_config(config, graph_iri);
        let merged = config_resolver::merge_shacl_opts(
            &resolved,
            ctx.requested_validation_mode,
            ctx.request_identity.as_ref(),
        )
        .map_err(
            |refused| fluree_db_transact::TransactError::RequestOverrideRefused {
                setting: "SHACL validation mode warn (opts.validationMode, \
                          # PRAGMA validation-mode)"
                    .to_string(),
                graph: match graph_iri {
                    None => "the default graph".to_string(),
                    Some(iri) => format!("graph <{iri}>"),
                },
                control: refused.control.to_string(),
            },
        )?;
        if let Some(shacl) = merged {
            if shacl.enabled {
                map.insert(
                    g_id,
                    fluree_db_transact::ShaclGraphPolicy {
                        mode: shacl.validation_mode,
                        additional_data_g_ids: resolve_additional_data_g_ids(
                            resolved.shacl.as_ref(),
                            &view.base().snapshot,
                            view.base().t(),
                            ctx.graph_delta,
                        )?,
                    },
                );
            }
        }
    }
    Ok((!map.is_empty()).then_some(map))
}

/// The IRI of a named graph a staged flake landed in: the transaction's own
/// routing (which covers graphs it creates), else the ledger's registry.
#[cfg(feature = "shacl")]
fn named_graph_iri<'a>(
    view: &'a StagedLedger,
    graph_delta: Option<&'a FxHashMap<fluree_db_core::GraphId, String>>,
    g_id: GraphId,
) -> Option<&'a str> {
    graph_delta
        .and_then(|delta| delta.get(&g_id))
        .map(String::as_str)
        .or_else(|| view.base().snapshot.graph_registry.iri_for_graph_id(g_id))
}

/// Context for applying SHACL policy to an already-staged [`StagedLedger`].
///
/// All fields are optional: callers without full transaction context (Turtle
/// insert, commit replay) pass `None` and get sensible default behavior:
/// - no `graph_delta` → ledger-wide config only (no per-graph overrides)
/// - no `tracker`     → SHACL range scans are not fuel-accounted
///
/// Each staged flake is validated in the graph the view routed it to.
#[cfg(feature = "shacl")]
pub(crate) struct StagedShaclContext<'a> {
    /// Per-`GraphId` IRI map from the transaction. Used only for resolving
    /// per-graph SHACL config overlays. Pass `None` when txn graph metadata
    /// is unavailable (Turtle insert, commit replay).
    pub graph_delta: Option<&'a FxHashMap<fluree_db_core::GraphId, String>>,

    /// Optional tracker for SHACL fuel accounting during validation.
    pub tracker: Option<&'a fluree_db_core::Tracker>,

    /// Staged `NamespaceRegistry` — D's snapshot namespaces plus
    /// any IRIs the in-flight transaction has registered. Required
    /// for a cross-ledger `f:shapesSource` (the term context for
    /// compiling M's wire-form shapes against D, so IRIs the in-flight
    /// transaction introduced are encodable); also the
    /// lowering-time IRI resolver for `sh:sparql` constraint
    /// queries, so constraints over namespaces this transaction
    /// introduced match their staged data. `None` (commit replay)
    /// reads through the snapshot's table with `uncommitted_namespaces`
    /// added.
    pub staged_ns: Option<&'a fluree_db_transact::namespace::NamespaceRegistry>,

    /// Namespace codes this operation introduced, which the snapshot will not
    /// carry until it commits. Violation messages resolve against these on top
    /// of the snapshot's, so a term the operation itself brought in still has
    /// an IRI to report rather than a bare code.
    ///
    /// Every path holds these somewhere of its own — a staging registry's
    /// delta, or the namespace deltas of the commits being replayed — so this
    /// is the map rather than any one path's carrier for it.
    pub uncommitted_namespaces: Option<&'a HashMap<u16, String>>,

    /// The JSON-LD context the transaction supplied, used to compact
    /// identifiers in violation messages to the terms the author wrote.
    /// `None` where the request carries no context — Turtle inserts and
    /// commit replay — and those messages carry full IRIs instead.
    pub txn_context: Option<&'a serde_json::Value>,

    /// Inline shape bundle parsed from `txn.opts.shapes` against the
    /// staged namespace registry. When `Some`, the bundle validates in its
    /// own pass, over the graphs [`inline_shapes_policy`] admits; it never
    /// switches on the ledger's stored shapes. Inline shapes do not persist
    /// into the ledger.
    pub inline_shape_bundle:
        Option<std::sync::Arc<fluree_db_query::schema_bundle::SchemaBundleFlakes>>,

    /// Transaction-requested SHACL validation mode (`opts.validationMode` /
    /// `TxnOpts::validation_mode`). Honored per graph subject to the SHACL
    /// group's `f:overrideControl` — see [`config_resolver::merge_shacl_opts`].
    /// `None` for paths with no request surface (Turtle insert, commit
    /// replay), which always run the configured posture.
    pub requested_validation_mode: Option<fluree_db_core::ledger_config::ValidationMode>,

    /// Auth-layer-verified identity for override-control gating, taken from
    /// `TxnOpts::server_identity` (set through the stage builders'
    /// `server_identity` setter; on the server from the verified bearer /
    /// credential DID). Never derived from the policy context, whose identity
    /// may be a caller-supplied `opts.identity` in unauthenticated modes.
    /// `None` (no auth layer: embedded callers without their own, the CLI,
    /// unauthenticated dev mode) passes `f:OverrideAll` and fails
    /// identity-restricted lists.
    pub request_identity: Option<fluree_db_core::VerifiedIdentity>,

    /// `true` only on commit replay (graph-sync push), where the flakes being
    /// staged are already-committed history validated at origin. When the
    /// configured `f:shapesSource` is cross-ledger, replay (which has no
    /// resolver) SKIPS SHACL re-validation instead of erroring —
    /// re-resolving M at the follower's replay time could see a different
    /// head `t` than the origin did, so the origin's validation is
    /// authoritative. Authoring paths must leave this `false` so a
    /// cross-ledger source without a resolver stays a loud error.
    pub origin_validated_replay: bool,
}

/// Inspect the data ledger's resolved config and, when
/// `f:shapesSource` carries a cross-ledger `f:ledger` reference,
/// resolve the model ledger's shapes graph into a wire artifact.
/// The SHACL pass calls this only once a graph participates.
///
/// Returns `None` when no cross-ledger shapes are configured (so
/// the pass uses the same-ledger flow). Returns
/// `Some(ResolvedGraph)` when a wire artifact has been
/// materialized; SHACL compilation compiles the wire against the
/// staged namespace registry.
///
/// All cross-ledger failure modes (missing model, reserved graph,
/// unsupported phase fields) surface here as `TransactError::Parse`
/// formatting the underlying `CrossLedgerError`. The HTTP layer
/// maps these to 400 (TransactError → BAD_REQUEST), matching the
/// constraints path's HTTP class. A future refactor that surfaces
/// `ApiError::CrossLedger` (HTTP 502) through the staging error
/// type would preserve the variant.
#[cfg(feature = "shacl")]
async fn resolve_cross_ledger_shapes_for_tx(
    config: Option<&LedgerConfig>,
    ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
) -> std::result::Result<
    Option<std::sync::Arc<crate::cross_ledger::ResolvedGraph>>,
    fluree_db_transact::TransactError,
> {
    // No #config → no cross-ledger to dispatch. Config is resolved once by the
    // caller and shared with the schema resolver.
    let Some(config) = config else {
        return Ok(None);
    };
    let shapes_source = config.shacl.as_ref().and_then(|s| s.shapes_source.as_ref());
    let Some(source) = shapes_source else {
        return Ok(None);
    };
    if source.ledger.is_none() {
        return Ok(None);
    }
    let resolved = crate::cross_ledger::resolve_graph_ref(
        source,
        crate::cross_ledger::ArtifactKind::Shapes,
        ctx,
    )
    .await
    .map_err(|e| {
        fluree_db_transact::TransactError::Parse(format!(
            "f:shapesSource cross-ledger resolution failed: {e}"
        ))
    })?;
    Ok(Some(resolved))
}

/// A resolved cross-ledger shapes source with the model ledger opened at the
/// resolved `t`: the wire artifact plus the live handle `sh:class` value-set
/// membership probes read from. Produced by
/// [`open_cross_ledger_shapes_model`]; consumed by the SHACL pass
/// ([`apply_shacl_policy_to_staged_view`]) and the validate path.
#[cfg(feature = "shacl")]
pub(crate) struct CrossLedgerShapesModel {
    pub resolved: std::sync::Arc<crate::cross_ledger::ResolvedGraph>,
    pub model_db: crate::view::GraphDb,
    pub model_g_id: GraphId,
}

#[cfg(feature = "shacl")]
impl CrossLedgerShapesModel {
    /// Handle for `sh:class` value-set probes against this model's shapes
    /// graph after a local membership miss. A data-side Sid is translated
    /// into the model's term space through its IRI, which the data view's
    /// snapshot names.
    pub(crate) fn membership(&self) -> fluree_db_shacl::CrossLedgerMembership<'_> {
        fluree_db_shacl::CrossLedgerMembership {
            model_db: fluree_db_core::GraphDbRef::new(
                &self.model_db.snapshot,
                self.model_g_id,
                self.model_db.overlay.as_ref(),
                self.model_db.t,
            ),
            same_term_space: false,
        }
    }

    pub(crate) fn wire(&self) -> Option<&crate::cross_ledger::ShapesArtifactWire> {
        match &self.resolved.artifact {
            crate::cross_ledger::GovernanceArtifact::Shapes(wire) => Some(wire),
            _ => None,
        }
    }
}

/// Resolve a cross-ledger `f:shapesSource` (if the config carries one) and
/// open the model ledger at the resolved head. Returns `None` when the config
/// has no cross-ledger shapes source. The wire itself is served from the
/// governance cache when M's head hasn't advanced — the only per-call cost in
/// the steady state is one nameservice head lookup.
#[cfg(feature = "shacl")]
pub(crate) async fn open_cross_ledger_shapes_model(
    config: Option<&LedgerConfig>,
    resolve_ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
) -> std::result::Result<Option<CrossLedgerShapesModel>, fluree_db_transact::TransactError> {
    let Some(resolved) = resolve_cross_ledger_shapes_for_tx(config, resolve_ctx).await? else {
        return Ok(None);
    };
    let head = crate::cross_ledger::ModelHead {
        t: resolved.resolved_t,
        commit_id: resolved.commit_id.clone(),
    };
    let model_db = resolve_ctx
        .open_model_db(&resolved.model_ledger_id, &head)
        .await
        .map_err(|e| {
            fluree_db_transact::TransactError::Parse(format!(
                "failed to open cross-ledger value-set model {} at t={}: {e}",
                resolved.model_ledger_id, resolved.resolved_t
            ))
        })?;
    // The value-set vocabulary lives in the same M graph the shapes come
    // from, so a miss here means the graph vanished between materialization
    // and open. Error loudly rather than dropping membership — a silent
    // `None` would make every M-only value read as "not a member" and
    // reject writes with spurious `sh:class` violations.
    let model_g_id = crate::cross_ledger::resolve_selector_g_id(
        &model_db.snapshot,
        &resolved.graph_iri,
        model_db.t,
    )
    .map_err(|e| {
        fluree_db_transact::TransactError::Parse(format!(
            "cross-ledger value-set graph resolution failed: {e}"
        ))
    })?
    .ok_or_else(|| {
        fluree_db_transact::TransactError::Parse(format!(
            "cross-ledger value-set graph {} not present in model ledger {} at t={} \
                     (shapes resolved but vocabulary graph missing)",
            resolved.graph_iri, resolved.model_ledger_id, resolved.resolved_t
        ))
    })?;
    Ok(Some(CrossLedgerShapesModel {
        resolved,
        model_db,
        model_g_id,
    }))
}

/// Inspect the data ledger's resolved config and, when
/// `f:reasoningDefaults`' `f:schemaSource` carries a cross-ledger
/// `f:ledger` reference, resolve the model ledger's ontology graph and
/// translate it against D's snapshot. The returned bundle merges into the
/// enforcement hierarchy so subclass/subproperty edges living in M govern
/// SHACL targeting on D. Resolution is t-cached (GovernanceCache): an
/// unchanged M head is an Arc clone, not a re-query.
#[cfg(feature = "shacl")]
pub(crate) async fn resolve_cross_ledger_schema_for_tx(
    ledger: &LedgerState,
    staged_ns: Option<&fluree_db_transact::namespace::NamespaceRegistry>,
    config: Option<&LedgerConfig>,
    ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
) -> std::result::Result<
    Option<std::sync::Arc<fluree_db_query::schema_bundle::SchemaBundleFlakes>>,
    fluree_db_transact::TransactError,
> {
    // No #config → nothing to dispatch. Config is resolved once by the caller.
    let Some(config) = config else {
        return Ok(None);
    };
    let Some(reasoning) = config.reasoning.as_ref() else {
        return Ok(None);
    };
    // The staged registry, so a class the transaction is first to write
    // has in the hierarchy the term its flakes carry.
    let bundle = match staged_ns {
        Some(ns) => crate::cross_ledger::resolve_schema_closure_bundle(reasoning, ns, ctx).await,
        None => {
            crate::cross_ledger::resolve_schema_closure_bundle(
                reasoning,
                ledger.snapshot.as_ref(),
                ctx,
            )
            .await
        }
    };
    bundle.map_err(|e| {
        fluree_db_transact::TransactError::Parse(format!(
            "f:schemaSource cross-ledger resolution failed: {e}"
        ))
    })
}

/// Identity of the shape source a compiled-SHACL cache entry was built from.
///
/// `CrossLedger` carries the wire origin — model ledger, graph, and the head
/// (`t` and commit) the wire was materialized at — and the model ledger's
/// instance. M's head moving produces a new origin (one cheap nameservice
/// lookup per transaction detects this),
/// which misses here and forces a recompile; an unchanged head reuses the
/// already-translated, already-parsed shapes (including pre-parsed sh:sparql
/// ASTs) with zero re-query of M. The commit is what tells a recreated or
/// rebased M apart from the one cached at the same `t`.
///
/// `data_namespaces` names D's namespace table the wire was translated
/// against. An IRI of M's whose namespace D has no code for translates to a
/// term that matches no data; once D registers the namespace the same IRI
/// translates to the term D's data uses. An entry is only stored for a write
/// staged on the governing state's own table: one holding a multi-operation
/// request's uncommitted namespaces is no later write's.
#[cfg(feature = "shacl")]
#[derive(Clone, PartialEq, Eq)]
enum CachedShapeSource {
    Local(Vec<GraphId>),
    CrossLedger {
        model_ledger_id: String,
        model_instance: u128,
        graph_iri: String,
        resolved_t: i64,
        commit_id: Option<fluree_db_core::ContentId>,
        data_namespaces: fluree_db_core::NamespaceTableId,
    },
}

/// Cross-transaction compiled-SHACL cache entry, stored type-erased on
/// `LedgerState::shacl_compile_cache`. Valid while nothing shape-affecting
/// changed: same indexed snapshot, same SHACL epoch (no sh:* / shape-typing
/// flakes committed — see `Novelty::shacl_epoch`), same schema epoch (the
/// compiled target index bakes in subclass expansion), and the same shape
/// source ([`CachedShapeSource`] — local graph IDs, or the cross-ledger wire
/// origin including M's resolved `t`). Inline `opts.shapes` and cross-ledger
/// `f:schemaSource` bypass the cache (per-txn), and a cross-ledger entry is
/// only written/read when the transaction introduced no namespaces (the wire
/// compiles against the staged registry, so a namespace delta changes how
/// M's IRIs translate) and is keyed on D's namespace table for the same
/// reason.
#[cfg(feature = "shacl")]
struct CachedShaclCompile {
    snapshot_t: i64,
    shacl_epoch: u64,
    schema_epoch: u64,
    source: CachedShapeSource,
    cache: std::sync::Arc<fluree_db_shacl::ShaclCache>,
}

/// Probe `LedgerState::shacl_compile_cache` for a compiled-shape entry that
/// is still valid for `source` against the current snapshot/epochs.
#[cfg(feature = "shacl")]
fn probe_shacl_compile_cache(
    base: &LedgerState,
    source: &CachedShapeSource,
) -> Option<std::sync::Arc<fluree_db_shacl::ShaclCache>> {
    let slot = base.shacl_compile_cache.read();
    let entry = slot
        .as_ref()?
        .clone()
        .downcast::<CachedShaclCompile>()
        .ok()?;
    (entry.snapshot_t == base.snapshot.t
        && entry.shacl_epoch == base.novelty.shacl_epoch
        && entry.schema_epoch == base.novelty.schema_epoch
        && entry.source == *source)
        .then(|| std::sync::Arc::clone(&entry.cache))
}

/// Resolve `f:shapesSource` from a loaded `LedgerConfig` into concrete graph
/// IDs, against the current snapshot's graph registry.
///
/// Returns `[0]` (default graph) when:
/// - the config has no `f:shaclDefaults` section, or
/// - `f:shapesSource` is unset, or
/// - `f:shapesSource.graphSelector` is `f:defaultGraph`.
///
/// Mirrors `policy_builder::resolve_policy_source_g_ids` so that shapes,
/// policies, and (eventually) rules all resolve graph references through the
/// same mechanism — schema, policy, and SHACL shapes can live in any graph
/// the ledger knows about, including the config graph itself.
#[cfg(feature = "shacl")]
pub(crate) fn resolve_shapes_source_g_ids(
    config: Option<&LedgerConfig>,
    snapshot: &fluree_db_core::LedgerSnapshot,
    t: i64,
) -> std::result::Result<Vec<GraphId>, fluree_db_transact::TransactError> {
    let source = config
        .and_then(|c| c.shacl.as_ref())
        .and_then(|s| s.shapes_source.as_ref());

    let Some(source) = source else {
        return Ok(vec![0]);
    };
    Ok(vec![resolve_shacl_graph_source(
        source,
        snapshot,
        "f:shapesSource",
        t,
    )?])
}

/// Resolve a graph's `f:additionalDataSource` graphs as of `t`: the graphs
/// read with it when its nodes are checked. A graph this transaction creates
/// resolves through its routing, so the write that creates a source graph is
/// checked against it. A graph neither the ledger nor the transaction knows
/// is an error, as are the txn-meta and config graphs, which hold no data to
/// check against.
#[cfg(feature = "shacl")]
pub(crate) fn resolve_additional_data_g_ids(
    shacl: Option<&fluree_db_core::ledger_config::ShaclDefaults>,
    snapshot: &fluree_db_core::LedgerSnapshot,
    t: i64,
    graph_delta: Option<&FxHashMap<GraphId, String>>,
) -> std::result::Result<Vec<GraphId>, fluree_db_transact::TransactError> {
    const SETTING: &str = "f:additionalDataSource";
    let sources = shacl
        .map(|s| s.additional_data_sources.as_slice())
        .unwrap_or_default();
    let mut g_ids = Vec::with_capacity(sources.len());
    for source in sources {
        reject_unsupported_graph_ref(source, SETTING)?;
        let g_id = match source.graph_selector.as_deref() {
            None => Some(fluree_db_core::DEFAULT_GRAPH_ID),
            Some(iri) if iri == config_iris::DEFAULT_GRAPH => {
                Some(fluree_db_core::DEFAULT_GRAPH_ID)
            }
            Some(iri) if iri == config_iris::TXN_META_GRAPH => {
                Some(fluree_db_core::TXN_META_GRAPH_ID)
            }
            Some(iri) => existing_source_graph(snapshot, iri, t)?.or_else(|| {
                graph_delta?
                    .iter()
                    .find(|(_, routed)| routed.as_str() == iri)
                    .map(|(g_id, _)| *g_id)
            }),
        }
        .ok_or_else(|| graph_not_found(source, SETTING))?;
        let system_graph = match g_id {
            fluree_db_core::TXN_META_GRAPH_ID => Some("txn-meta"),
            fluree_db_core::CONFIG_GRAPH_ID => Some("config"),
            _ => None,
        };
        if let Some(name) = system_graph {
            return Err(fluree_db_transact::TransactError::Parse(format!(
                "{SETTING} cannot name the {name} graph"
            )));
        }
        g_ids.push(g_id);
    }
    Ok(g_ids)
}

/// Resolve one same-ledger SHACL `GraphSourceRef` against `snapshot`'s
/// registry; `setting` names it in errors.
#[cfg(feature = "shacl")]
fn resolve_shacl_graph_source(
    source: &fluree_db_core::ledger_config::GraphSourceRef,
    snapshot: &fluree_db_core::LedgerSnapshot,
    setting: &str,
    t: i64,
) -> std::result::Result<GraphId, fluree_db_transact::TransactError> {
    reject_unsupported_graph_ref(source, setting)?;
    match source.graph_selector.as_deref() {
        Some(iri) if iri == config_iris::DEFAULT_GRAPH => Some(fluree_db_core::DEFAULT_GRAPH_ID),
        Some(iri) => existing_source_graph(snapshot, iri, t)?,
        None => Some(fluree_db_core::DEFAULT_GRAPH_ID),
    }
    .ok_or_else(|| graph_not_found(source, setting))
}

/// Temporal / trust / rollback / cross-ledger dimensions of `GraphSourceRef`
/// aren't yet supported for SHACL sources — reject early rather than
/// silently ignoring them. Matches the policy resolver's shape.
#[cfg(feature = "shacl")]
fn reject_unsupported_graph_ref(
    source: &fluree_db_core::ledger_config::GraphSourceRef,
    setting: &str,
) -> std::result::Result<(), fluree_db_transact::TransactError> {
    let unsupported = if source.ledger.is_some() {
        Some("cross-ledger f:ledger reference")
    } else if source.at_t.is_some() {
        Some("f:atT (temporal pinning)")
    } else if source.trust_policy.is_some() {
        Some("f:trustPolicy")
    } else if source.rollback_guard.is_some() {
        Some("f:rollbackGuard")
    } else {
        None
    };
    match unsupported {
        Some(option) => Err(fluree_db_transact::TransactError::Parse(format!(
            "{setting} with {option} is not yet supported"
        ))),
        None => Ok(()),
    }
}

#[cfg(feature = "shacl")]
fn graph_not_found(
    source: &fluree_db_core::ledger_config::GraphSourceRef,
    setting: &str,
) -> fluree_db_transact::TransactError {
    fluree_db_transact::TransactError::Parse(format!(
        "{setting} graph '{}' not found in this ledger's graph registry",
        source.graph_selector.as_deref().unwrap_or("<none>"),
    ))
}

/// The graph a configured source names by `iri` as of `t`, `None` when it
/// does not exist then. One a drop after `t` took is refused, as a query
/// naming it as of `t` is.
fn existing_source_graph(
    snapshot: &fluree_db_core::LedgerSnapshot,
    iri: &str,
    t: i64,
) -> std::result::Result<Option<GraphId>, fluree_db_transact::TransactError> {
    snapshot
        .graph_registry
        .existing_graph_id(iri, t)
        .map_err(|floor| {
            fluree_db_transact::TransactError::Query(fluree_db_query::QueryError::GraphDropped {
                graph: iri.to_string(),
                floor,
                t,
            })
        })
}

/// The namespace table a staged operation's flakes were encoded against:
/// the staging registry's when there is one, else (commit replay, which
/// stages no registry) `snapshot`'s with `uncommitted` added.
#[cfg(feature = "shacl")]
fn staged_table<'a>(
    snapshot: &'a fluree_db_core::NamespaceTable,
    staged_ns: Option<&'a fluree_db_transact::namespace::NamespaceRegistry>,
    uncommitted: Option<&HashMap<u16, String>>,
) -> std::result::Result<
    std::borrow::Cow<'a, fluree_db_core::NamespaceTable>,
    fluree_db_transact::TransactError,
> {
    Ok(match (staged_ns, uncommitted) {
        (Some(registry), _) => std::borrow::Cow::Borrowed(registry.table()),
        (None, Some(new)) if !new.is_empty() => std::borrow::Cow::Owned(
            snapshot
                .extended(new)
                .map_err(|e| fluree_db_transact::TransactError::NamespaceConflict(e.to_string()))?,
        ),
        _ => std::borrow::Cow::Borrowed(snapshot),
    })
}

/// Apply SHACL policy to an already-staged [`StagedLedger`].
///
/// This is the single canonical post-stage SHACL entry point shared by every
/// write surface (JSON-LD txn staging, Turtle insert, branch operations,
/// commit replay). It:
///
/// 1. Resolves the graphs stored shapes validate: the written user graphs
///    whose effective `config` enables SHACL ([`stored_shacl_policy`]).
///    Shapes alone never enable validation, and no config means no
///    stored-shape validation.
/// 2. Resolves the graphs inline request shapes (`ctx.inline_shape_bundle`)
///    validate: every user graph the transaction writes, each gated by its
///    SHACL override control ([`inline_shapes_policy`])
/// 3. Returns when neither applies anywhere, before resolving any shapes
///    source, schema source or model ledger: resolution follows enablement,
///    so an unavailable artifact refuses only writes that it would validate
/// 4. Validates stored shapes and inline shapes as separate passes, so inline
///    shapes never switch stored-shape enforcement on for a graph
/// 5. Under `Warn`: logs `ShaclViolation` and returns `Ok`; propagates every
///    other error so a broken validation pipeline never silently admits writes
/// 6. Under `Reject`: propagates `ShaclViolation` normally
///
/// `config` is the pre-transaction config ([`enforcement_config`]).
/// `resolve_ctx` resolves cross-ledger shapes and schema sources; commit
/// replay has none.
///
/// Kept in the API layer (not `fluree-db-transact`) because config resolution
/// is API-layer policy, not a staging primitive.
#[cfg(feature = "shacl")]
pub(crate) async fn apply_shacl_policy_to_staged_view(
    view: &mut StagedLedger,
    ctx: StagedShaclContext<'_>,
    config: Option<&LedgerConfig>,
    mut resolve_ctx: Option<&mut crate::cross_ledger::ResolveCtx<'_>>,
    governance: Option<&LedgerState>,
) -> std::result::Result<bool, fluree_db_transact::TransactError> {
    // Shapes, the schema hierarchy and the compiled-shape cache come from the
    // governing state (the write's own base unless the caller names the
    // state before a multi-operation request); the data validated is the
    // staged view.
    let base = match governance {
        Some(state) => state,
        None => view.base(),
    };

    // 1. Stored shapes: each written graph's own enabled/mode from config.
    //    Graphs absent from the map are not validated.
    let mut stored_policy = match config {
        Some(config) => stored_shacl_policy(view, config, &ctx)?,
        None => None,
    };

    // Commit replay (which has no resolver) with a cross-ledger source skips
    // stored-shape re-validation: the origin already validated against M,
    // and re-resolving M at replay time could see a different head.
    if stored_policy.is_some()
        && ctx.origin_validated_replay
        && resolve_ctx.is_none()
        && config
            .and_then(|c| c.shacl.as_ref())
            .and_then(|s| s.shapes_source.as_ref())
            .is_some_and(|s| s.ledger.is_some())
    {
        tracing::debug!(
            "commit replay: skipping SHACL re-validation for cross-ledger \
             f:shapesSource (validated at origin)"
        );
        stored_policy = None;
    }

    // 2. Inline request shapes, gated per graph by override control. A graph
    //    whose control refuses them fails the transaction here.
    let inline_policy = match ctx.inline_shape_bundle {
        Some(_) => inline_shapes_policy(view, config, &ctx)?,
        None => None,
    };

    // 3. No graph participates in either pass: no shapes source, schema
    //    source or model ledger is resolved, and nothing is compiled.
    if stored_policy.is_none() && inline_policy.is_none() {
        return Ok(false);
    }

    // A graph participates, so resolve what validating it needs: the
    // cross-ledger ontology (SHACL targeting for either pass) and, for the
    // stored pass, a cross-ledger shapes source with its model ledger.
    let cross_ledger_schema = match resolve_ctx.as_deref_mut() {
        Some(resolver) => {
            resolve_cross_ledger_schema_for_tx(base, ctx.staged_ns, config, resolver).await?
        }
        None => None,
    };
    let shapes_model = match (&stored_policy, resolve_ctx) {
        (Some(_), Some(resolver)) => open_cross_ledger_shapes_model(config, resolver).await?,
        _ => None,
    };
    // Cross-ledger `sh:class` value-sets: the model's shapes graph (where the
    // controlled vocabulary lives alongside the shapes) is consulted on
    // demand after a local membership miss, translating D's Sids through the
    // snapshot as the write sees it, which holds the codes the transaction
    // allocated beside the snapshot's.
    let cross_ledger_membership = shapes_model
        .as_ref()
        .filter(|_| ctx.staged_ns.is_some())
        .map(CrossLedgerShapesModel::membership);

    // Current (novelty-aware) RDFS hierarchy: subclass targeting must see
    // relations committed since the last index build. Cached on the ledger
    // state; rebuilt only when a commit touched subClassOf/subPropertyOf.
    // When a cross-ledger f:schemaSource is configured, M's ontology bundle
    // composes over novelty so its subclass/subproperty edges merge in —
    // this path bypasses the local cache (keyed only by local epochs); the
    // GovernanceCache already avoids re-reading M while its head t is
    // unchanged.
    let hierarchy = match &cross_ledger_schema {
        Some(bundle) => {
            let overlay = fluree_db_query::schema_bundle::SchemaBundleOverlay::new(
                base.novelty.as_ref(),
                std::sync::Arc::clone(bundle),
            );
            fluree_db_core::compute_schema_hierarchy_with_overlay(
                &base.snapshot,
                &overlay,
                base.t(),
            )
            .await
            .map_err(fluree_db_transact::TransactError::from)?
        }
        None => base
            .schema_hierarchy_cache
            .current(
                &base.snapshot,
                base.novelty.as_ref(),
                base.t(),
                base.novelty.schema_epoch,
            )
            .await
            .map_err(fluree_db_transact::TransactError::from)?,
    };

    // 5a. Stored shapes. `f:shapesSource` is structurally singular
    //     (`Option<GraphSourceRef>` on the config schema), so at most one of
    //     {same-ledger, cross-ledger} is the configured source.
    //
    // Graphs consulted for `sh:class` value membership at validation time. The
    // focus node's own data graph is always consulted; these are the extra
    // `f:shapesSource` vocabulary graph(s) unioned in, so a shared value-set
    // (e.g. a list of US states) can live alongside the shapes rather than in
    // every data graph. Cross-ledger value-sets are served separately via
    // the model ledger's membership handle, so that branch keeps the default
    // graph.
    let mut membership_g_ids: Vec<fluree_db_core::GraphId> = Vec::new();
    let stored_cache = match &stored_policy {
        None => None,
        Some(_) => {
            // Keeps the cross-ledger `SchemaBundleOverlay` alive for the
            // lifetime of `shape_dbs`'s borrow.
            #[allow(unused_assignments)]
            let mut cl_overlay_holder = None;
            // Set when the configured source is eligible for
            // cross-transaction compile reuse: the plain same-ledger path, or
            // a cross-ledger wire in a transaction that introduced no
            // namespaces. Cross-ledger `f:schemaSource` (checked below)
            // disqualifies.
            let mut cache_source: Option<CachedShapeSource> = None;
            // Compiled-shape cache hit resolved BEFORE the wire translation so
            // a hit skips translate + sh:sparql parse + compile entirely — the
            // steady-state cross-ledger cost is then just the head-`t` lookup
            // that produced `resolved_t`.
            let mut precompiled: Option<std::sync::Arc<fluree_db_shacl::ShaclCache>> = None;
            let shape_dbs: Vec<fluree_db_core::GraphDbRef<'_>> =
                if let (Some(wire), Some(staged_ns)) = (
                    shapes_model.as_ref().and_then(CrossLedgerShapesModel::wire),
                    ctx.staged_ns,
                ) {
                    // Cross-ledger shapes: compile the threaded
                    // `ShapesArtifactWire` against the staged
                    // `NamespaceRegistry` (D's snapshot namespaces PLUS any IRIs
                    // the in-flight transaction registered), so IRIs the
                    // transaction introduces (e.g. the very `ex:Person` instance
                    // being validated) are encodable. An IRI in a namespace D
                    // has no code for encodes to a term that matches no data
                    // in D. The wire is the authoritative shape
                    // source; the same-ledger `f:shapesSource` resolution is
                    // skipped.
                    membership_g_ids = vec![0];
                    // The wire compiles against the staged table, and the
                    // compile is kept only when that is the governing state's
                    // own: one holding namespaces this request registered,
                    // here or in an earlier operation, may never be committed.
                    let data_namespaces = staged_ns.table().id();
                    let governing_table = data_namespaces == base.snapshot.namespaces().id();
                    if governing_table && cross_ledger_schema.is_none() {
                        let source = CachedShapeSource::CrossLedger {
                            model_ledger_id: wire.origin.model_ledger_id.clone(),
                            model_instance: wire.model_instance,
                            graph_iri: wire.origin.graph_iri.clone(),
                            resolved_t: wire.origin.resolved_t,
                            commit_id: wire.origin.commit_id.clone(),
                            data_namespaces,
                        };
                        precompiled = probe_shacl_compile_cache(base, &source);
                        cache_source = Some(source);
                    }
                    if precompiled.is_some() {
                        Vec::new()
                    } else {
                        let bundle =
                            wire.translate_to_schema_bundle_flakes(staged_ns)
                                .map_err(|e| {
                                    fluree_db_transact::TransactError::Parse(format!(
                                        "cross-ledger shapes wire translation failed: {e}"
                                    ))
                                })?;
                        cl_overlay_holder =
                            Some(fluree_db_query::schema_bundle::SchemaBundleOverlay::new(
                                base.novelty.as_ref(),
                                bundle,
                            ));
                        vec![fluree_db_core::GraphDbRef::new(
                            &base.snapshot,
                            0,
                            cl_overlay_holder.as_ref().expect("just set above"),
                            base.t(),
                        )]
                    }
                } else {
                    // Same-ledger path. Resolve `f:shapesSource` into concrete
                    // graph IDs; default to `[0]` when unset.
                    let base_t = base.t();
                    let shapes_g_ids = resolve_shapes_source_g_ids(config, &base.snapshot, base_t)?;
                    membership_g_ids = shapes_g_ids.clone();
                    cache_source = Some(CachedShapeSource::Local(shapes_g_ids.clone()));
                    shapes_g_ids
                        .iter()
                        .map(|g_id| base.as_graph_db_ref(*g_id))
                        .collect()
                };

            // Cross-transaction compile reuse: skip the ~40 predicate scans of
            // ShapeCompiler (and, for cross-ledger sources, the wire
            // translation and sh:sparql query parsing) when nothing
            // shape-affecting changed since the last compile of the same
            // shape source.
            let cache_source = if cross_ledger_schema.is_some() {
                None
            } else {
                cache_source
            };
            let shared_compile: Option<std::sync::Arc<fluree_db_shacl::ShaclCache>> = precompiled
                .or_else(|| {
                    cache_source
                        .as_ref()
                        .and_then(|source| probe_shacl_compile_cache(base, source))
                });
            let cache = match shared_compile {
                Some(cache) => cache,
                None => {
                    let engine = ShaclEngine::from_dbs_with_hierarchy(
                        &shape_dbs,
                        base.ledger_id(),
                        hierarchy.clone(),
                    )
                    .await
                    .map_err(fluree_db_transact::TransactError::from)?;
                    if let Some(source) = cache_source {
                        *base.shacl_compile_cache.write() =
                            Some(std::sync::Arc::new(CachedShaclCompile {
                                snapshot_t: base.snapshot.t,
                                shacl_epoch: base.novelty.shacl_epoch,
                                schema_epoch: base.novelty.schema_epoch,
                                source,
                                cache: engine.shared_cache(),
                            }));
                    }
                    engine.shared_cache()
                }
            };
            // No stored shapes → nothing for this pass to validate.
            (!cache.is_empty()).then_some(cache)
        }
    };

    // 5b. Inline request shapes, compiled from the request's bundle alone: an
    //     empty genesis snapshot under a no-op base overlay keeps the ledger's
    //     own shapes (indexed or in novelty) out of this pass, which therefore
    //     never enforces them. The bundle was built against the staged
    //     namespace registry (`validate_staged_shacl`), so its terms
    //     are the transaction's own.
    static NO_OVERLAY: fluree_db_core::NoOverlay = fluree_db_core::NoOverlay;
    let inline_snapshot;
    let inline_overlay;
    let mut inline_bundle_db = None;
    let inline_cache = match (&inline_policy, &ctx.inline_shape_bundle) {
        (Some(_), Some(bundle)) => {
            // The ledger's split mode, not `genesis()`'s (a new ledger's): the
            // stand-in must encode an IRI as the ledger does.
            inline_snapshot = fluree_db_core::LedgerSnapshot::genesis_with_split_mode(
                base.ledger_id(),
                base.snapshot.ns_split_mode(),
            );
            inline_overlay = fluree_db_query::schema_bundle::SchemaBundleOverlay::new(
                &NO_OVERLAY,
                std::sync::Arc::clone(bundle),
            );
            let bundle_db =
                fluree_db_core::GraphDbRef::new(&inline_snapshot, 0, &inline_overlay, base.t());
            let engine = ShaclEngine::from_dbs_with_hierarchy(
                std::slice::from_ref(&bundle_db),
                base.ledger_id(),
                hierarchy.clone(),
            )
            .await
            .map_err(fluree_db_transact::TransactError::from)?;
            inline_bundle_db = Some(bundle_db);
            Some(engine.shared_cache()).filter(|cache| !cache.is_empty())
        }
        _ => None,
    };

    // No shapes in either pass → nothing to validate. Skipping here keeps a
    // shapeless transaction from paying for the staged dictionary layer below.
    if stored_cache.is_none() && inline_cache.is_none() {
        return Ok(false);
    }

    // Validation reads the staged view on the binary lane; its dictionaries
    // must cover the subjects this transaction introduces, or every probe
    // re-translates the whole graph novelty and merges the new subjects'
    // flakes raw. Mutably re-borrowed here so `base` (an immutable borrow of
    // the view) is released first.
    fluree_db_transact::attach_staged_dicts(view)?;
    let view: &StagedLedger = view;

    // 6. Validate each pass over its own graphs, in their own modes, through
    // the snapshot as the write sees it: the table the staged flakes are
    // encoded against, so a constraint names a term the write introduced as
    // it names any other.
    let staged_table = staged_table(
        view.base().snapshot.namespaces(),
        ctx.staged_ns,
        ctx.uncommitted_namespaces,
    )?;
    let mut warn_violations = Vec::new();
    let mut reject_violations = Vec::new();
    if let (Some(cache), Some(policy)) = (stored_cache, &stored_policy) {
        let outcome = validate_view_with_shacl(
            view,
            cache,
            hierarchy.clone(),
            ctx.tracker,
            policy,
            &membership_g_ids,
            cross_ledger_membership,
            &staged_table,
        )
        .await?;
        warn_violations.extend(outcome.warn_violations);
        reject_violations.extend(outcome.reject_violations);
    }
    if let (Some(cache), Some(policy)) = (inline_cache, &inline_policy) {
        // Value-set facts the bundle carries beside its shapes (e.g.
        // `ex:CA rdf:type ex:State` for a `sh:class ex:State` constraint)
        // answer `sh:class` membership. The bundle shares the data ledger's
        // term space, so probes use the data-side Sids directly.
        let inline_membership =
            inline_bundle_db.map(|model_db| fluree_db_shacl::CrossLedgerMembership {
                model_db,
                same_term_space: true,
            });
        let outcome = validate_view_with_shacl(
            view,
            cache,
            hierarchy,
            ctx.tracker,
            policy,
            &[fluree_db_core::DEFAULT_GRAPH_ID],
            inline_membership,
            &staged_table,
        )
        .await?;
        warn_violations.extend(outcome.warn_violations);
        reject_violations.extend(outcome.reject_violations);
    }

    // 7. Apply per-graph mode: warn violations log, reject violations fail.
    //    The compactor is built only when there is something to report — it
    //    merges namespace maps and parses the context, neither of which the
    //    conforming path should pay for.
    if warn_violations.is_empty() && reject_violations.is_empty() {
        return Ok(true);
    }
    let compactor = violation_iri_compactor(view, &ctx);
    if !warn_violations.is_empty() {
        tracing::warn!(
            count = warn_violations.len(),
            report = %format_violations(&warn_violations, &compactor),
            "SHACL violations (warn-mode graph, continuing)"
        );
    }
    if !reject_violations.is_empty() {
        // The structured results name every identifier in full, as
        // `validate` reports them; the message compacts them for reading.
        let full = crate::format::IriCompactor::from_namespaces(violation_namespaces(view, &ctx));
        let results = crate::validate::report_results(&reject_violations, &|sid| {
            full.compact_id_sid(sid)
                .unwrap_or_else(|_| fluree_db_shacl::unresolved_sid(sid))
        });
        return Err(fluree_db_transact::TransactError::ShaclViolation(
            fluree_db_transact::ShaclViolations::new(
                format_violations(&reject_violations, &compactor),
                results,
            ),
        ));
    }
    Ok(true)
}

/// The namespaces a violation's identifiers resolve against: the snapshot's
/// plus those the operation introduced and has not committed yet.
#[cfg(feature = "shacl")]
fn violation_namespaces(
    view: &StagedLedger,
    ctx: &StagedShaclContext<'_>,
) -> std::sync::Arc<fluree_db_core::NamespaceTable> {
    let base = view.base().snapshot.shared_namespaces();
    match ctx.uncommitted_namespaces {
        // A namespace that contradicts the snapshot's names nothing the
        // snapshot can report; its identifiers keep their codes.
        Some(uncommitted) if !uncommitted.is_empty() => base
            .extended(uncommitted)
            .map(std::sync::Arc::new)
            .unwrap_or(base),
        _ => base,
    }
}

/// The graphs inline request shapes (`opts.shapes`) validate, with their mode:
/// every user graph the transaction writes, in the requested validation mode
/// (default `Reject`). `None` when the transaction writes no user graph.
///
/// Inline shapes are a request-time setting, governed like the requested
/// validation mode by the effective SHACL group's `f:overrideControl` for
/// each graph, not by `f:shaclEnabled`: they apply where there is no SHACL
/// group or where the control permits request overrides for the verified
/// identity. A graph whose control refuses them (`f:OverrideNone`, or
/// `f:IdentityRestricted` without a matching identity) fails the whole
/// transaction: dropping them would leave less validation than the caller
/// asked for.
#[cfg(feature = "shacl")]
fn inline_shapes_policy(
    view: &StagedLedger,
    config: Option<&LedgerConfig>,
    ctx: &StagedShaclContext<'_>,
) -> std::result::Result<
    Option<HashMap<GraphId, fluree_db_transact::ShaclGraphPolicy>>,
    fluree_db_transact::TransactError,
> {
    use fluree_db_core::ledger_config::{OverrideControl, ValidationMode};

    let mode = ctx
        .requested_validation_mode
        .unwrap_or(ValidationMode::Reject);
    let mut map = HashMap::new();
    for g_id in written_user_graphs(view) {
        let mut additional_data_g_ids = Vec::new();
        if let Some(config) = config {
            // The default graph, or a named graph whose IRI nothing records,
            // reads the ledger-wide group.
            let graph_iri = (g_id != fluree_db_core::DEFAULT_GRAPH_ID)
                .then(|| named_graph_iri(view, ctx.graph_delta, g_id))
                .flatten();
            let resolved = config_resolver::resolve_effective_config(config, graph_iri);
            // Inline shapes only add constraints to the request's own write,
            // so a group that names no control admits them.
            if let Some(control) = resolved
                .shacl
                .as_ref()
                .and_then(|s| s.override_control.as_ref())
            {
                if !control.permits_override(ctx.request_identity.as_ref()) {
                    return Err(fluree_db_transact::TransactError::RequestOverrideRefused {
                        setting: "inline SHACL shapes (opts.shapes)".to_string(),
                        control: match control {
                            OverrideControl::None => "f:OverrideNone",
                            OverrideControl::IdentityRestricted { .. } => "f:IdentityRestricted",
                            OverrideControl::AllowAll => "f:OverrideAll",
                        }
                        .to_string(),
                        graph: match graph_iri {
                            None => "the default graph".to_string(),
                            Some(iri) => format!("graph <{iri}>"),
                        },
                    });
                }
            }
            additional_data_g_ids = resolve_additional_data_g_ids(
                resolved.shacl.as_ref(),
                &view.base().snapshot,
                view.base().t(),
                ctx.graph_delta,
            )?;
        }
        map.insert(
            g_id,
            fluree_db_transact::ShaclGraphPolicy {
                mode,
                additional_data_g_ids,
            },
        );
    }
    Ok((!map.is_empty()).then_some(map))
}

/// Build the compactor that renders identifiers in violation messages.
///
/// Namespaces come from the snapshot plus whatever the operation introduced
/// and has not committed yet, so a term it brought in itself still resolves.
/// An authoring context, where the request carried one, supplies the prefixes
/// that let the message name terms the way their author wrote them. Without
/// one — a Turtle insert, a replayed commit — the compactor reports full IRIs
/// rather than inventing prefixes the reader has no way to resolve.
#[cfg(feature = "shacl")]
fn violation_iri_compactor(
    view: &StagedLedger,
    ctx: &StagedShaclContext<'_>,
) -> crate::format::IriCompactor {
    use crate::format::IriCompactor;

    let namespace_codes = violation_namespaces(view, ctx);
    match ctx
        .txn_context
        .and_then(|raw| crate::ParsedContext::parse(None, raw).ok())
    {
        Some(parsed) => IriCompactor::new(namespace_codes, &parsed),
        None => IriCompactor::from_namespaces(namespace_codes),
    }
}

/// Format SHACL violations as a human-readable string, matching the shape of
/// the prior `TransactError::ShaclViolation` payload so test assertions and
/// log readers that look for familiar phrasing keep working.
///
/// Supplies the resolution the shared layout cannot do for itself: identifiers
/// go through `compactor`, so a focus node and path read as the terms their
/// author wrote — or as full IRIs where the operation carried no context to
/// compact against.
#[cfg(feature = "shacl")]
fn format_violations(
    violations: &[fluree_db_shacl::ValidationResult],
    compactor: &crate::format::IriCompactor,
) -> String {
    let violations: Vec<&fluree_db_shacl::ValidationResult> = violations.iter().collect();

    fluree_db_shacl::format_violations(
        &violations,
        |sid| {
            compactor
                .compact_id_sid(sid)
                .unwrap_or_else(|_| fluree_db_shacl::unresolved_sid(sid))
        },
        // Compacted the same way as the focus node and path — explicit
        // prefixes only. `@vocab` compaction would render this one line as a
        // bare term where the others never can, and a bare word in an error
        // does not read as the identifier it is.
        |iri| compactor.compact_id_iri(iri),
    )
}

/// Inline governance a request can carry: constraints that apply to this
/// transaction only, sent with it rather than stored in the ledger.
#[derive(Clone, Copy, Debug)]
pub(crate) enum InlineGovernance {
    /// `opts.shapes`.
    #[cfg(feature = "shacl")]
    Shapes,
    /// `opts.uniqueProperties`.
    UniqueProperties,
}

impl InlineGovernance {
    fn refusal(self) -> &'static str {
        match self {
            #[cfg(feature = "shacl")]
            InlineGovernance::Shapes => {
                "inline request shapes are not supported in a policy-scoped request"
            }
            InlineGovernance::UniqueProperties => {
                "inline uniqueness constraints (opts.uniqueProperties) are not supported in a \
                 policy-scoped request"
            }
        }
    }
}

/// Refuse inline governance (`opts.shapes`, `opts.uniqueProperties`) in a
/// policy-scoped request.
///
/// It is accepted only when the request runs without a policy context: the
/// caller supplied none (or an unrestricted one), and no policy group
/// anywhere in the ledger config (ledger-wide or for any graph) sets more
/// than an unrestricted `f:defaultAllow true`. This is a current limitation:
/// support in policy-scoped requests is a follow-up.
fn refuse_inline_governance_in_policy_scope(
    what: InlineGovernance,
    policy: Option<&crate::PolicyContext>,
    config: Option<&LedgerConfig>,
) -> std::result::Result<(), fluree_db_transact::TransactError> {
    fn restricts(group: &fluree_db_core::ledger_config::PolicyDefaults) -> bool {
        group.default_allow != Some(true)
            || group.policy_source.is_some()
            || group.policy_class.as_ref().is_some_and(|c| !c.is_empty())
    }
    let request_scoped = policy.is_some_and(|p| !p.wrapper().is_root());
    let config_scoped = config.is_some_and(|config| {
        config.policy.iter().any(restricts)
            || config
                .graph_overrides
                .iter()
                .filter_map(|graph| graph.policy.as_ref())
                .any(restricts)
    });
    if request_scoped || config_scoped {
        return Err(fluree_db_transact::TransactError::UnsupportedFeature(
            what.refusal().to_string(),
        ));
    }
    Ok(())
}

/// The SHACL inputs a transaction request carries, taken off the `Txn` before
/// staging consumes it. A write with no request surface (a branch operation)
/// carries the default: no inline shapes, mode, identity or policy.
#[cfg(feature = "shacl")]
#[derive(Default)]
pub(crate) struct ShaclRequest<'a> {
    /// Inline shapes (`opts.shapes`). Moved off the txn rather than cloned:
    /// the staging path itself never reads them, and they can be a large
    /// JSON-LD document. (So the take is not retry-safe: a retry on the same
    /// `Txn` would stage without them.)
    inline_shapes: Option<JsonValue>,
    /// Requested SHACL mode (`opts.validationMode`).
    requested_validation_mode: Option<fluree_db_core::ledger_config::ValidationMode>,
    /// The identity that gates requested settings: the auth-layer-verified
    /// `TxnOpts::server_identity`, which no request body can populate. It is
    /// deliberately NOT read from the policy context: in unauthenticated
    /// server modes, the CLI, and the embedded API the policy identity is
    /// whatever the caller wrote into `opts.identity` or the
    /// `fluree-identity` header, which must never satisfy an allow-list.
    request_identity: Option<fluree_db_core::VerifiedIdentity>,
    /// The policy context the transaction stages under.
    policy: Option<&'a crate::PolicyContext>,
}

#[cfg(feature = "shacl")]
impl<'a> ShaclRequest<'a> {
    fn take(txn: &mut Txn, policy: Option<&'a crate::PolicyContext>) -> Self {
        Self::take_opts(&mut txn.opts, policy)
    }

    /// [`Self::take`] from the options alone, for a lane that stages without
    /// a [`Txn`] (plain Turtle).
    fn take_opts(opts: &mut TxnOpts, policy: Option<&'a crate::PolicyContext>) -> Self {
        Self {
            inline_shapes: opts.shapes.take(),
            requested_validation_mode: opts.validation_mode,
            request_identity: opts.server_identity.clone(),
            policy,
        }
    }
}

/// Config-aware SHACL validation of a staged transaction: wires the request
/// and the staged context into [`apply_shacl_policy_to_staged_view`], which
/// decides which graphs participate, resolves what they need, and applies
/// warn vs reject.
#[cfg(feature = "shacl")]
#[allow(clippy::too_many_arguments)]
async fn validate_staged_shacl(
    view: &mut StagedLedger,
    ns_registry: &mut NamespaceRegistry,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
    request: ShaclRequest<'_>,
    config: Option<&LedgerConfig>,
    governance: Option<&LedgerState>,
    resolve_ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    tracker: Option<&Tracker>,
    txn_context: Option<&JsonValue>,
) -> std::result::Result<bool, fluree_db_transact::TransactError> {
    // Inline shapes parse against the staged namespace registry, so their
    // terms are the transaction's own.
    let inline_shape_bundle = match request.inline_shapes.as_ref() {
        Some(shapes_json) => {
            refuse_inline_governance_in_policy_scope(
                InlineGovernance::Shapes,
                request.policy,
                config,
            )?;
            let ledger_id = view.base().snapshot.ledger_id.to_string();
            crate::inline_shapes::parse_inline_shapes_to_bundle(
                shapes_json,
                ns_registry,
                view.base().t(),
                &ledger_id,
            )?
        }
        None => None,
    };
    let ns_registry: &NamespaceRegistry = ns_registry;
    apply_shacl_policy_to_staged_view(
        view,
        StagedShaclContext {
            graph_delta: Some(graph_delta),
            tracker,
            staged_ns: Some(ns_registry),
            uncommitted_namespaces: Some(ns_registry.delta()),
            txn_context,
            inline_shape_bundle,
            requested_validation_mode: request.requested_validation_mode,
            request_identity: request.request_identity,
            origin_validated_replay: false,
        },
        config,
        Some(resolve_ctx),
        governance,
    )
    .await
}

// =============================================================================
// Config-driven unique constraint enforcement
// =============================================================================

/// Run uniqueness enforcement after staging if configured.
///
/// Checks staged flakes against `f:enforceUnique` annotations under the
/// pre-transaction `config` ([`enforcement_config`]). Zero-cost when no
/// `f:transactDefaults` / `f:uniqueEnabled` is configured.
///
/// `resolve_ctx` resolves cross-ledger `f:constraintsSource` references
/// against the model ledger.
async fn enforce_unique_after_staging(
    view: &StagedLedger,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
    resolve_ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    inline_unique_properties: Option<&[String]>,
    staged_ns: &NamespaceRegistry,
    config: Option<&LedgerConfig>,
    governance: Option<&LedgerState>,
) -> std::result::Result<bool, fluree_db_transact::TransactError> {
    // Start with config-resolved per-graph SIDs (same/cross ledger).
    // No config → empty; inline properties below can still drive
    // enforcement when set.
    let mut per_graph_unique: HashMap<GraphId, FxHashSet<Sid>> = match config {
        Some(cfg) => {
            let annotations_from = governance.unwrap_or_else(|| view.base());
            resolve_per_graph_unique_sids(
                view,
                cfg,
                graph_delta,
                resolve_ctx,
                annotations_from,
                staged_ns,
            )
            .await?
        }
        None => HashMap::new(),
    };

    // Layer inline `opts.uniqueProperties` additively. Apply to
    // every affected graph so the constraint behaves as
    // "for this tx, these properties must be unique wherever they
    // appear" — matching how `f:enforceUnique` annotations work
    // when configured in the default graph against a per-graph
    // tx.
    //
    // Lookup is against the *staged* `NamespaceRegistry`, not
    // `view.db()` (which is the pre-stage snapshot). The staged
    // registry sees IRIs the in-flight tx introduced, so a tx
    // that declares `ex:email` and constrains it inline in one
    // shot resolves correctly. `lookup_sid_for_iri` is pure-read,
    // so an unknown IRI returns `None` rather than allocating —
    // we then fail-closed with `TransactError::Parse`. The
    // non-strict path would have folded unknown IRIs into the
    // EMPTY namespace and silently produced a non-matching Sid,
    // making the constraint *effectively unenforced* with no
    // error and no warning.
    if let Some(iris) = inline_unique_properties.filter(|v| !v.is_empty()) {
        let mut inline_sids: FxHashSet<Sid> = FxHashSet::default();
        let mut unresolved: Vec<&str> = Vec::new();
        for iri in iris {
            match staged_ns.lookup_sid_for_iri(iri) {
                Some(sid) => {
                    inline_sids.insert(sid);
                }
                None => unresolved.push(iri),
            }
        }
        if !unresolved.is_empty() {
            return Err(fluree_db_transact::TransactError::Parse(format!(
                "opts.uniqueProperties references IRIs not known to this ledger \
                 (declare the property first, or correct the IRI): {}",
                unresolved.join(", ")
            )));
        }
        if !inline_sids.is_empty() {
            for g_id in affected_graph_ids(view) {
                per_graph_unique
                    .entry(g_id)
                    .or_default()
                    .extend(inline_sids.iter().cloned());
            }
        }
    }

    if per_graph_unique.is_empty() {
        return Ok(false);
    }
    enforce_unique_constraints(view, &per_graph_unique, graph_delta).await?;
    Ok(true)
}

/// What a write brings to the checks on its staged view. A write with no
/// request surface (a branch operation) brings only its guard scope.
pub(crate) struct WriteChecks<'a> {
    /// The request's SHACL inputs (inline shapes, requested mode, identity,
    /// policy).
    #[cfg(feature = "shacl")]
    pub(crate) shacl_request: ShaclRequest<'a>,
    /// Inline `opts.uniqueProperties`.
    pub(crate) unique_properties: Option<&'a [String]>,
    pub(crate) tracker: Option<&'a Tracker>,
    /// The request's `@context`, to compact violation reports against.
    pub(crate) txn_context: Option<&'a JsonValue>,
    /// The policy context the write stages under: inline governance
    /// (`opts.shapes`, `opts.uniqueProperties`) is refused in a policy-scoped
    /// request.
    pub(crate) policy: Option<&'a crate::PolicyContext>,
    /// Which staged-config checks run: all of them where a transaction is
    /// authored. R2 is enforced when the data is written; branch operations
    /// re-check the integrity of the target's config groups (R1/R3).
    pub(crate) guard: crate::config_guard::GuardScope,
    /// One operation of a multi-operation request: its config, shapes and
    /// constraints come from the state before the request, and the config
    /// guard runs once, on the request's merged view, rather than here.
    /// `None`: the write is governed by its own pre-write state.
    pub(crate) request: Option<&'a RequestGovernance>,
    /// The config, when the caller has already read it (a fast-forward reads
    /// it to decide whether the target governs writes at all).
    pub(crate) config: Option<&'a ConfigRead>,
}

impl WriteChecks<'_> {
    /// No request surface, the guard in `guard`'s scope.
    pub(crate) fn new(guard: crate::config_guard::GuardScope) -> Self {
        Self {
            #[cfg(feature = "shacl")]
            shacl_request: ShaclRequest::default(),
            unique_properties: None,
            tracker: None,
            txn_context: None,
            policy: None,
            guard,
            request: None,
            config: None,
        }
    }
}

/// Why a staged write may not commit.
#[derive(Debug)]
pub(crate) enum StagedWriteError {
    /// The staged state breaks the ledger's shapes or uniqueness
    /// constraints: the error a write producing it fails with, and what a
    /// branch operation's preview reports.
    Rejected(fluree_db_transact::TransactError),
    /// The staged-config guard refuses the staged config: a transaction gets
    /// it as a `Parse error` (400), a branch operation as a conflict with
    /// the target's state (409).
    ConfigRefused(String),
    /// The checks could not run.
    Failed(fluree_db_transact::TransactError),
}

impl StagedWriteError {
    /// A SHACL or uniqueness check's error: a violation rejects the state;
    /// anything else is a failure to check it.
    fn from_check(error: fluree_db_transact::TransactError) -> Self {
        use fluree_db_transact::TransactError;
        match error {
            #[cfg(feature = "shacl")]
            e @ TransactError::ShaclViolation(_) => StagedWriteError::Rejected(e),
            e @ TransactError::UniqueConstraintViolation { .. } => StagedWriteError::Rejected(e),
            e => StagedWriteError::Failed(e),
        }
    }
}

impl From<crate::config_guard::GuardError> for StagedWriteError {
    fn from(error: crate::config_guard::GuardError) -> Self {
        use crate::config_guard::GuardError;
        match error {
            GuardError::Refused(message) => StagedWriteError::ConfigRefused(message),
            GuardError::Failed(e) => StagedWriteError::Failed(e),
        }
    }
}

impl From<StagedWriteError> for fluree_db_transact::TransactError {
    /// As a transaction reports it: a config refusal is a `Parse error` (the
    /// request wrote config the reader would not read as written).
    fn from(error: StagedWriteError) -> Self {
        match error {
            StagedWriteError::Rejected(e) | StagedWriteError::Failed(e) => e,
            StagedWriteError::ConfigRefused(message) => {
                fluree_db_transact::TransactError::Parse(message)
            }
        }
    }
}

/// The checks every write runs on its staged view before it may commit, in
/// one place so write lanes cannot drift apart: one pre-transaction config
/// read ([`enforcement_config`]), then SHACL, uniqueness, and the
/// staged-config guard in the lane's scope. `ns` is the staged namespace
/// registry (its delta holds the codes the write introduces) and
/// `graph_delta` the staged named graphs' IRIs. Returns whether a governance
/// check ran, which commit provenance records; a rejection is told apart from
/// a failure to check.
pub(crate) async fn check_staged_write(
    view: &mut StagedLedger,
    ns: &mut NamespaceRegistry,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
    checks: WriteChecks<'_>,
    resolve_ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
) -> std::result::Result<bool, StagedWriteError> {
    // The state governance is read from: the request's pre-request state for
    // an operation of a multi-operation request, else the write's own base.
    let governance = checks.request.map(|request| &request.state);
    let config = match (checks.request, checks.config) {
        (None, None) => enforcement_config(view).await,
        _ if !writes_user_graph(view) => Ok(None),
        (Some(request), _) => request.config.get(&request.state).await,
        (None, Some(read)) => read.get(view.base()).await,
    }
    .map_err(StagedWriteError::Failed)?;

    #[cfg(feature = "shacl")]
    let validated = Box::pin(validate_staged_shacl(
        view,
        ns,
        graph_delta,
        checks.shacl_request,
        config.as_deref(),
        governance,
        resolve_ctx,
        checks.tracker,
        checks.txn_context,
    ))
    .await
    .map_err(StagedWriteError::from_check)?;
    #[cfg(not(feature = "shacl"))]
    let validated = {
        let _ = (checks.tracker, checks.txn_context);
        false
    };

    if checks
        .unique_properties
        .is_some_and(|iris| !iris.is_empty())
    {
        refuse_inline_governance_in_policy_scope(
            InlineGovernance::UniqueProperties,
            checks.policy,
            config.as_deref(),
        )
        .map_err(StagedWriteError::Failed)?;
    }
    let unique_enforced = enforce_unique_after_staging(
        view,
        graph_delta,
        resolve_ctx,
        checks.unique_properties,
        ns,
        config.as_deref(),
        governance,
    )
    .await
    .map_err(StagedWriteError::from_check)?;
    // An operation of a multi-operation request is guarded with the rest of
    // the request, on its merged view (`SequentialStager::finish`).
    if checks.request.is_none() {
        let retention =
            crate::config_guard::validate_staged_config(view, ns, graph_delta, checks.guard)
                .await?;
        crate::retention::validate::check_staged(
            view,
            retention,
            checks.policy,
            checks.tracker,
            checks.guard == crate::config_guard::GuardScope::Authoring,
        )
        .await?;
    }
    Ok(validated || unique_enforced)
}

/// Derive the set of user graph IDs that staged assertions touch. Used by
/// both the config-resolved constraints path and the inline
/// `opts.uniqueProperties` path so they enforce against the same
/// set of graphs. The system graphs (`#config`, `#txn-meta`) never
/// participate, so a config-only write resolves no constraints source.
fn affected_graph_ids(view: &StagedLedger) -> FxHashSet<GraphId> {
    view.staged_flakes_by_graph()
        .filter(|(g_id, flake)| flake.op && !crate::export::is_system_graph(*g_id))
        .map(|(g_id, _)| g_id)
        .collect()
}

/// Resolve per-graph unique property SIDs from `f:enforceUnique` annotations.
///
/// For each graph affected by staged flakes, resolves the effective transact
/// config, loads constraint annotations from the configured source graphs,
/// and returns a map of graph_id → set of property SIDs that must be unique.
///
/// Returns an empty map when no uniqueness constraints are configured (fast path).
async fn resolve_per_graph_unique_sids(
    view: &StagedLedger,
    config: &LedgerConfig,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
    resolve_ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    annotations_from: &LedgerState,
    staged_ns: &NamespaceRegistry,
) -> std::result::Result<HashMap<GraphId, FxHashSet<Sid>>, fluree_db_transact::TransactError> {
    let snapshot = view.db();
    let affected_g_ids = affected_graph_ids(view);
    let mut per_graph: HashMap<GraphId, FxHashSet<Sid>> = HashMap::new();

    for &g_id in &affected_g_ids {
        // Resolve graph IRI for per-graph config lookup
        let graph_iri = if g_id == 0 {
            None
        } else {
            graph_delta
                .get(&g_id)
                .map(std::string::String::as_str)
                .or_else(|| snapshot.graph_registry.iri_for_graph_id(g_id))
        };

        let resolved = config_resolver::resolve_effective_config(config, graph_iri);
        let transact_config = match config_resolver::merge_transact_opts(&resolved) {
            Some(tc) => tc,
            None => continue,
        };

        // Split constraint sources by locality. Local sources read
        // annotations from a graph on the data ledger; cross-ledger
        // sources resolve via the shared cross-ledger resolver against
        // a model ledger and translate back into D's Sid space.
        let mut unique_sids = FxHashSet::default();

        if transact_config.constraints_sources.is_empty() {
            // Default: annotations in the default graph (g_id=0)
            let annotations = read_enforce_unique_from_graph(annotations_from, 0).await?;
            unique_sids.extend(annotations);
        } else {
            let mut local_sources: Vec<&fluree_db_core::ledger_config::GraphSourceRef> = Vec::new();
            let mut cross_sources: Vec<&fluree_db_core::ledger_config::GraphSourceRef> = Vec::new();
            for source in &transact_config.constraints_sources {
                if source.ledger.is_some() {
                    cross_sources.push(source);
                } else {
                    local_sources.push(source);
                }
            }

            // Local: resolve to g_ids and scan.
            if !local_sources.is_empty() {
                let local_g_ids = resolve_constraint_source_g_ids_for(
                    &local_sources,
                    snapshot,
                    annotations_from.t(),
                )?;
                for source_g_id in local_g_ids {
                    let annotations =
                        read_enforce_unique_from_graph(annotations_from, source_g_id).await?;
                    unique_sids.extend(annotations);
                }
            }

            // Cross-ledger: materialize via the resolver, translate
            // each property IRI to its term in the staged registry.
            for source in cross_sources {
                let resolved = crate::cross_ledger::resolve_graph_ref(
                    source,
                    crate::cross_ledger::ArtifactKind::Constraints,
                    resolve_ctx,
                )
                .await
                .map_err(|e| {
                    // Resolver errors are operator-facing and need to
                    // fail the transaction clearly. Wrap in
                    // TransactError::Parse so the staging pipeline can
                    // propagate; the API layer (ApiError::Transact) is
                    // the resulting HTTP class. The detail string
                    // preserves the underlying CrossLedgerError display
                    // so operators see model_ledger_id / graph_iri /
                    // failure variant in the body.
                    fluree_db_transact::TransactError::Parse(format!(
                        "f:constraintsSource cross-ledger resolution failed: {e}"
                    ))
                })?;
                let crate::cross_ledger::GovernanceArtifact::Constraints(wire) = &resolved.artifact
                else {
                    return Err(fluree_db_transact::TransactError::Parse(
                        "cross-ledger resolver returned a non-Constraints \
                         artifact for ArtifactKind::Constraints (bug in \
                         resolver dispatch)"
                            .into(),
                    ));
                };
                for sid in wire.translate_to_sids(staged_ns) {
                    unique_sids.insert(sid);
                }
            }
        }

        if !unique_sids.is_empty() {
            per_graph.insert(g_id, unique_sids);
        }
    }

    Ok(per_graph)
}

/// Resolve a `GraphSourceRef` list to graph IDs on the local ledger.
///
/// Maps each `f:graphSelector` IRI to a concrete graph ID:
/// - `f:defaultGraph` → 0
/// - Named graph IRI → lookup in `GraphRegistry`
///
/// Fails closed: dropping a constraint source silently would weaken
/// uniqueness enforcement under a misconfiguration, so unknown
/// selectors and unsupported `GraphSourceRef` fields (`f:atT`,
/// `f:trustPolicy`, `f:rollbackGuard`) return a parse error.
///
/// `f:ledger` (cross-ledger) is supported via
/// `cross_ledger::resolve_graph_ref` and is dispatched at
/// [`resolve_per_graph_unique_sids`]; this function sees only
/// already-partitioned local sources and rejects `f:ledger` as a
/// defensive guard against bypassing the partition.
fn resolve_constraint_source_g_ids_for(
    sources: &[&fluree_db_core::ledger_config::GraphSourceRef],
    snapshot: &fluree_db_core::LedgerSnapshot,
    t: i64,
) -> std::result::Result<Vec<GraphId>, fluree_db_transact::TransactError> {
    let mut g_ids = Vec::new();
    for source in sources {
        let source = *source;
        if source.ledger.is_some() {
            return Err(fluree_db_transact::TransactError::Parse(
                "f:constraintsSource with cross-ledger f:ledger reference is not yet supported"
                    .into(),
            ));
        }
        if source.at_t.is_some() {
            return Err(fluree_db_transact::TransactError::Parse(
                "f:constraintsSource with f:atT (temporal pinning) is not yet supported".into(),
            ));
        }
        if source.trust_policy.is_some() {
            return Err(fluree_db_transact::TransactError::Parse(
                "f:constraintsSource with f:trustPolicy is not yet supported".into(),
            ));
        }
        if source.rollback_guard.is_some() {
            return Err(fluree_db_transact::TransactError::Parse(
                "f:constraintsSource with f:rollbackGuard is not yet supported".into(),
            ));
        }

        let g_id = match source.graph_selector.as_deref() {
            Some(iri) if iri == config_iris::DEFAULT_GRAPH => Some(0),
            Some(iri) => existing_source_graph(snapshot, iri, t)?,
            None => Some(0), // no selector → default graph
        };
        match g_id {
            Some(id) => g_ids.push(id),
            None => {
                return Err(fluree_db_transact::TransactError::Parse(format!(
                    "f:constraintsSource graph '{}' not found in this ledger's graph registry",
                    source.graph_selector.as_deref().unwrap_or("<none>"),
                )));
            }
        }
    }
    Ok(g_ids)
}

/// Read `f:enforceUnique true` annotations from a single graph.
///
/// Queries the POST index at the pre-transaction state for all subjects
/// where `?prop f:enforceUnique true`. Returns the set of property SIDs.
async fn read_enforce_unique_from_graph(
    base: &LedgerState,
    source_g_id: GraphId,
) -> std::result::Result<Vec<Sid>, fluree_db_transact::TransactError> {
    let snapshot = &base.snapshot;

    let enforce_unique_sid = match snapshot.encode_iri(config_iris::ENFORCE_UNIQUE) {
        Some(sid) => sid,
        None => return Ok(Vec::new()),
    };

    let xsd_boolean_sid = match snapshot.encode_iri("http://www.w3.org/2001/XMLSchema#boolean") {
        Some(sid) => sid,
        None => return Ok(Vec::new()),
    };

    // Query: all flakes where p=f:enforceUnique, o=true, dt=xsd:boolean
    // Uses the pre-write state (base novelty) for lagging annotation
    // semantics: the state before the transaction, or before the request.
    let match_val = RangeMatch::predicate_object(enforce_unique_sid, FlakeValue::Boolean(true))
        .with_datatype(xsd_boolean_sid);

    let flakes = range_with_overlay(
        &base.snapshot,
        source_g_id,
        &*base.novelty,
        IndexType::Post,
        RangeTest::Eq,
        match_val,
        RangeOptions::new().with_to_t(base.t()),
    )
    .await
    .map_err(fluree_db_transact::TransactError::from)?;

    // Each matching flake's subject is a property IRI that has f:enforceUnique true
    let props: Vec<Sid> = flakes.iter().map(|f| f.s.clone()).collect();
    Ok(props)
}

/// Enforce unique constraints on staged flakes.
///
/// For each affected graph, checks that no two subjects hold the same value
/// for any property marked `f:enforceUnique`. Uses the POST index with
/// datatype-aware matching and stale-removal (last-op-wins).
///
/// Returns `Ok(())` if no violations, or a `UniqueConstraintViolation` error.
async fn enforce_unique_constraints(
    view: &StagedLedger,
    per_graph_unique: &HashMap<GraphId, FxHashSet<Sid>>,
    graph_delta: &FxHashMap<fluree_db_core::GraphId, String>,
) -> std::result::Result<(), fluree_db_transact::TransactError> {
    // Fast path: nothing configured
    if per_graph_unique.is_empty() {
        return Ok(());
    }

    let snapshot = view.db();

    // Collect distinct (g_id, p, o) keys from staged asserts on unique properties.
    // Uniqueness ignores datatype and language tag — the key is the storage-layer
    // value identity (FlakeValue), not the RDF datatype IRI.
    let mut keys_to_check: FxHashSet<(GraphId, Sid, FlakeValue)> = FxHashSet::default();
    for (g_id, flake) in view.staged_flakes_by_graph() {
        if !flake.op {
            continue;
        }
        if let Some(unique_set) = per_graph_unique.get(&g_id) {
            if unique_set.contains(&flake.p) {
                keys_to_check.insert((g_id, flake.p.clone(), flake.o.clone()));
            }
        }
    }

    // For each unique key, query POST index to check for multiple active subjects.
    // No .with_datatype() — matches all datatypes for the same (p, o) value.
    for (g_id, p, o) in &keys_to_check {
        let match_val = RangeMatch::predicate_object(p.clone(), o.clone());

        // Query with post-staging overlay: sees committed + staged data.
        // Stale removal ensures only currently-active assertions are returned.
        let flakes = range_with_overlay(
            snapshot,
            *g_id,
            view,
            IndexType::Post,
            RangeTest::Eq,
            match_val,
            RangeOptions::new().with_to_t(view.staged_t()),
        )
        .await
        .map_err(fluree_db_transact::TransactError::from)?;

        // Count distinct subjects with active assertions
        let mut seen_subjects: FxHashSet<&Sid> = FxHashSet::default();
        for f in &flakes {
            seen_subjects.insert(&f.s);
        }

        if seen_subjects.len() > 1 {
            // Build a descriptive error with decoded IRIs
            let property_iri = snapshot.decode_sid(p).unwrap_or_else(|| format!("{p:?}"));
            let graph_label = if *g_id == 0 {
                "default".to_string()
            } else {
                graph_delta
                    .get(g_id)
                    .cloned()
                    .or_else(|| {
                        snapshot
                            .graph_registry
                            .iri_for_graph_id(*g_id)
                            .map(std::string::ToString::to_string)
                    })
                    .unwrap_or_else(|| format!("g_id={g_id}"))
            };
            let value_str = match o {
                fluree_db_core::FlakeValue::String(s) => s.clone(),
                fluree_db_core::FlakeValue::Ref(sid) => {
                    snapshot.decode_sid(sid).unwrap_or_else(|| sid.to_string())
                }
                other => other.to_string(),
            };

            // Pick two subjects for the error message
            let mut subj_iter = seen_subjects.iter();
            let existing = subj_iter.next().unwrap();
            let conflicting = subj_iter.next().unwrap();
            let existing_iri = snapshot
                .decode_sid(existing)
                .unwrap_or_else(|| format!("{existing:?}"));
            let new_iri = snapshot
                .decode_sid(conflicting)
                .unwrap_or_else(|| format!("{conflicting:?}"));

            return Err(
                fluree_db_transact::TransactError::UniqueConstraintViolation {
                    property: property_iri,
                    value: value_str,
                    graph: graph_label,
                    existing_subject: existing_iri,
                    new_subject: new_iri,
                },
            );
        }
    }

    Ok(())
}

// =============================================================================
// Indexing Mode Configuration
// =============================================================================

/// Indexing mode configuration (server-level setting)
///
/// Controls whether transactions trigger background indexing or return hints
/// for an external indexer (e.g., Lambda).
#[derive(Debug, Clone, Default)]
pub enum IndexingMode {
    /// Disabled mode (Lambda/external indexer)
    ///
    /// Transactions complete without triggering indexing. The `IndexingStatus`
    /// in the result provides hints for external indexers.
    #[default]
    Disabled,
    /// Background mode with coalescing handle
    ///
    /// Triggers background indexing when `indexing_needed` is true.
    /// Uses a depth-1 coalescing queue (latest wins per ledger).
    Background(IndexerHandle),
}

impl IndexingMode {
    /// Returns true if background indexing is enabled
    pub fn is_enabled(&self) -> bool {
        matches!(self, IndexingMode::Background(_))
    }

    /// Returns the indexer handle if in background mode
    pub fn handle(&self) -> Option<&IndexerHandle> {
        match self {
            IndexingMode::Disabled => None,
            IndexingMode::Background(h) => Some(h),
        }
    }
}

/// Indexing status after a transaction
///
/// Provides hints for external indexers (in disabled mode) and confirms
/// indexing was triggered (in background mode).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexingStatus {
    /// True if indexing is enabled (background mode)
    pub enabled: bool,
    /// True if novelty is above `reindex_min_bytes` after commit
    pub needed: bool,
    /// Current novelty size in bytes
    pub novelty_size: usize,
    /// Transaction time of the indexed state
    pub index_t: i64,
    /// Transaction time after this commit
    pub commit_t: i64,
}

/// Result of a committed transaction
pub struct TransactResult {
    pub receipt: CommitReceipt,
    pub ledger: LedgerState,
    /// Indexing status and hints
    pub indexing: IndexingStatus,
}

impl std::fmt::Debug for TransactResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransactResult")
            .field("receipt", &self.receipt)
            .field("indexing", &self.indexing)
            .finish_non_exhaustive()
    }
}

/// Result of a committed transaction via reference (cache already updated)
///
/// Unlike `TransactResult`, this does not contain the ledger state because
/// the LedgerHandle's internal state has already been updated in place.
#[derive(Debug)]
pub struct TransactResultRef {
    pub receipt: CommitReceipt,
    /// Indexing status and hints
    pub indexing: IndexingStatus,
    /// Tracking tally (fuel, time, policy) when tracking was requested
    pub tally: Option<TrackingTally>,
    /// Answered trailing `RETURN` of a sequential (multi-clause) Cypher
    /// write, as the Cypher-JSON envelope. `None` for every other operation.
    pub cypher_return: Option<JsonValue>,
}

/// Result of staging a transaction
pub struct StageResult {
    pub view: StagedLedger,
    pub ns_registry: NamespaceRegistry,
    /// What the staging read and wrote, as far as a later commit needs to
    /// know to re-base it over commits that landed after its snapshot.
    pub scope: WriteScope,
    /// User-provided transaction metadata (extracted from envelope-form JSON-LD)
    pub txn_meta: Vec<TxnMetaEntry>,
    /// Named graph IRI to g_id mappings introduced by this transaction
    pub graph_delta: rustc_hash::FxHashMap<fluree_db_core::GraphId, String>,
    /// Graph-sync target, when this was a sync transaction (see
    /// [`fluree_db_transact::Txn::sync_graph`]). A sync that stages zero
    /// flakes is a legitimate no-change outcome, so the commit paths skip
    /// the commit for it exactly like a no-op update/upsert.
    pub sync_graph: Option<fluree_db_transact::GraphSel>,
}

impl StageResult {
    /// Committing this stage would change nothing, so the commit is skipped:
    /// an update, upsert or sync that staged no flakes, registers no new
    /// graph and drops none. A registration-only stage (SPARQL `CREATE
    /// GRAPH`) still commits so the registration persists, and a drop-only
    /// one (`DROP GRAPH`, which retracts nothing) so the drop does. An insert
    /// that staged nothing reaches the commit, which reports it as empty.
    pub(crate) fn is_noop(&self, txn_type: TxnType) -> bool {
        !self.view.has_staged()
            && self.view.graph_drops().is_empty()
            && !self
                .view
                .base()
                .snapshot
                .graph_registry
                .has_unregistered(self.graph_delta.values().map(String::as_str))
            && (matches!(txn_type, TxnType::Update | TxnType::Upsert) || self.sync_graph.is_some())
    }
}

/// What a staging read and wrote, in the terms a re-base needs.
///
/// A stage computed against snapshot `t0` is still a correct stage over a
/// later state when nothing that landed in between touched anything it read
/// or wrote. `Subjects` says every read and every write was bound to the
/// listed subjects — the WHERE patterns named their subjects, the templates
/// wrote them, no validation looked anywhere else — so that question is a
/// set intersection against the commits since `t0`. `Unbounded` says the
/// stage read something no subject set describes (an unbound-subject
/// pattern, shape validation, uniqueness, a whole-graph operation) and can
/// only be redone against the current state.
#[derive(Debug, Clone)]
pub enum WriteScope {
    Subjects(FxHashSet<Sid>),
    Unbounded,
}

impl WriteScope {
    /// Both stagings' scopes as one: bounded only if both were.
    pub fn merge(self, other: WriteScope) -> WriteScope {
        match (self, other) {
            (WriteScope::Subjects(mut a), WriteScope::Subjects(b)) => {
                a.extend(b);
                WriteScope::Subjects(a)
            }
            _ => WriteScope::Unbounded,
        }
    }
}

/// The subjects a transaction reads through its WHERE and templates, when
/// every such read is bound to a subject named in the transaction itself;
/// `None` when some read is not.
///
/// Bound reads: a WHERE triple pattern whose subject is an IRI reads that
/// subject; an upsert reads the existing values of every constant template
/// subject. Anything else — a variable-subject pattern, a filter, a SPARQL
/// WHERE clause, VALUES, a graph operation, inline shapes or uniqueness,
/// dataset scoping — reads through data no subject set describes. A
/// retraction on a ledger carrying edge annotations cascades to the
/// annotation nodes hanging off the retracted edges, which are other
/// subjects, so retractions are bounded only on a ledger without them.
/// Template subjects bound by variables are covered by the written set:
/// their bindings come from reads over the bound subjects, so any change
/// to them shows up there.
fn bounded_read_subjects(
    txn: &Txn,
    ns_registry: &mut NamespaceRegistry,
    ledger: &LedgerState,
) -> Option<FxHashSet<Sid>> {
    if txn.graph_mgmt.is_some()
        || txn.sync_graph.is_some()
        || !txn.write_graphs.is_empty()
        || txn.sparql_where.is_some()
        || txn.values.is_some()
        || txn.update_where_default_graph_iris.is_some()
        || txn.update_where_named_graphs.is_some()
        || txn.opts.shapes.is_some()
        || txn
            .opts
            .unique_properties
            .as_ref()
            .is_some_and(|u| !u.is_empty())
    {
        return None;
    }
    let retracts = !txn.delete_templates.is_empty() || txn.txn_type == TxnType::Upsert;
    if retracts && (ledger.snapshot.has_annotations || ledger.novelty.has_annotations()) {
        return None;
    }

    let mut subjects = FxHashSet::default();
    for pattern in &txn.where_patterns {
        let fluree_db_query::parse::UnresolvedPattern::Triple(tp) = pattern else {
            return None;
        };
        let fluree_db_query::parse::UnresolvedTerm::Iri(iri) = &tp.s else {
            return None;
        };
        subjects.insert(ns_registry.sid_for_iri(iri));
    }
    if txn.txn_type == TxnType::Upsert {
        for template in &txn.insert_templates {
            if let fluree_db_transact::TemplateTerm::Sid(sid) = &template.subject {
                subjects.insert(sid.clone());
            }
        }
    }
    Some(subjects)
}

/// The scope of a finished staging: the bounded read subjects plus every
/// staged flake's subject, unless validation read beyond them or the
/// transaction was staged with a policy or wrote to a named graph.
fn write_scope(
    read_subjects: Option<FxHashSet<Sid>>,
    view: &StagedLedger,
    read_beyond_subjects: bool,
) -> WriteScope {
    let Some(mut subjects) = read_subjects else {
        return WriteScope::Unbounded;
    };
    if read_beyond_subjects {
        return WriteScope::Unbounded;
    }
    for flake in view.staged_flakes() {
        if flake.g.is_some() {
            return WriteScope::Unbounded;
        }
        subjects.insert(flake.s.clone());
    }
    WriteScope::Subjects(subjects)
}

/// What a graph-scoped payload is for: replacing the graph's contents, or
/// adding triples to it.
#[derive(Clone, Copy)]
enum GraphOpMode {
    /// Graph sync. `allow_empty` confirms that an empty RDF payload clears
    /// the graph (a JSON-LD payload says so with `"@graph": []`, checked by
    /// the API layer).
    Sync { allow_empty: bool },
    /// Graph insert: an empty payload has nothing to add, so it is refused.
    Insert,
}

/// Build the [`Txn`] for a payload scoped to `graph` (see
/// [`crate::GraphPayload`]), returning it with the JSON-LD it parsed from,
/// which the staging tail reads limits and the SHACL context from (`null`
/// for RDF text, which has neither).
///
/// RDF text is parsed once into templates homed on `graph`
/// ([`fluree_db_transact::Placement::Into`]), so block contents get the full
/// Turtle grammar. Blocks must name `graph`, and triples outside a block
/// belong to TriG's default graph, so for a named target a body with both is
/// refused rather than guessed at. For the default graph, every block names
/// some other graph.
fn parse_graph_payload<'a>(
    graph: &GraphSel,
    payload: crate::GraphPayload<'a>,
    mode: GraphOpMode,
    txn_opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
) -> Result<(Txn, std::borrow::Cow<'a, JsonValue>)> {
    let bad_request = |message: String| ApiError::Http {
        status: 400,
        message,
    };
    let txn_json = match payload {
        crate::GraphPayload::JsonLd(json) => std::borrow::Cow::Borrowed(json),
        crate::GraphPayload::Rdf(text) => {
            let target = match graph {
                GraphSel::Graph(iri) => Some(iri.as_str()),
                GraphSel::Default => None,
            };
            let sync = matches!(mode, GraphOpMode::Sync { .. });
            let (txn, summary) = fluree_db_transact::parse_rdf_text_txn(
                text,
                TxnType::Insert,
                Placement::Into(target),
                sync,
                txn_opts,
                ns_registry,
            )
            .map_err(|e| match e {
                fluree_db_transact::TransactError::PayloadGraphMismatch(message) => {
                    bad_request(message)
                }
                other => rdf_text_error(other),
            })?;
            if summary.statements == 0 {
                match mode {
                    GraphOpMode::Sync { allow_empty: true } => {}
                    GraphOpMode::Sync { allow_empty: false } => {
                        return Err(bad_request(
                            "sync payload is empty; this would clear the graph — set \
                             allowEmpty to confirm"
                                .to_string(),
                        ))
                    }
                    GraphOpMode::Insert => {
                        return Err(bad_request(
                            "the payload has no triples; there is nothing to add".to_string(),
                        ))
                    }
                }
            }
            return Ok((txn, std::borrow::Cow::Owned(JsonValue::Null)));
        }
    };
    let txn = match mode {
        GraphOpMode::Sync { .. } => fluree_db_transact::parse_sync_transaction(
            &txn_json,
            graph,
            txn_opts,
            ns_registry,
            ledger_id,
        )?,
        GraphOpMode::Insert => {
            let txn = fluree_db_transact::parse_graph_insert(
                &txn_json,
                graph,
                txn_opts,
                ns_registry,
                ledger_id,
            )?;
            if txn.insert_templates.is_empty() {
                return Err(bad_request(
                    "the payload has no triples; there is nothing to add".to_string(),
                ));
            }
            txn
        }
    };
    Ok((txn, txn_json))
}

/// Stage options for a write: backpressure against `index_config`, modify
/// policy, and fuel tracking when the tracker is enabled.
fn stage_options<'a>(
    index_config: Option<&'a IndexConfig>,
    policy: Option<&'a crate::PolicyContext>,
    tracker: Option<&'a Tracker>,
) -> StageOptions<'a> {
    let mut options = StageOptions::new();
    if let Some(cfg) = index_config {
        options = options.with_index_config(cfg);
    }
    if let Some(p) = policy {
        options = options.with_policy(p);
    }
    if let Some(t) = tracker.filter(|t| t.is_enabled()) {
        options = options.with_tracker(t);
    }
    options
}

/// A staged transaction that passed the checks every write gets after
/// staging: SHACL (with the `shacl` feature), uniqueness, and reasoning
/// modes.
struct CheckedStage {
    view: StagedLedger,
    ns_registry: NamespaceRegistry,
    graph_delta: FxHashMap<fluree_db_core::GraphId, String>,
    /// SHACL validation or uniqueness enforcement ran, so the stage read
    /// beyond the subjects the transaction names.
    governed: bool,
}

impl crate::Fluree {
    /// Stage `txn` and run the post-staging checks. A single per-transaction
    /// `ResolveCtx` serves every cross-ledger governance lookup (SHACL
    /// shapes, constraints, …) so the transaction observes one `resolved_t`
    /// per model ledger. A novelty-backpressure rejection also requests an
    /// index build to the t the ledger was staged at.
    async fn stage_and_check(
        &self,
        ledger: LedgerState,
        #[cfg_attr(not(feature = "shacl"), allow(unused_mut))] mut txn: Txn,
        ns_registry: NamespaceRegistry,
        options: StageOptions<'_>,
        txn_context: Option<&JsonValue>,
        request: Option<&RequestGovernance>,
    ) -> std::result::Result<CheckedStage, fluree_db_transact::TransactError> {
        // Without SHACL support inline shapes cannot be applied, and a request
        // that carries them expects its data checked: refuse rather than
        // commit unchecked.
        #[cfg(not(feature = "shacl"))]
        if txn.opts.shapes.is_some() {
            return Err(fluree_db_transact::TransactError::UnsupportedFeature(
                "inline SHACL shapes (opts.shapes) need a build with SHACL support".to_string(),
            ));
        }
        let inline_unique_properties = txn.opts.unique_properties.clone();
        let ledger_id = ledger.snapshot.ledger_id.clone();
        let base_t = ledger.t();
        let tracker = options.tracker;
        let policy = options.policy_ctx;
        let mut resolve_ctx = match request {
            Some(request) => request.resolve_ctx(&ledger_id, self),
            None => crate::cross_ledger::ResolveCtx::new(&ledger_id, self)
                .with_data_state(ledger.clone()),
        }
        .with_policy_heads(policy);
        #[cfg(feature = "shacl")]
        let shacl_request = ShaclRequest::take(&mut txn, policy);

        let options = options.with_list_storage(write_list_storage(self, &ledger, request).await?);
        // Read once, here where an update's WHERE needs it or by the checks below.
        let own_config = ConfigRead::default();
        let live = match txn.where_patterns.is_empty() && txn.sparql_where.is_none() {
            true => None,
            false => {
                let (config, governing) = match request {
                    Some(request) => (&request.config, &request.state),
                    None => (&own_config, &ledger),
                };
                self.live_for_write(&txn, &ledger, config.get(governing).await)
                    .await?
            }
        };
        let options = options.with_live(live.as_ref());
        // The staged delta, not the Txn's: it includes graphs `GRAPH ?g`
        // templates resolved to, and drives per-graph config lookup.
        //
        // Boxed: every write entry point awaits this, and the staging future
        // inlined into each of them overflows rustc's layout depth limit in
        // callers that nest a few async layers deep.
        let staged = Box::pin(stage_txn(ledger, txn, ns_registry, options)).await;
        let (mut view, mut ns_registry, graph_delta) = match staged {
            Ok(staged) => staged,
            Err(e) => {
                self.request_index_after_novelty_rejection(&ledger_id, base_t, &e)
                    .await;
                return Err(e);
            }
        };

        let checked = Box::pin(check_staged_write(
            &mut view,
            &mut ns_registry,
            &graph_delta,
            WriteChecks {
                #[cfg(feature = "shacl")]
                shacl_request,
                unique_properties: inline_unique_properties.as_deref(),
                tracker,
                txn_context,
                policy,
                guard: crate::config_guard::GuardScope::Authoring,
                request,
                config: Some(&own_config),
            },
            &mut resolve_ctx,
        ))
        .await;
        if let Some(request) = request {
            request.pin_model_heads(&resolve_ctx);
        }
        let governed = checked?;

        Ok(CheckedStage {
            view,
            ns_registry,
            graph_delta,
            governed,
        })
    }
}

impl crate::Fluree {
    /// Stage a transaction against a ledger (no persistence).
    ///
    /// Respects `opts.max-fuel` in the transaction JSON for fuel limits (consistent with query behavior).
    pub async fn stage_transaction(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        txn_json: &JsonValue,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
    ) -> Result<StageResult> {
        self.stage_transaction_tracked(
            ledger,
            txn_type,
            txn_json,
            txn_opts,
            index_config,
            None,
            None,
        )
        .await
    }

    /// Ask the indexer for a build after a write was rejected at max novelty.
    ///
    /// This is the one condition the post-commit triggers cannot cover, because
    /// there is no commit: `at_max_novelty` gates on the ledger's accumulated
    /// novelty rather than on the size of the incoming transaction, so a ledger
    /// loaded with a backlog past `reindex_max_bytes` rejects every write. No
    /// commit means no trigger, and only a completed index build drains novelty
    /// — the one thing that can unblock the ledger is gated behind the one thing
    /// the ledger blocks.
    ///
    /// Fire and forget. **Never wait here.** Only the indexer can drain novelty,
    /// and a caller that holds the ledger while waiting starves the build it is
    /// waiting for; `graph_source::r2rml_materialize` documents the production
    /// deadlock that caused. `trigger_if_idle` registers no waiter and yields to
    /// anything already in flight, so this is naturally rate-limited to once per
    /// idle window however fast the rejections arrive.
    ///
    /// Deliberately not fired for `NoveltyWouldExceed`: that rejection is
    /// already self-healing, because callers halve the batch and retry.
    ///
    /// Call this from every seam that can surface `NoveltyAtMax` to a client.
    /// `at_max_novelty` is checked in four places in `fluree-db-transact`
    /// (`stage`, `stage_graph_mgmt`, `stage_flakes`, and commit entry), which
    /// reach the api layer through five write families: owned-state
    /// insert/upsert/transact, the guarded view path (HTTP transact and SPARQL
    /// UPDATE), credential transact, `stage_turtle_insert` (Turtle/TriG, via
    /// `TxBuilder`), and commit replication (`commit_transfer`). Missing one
    /// does not break correctness — the catch-up sweeps still recover the
    /// ledger — but it costs that family the O(1) recovery and leaves it wedged
    /// for up to two sweep intervals.
    pub(crate) async fn request_index_after_novelty_rejection(
        &self,
        ledger_id: &LedgerId,
        base_t: i64,
        err: &fluree_db_transact::TransactError,
    ) {
        if !matches!(err, fluree_db_transact::TransactError::NoveltyAtMax) {
            return;
        }
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            // A halted ledger starts no build on its own: say why writes are
            // refused, where an operator sees the refusals. (No background
            // indexer exists on wasm32.)
            #[cfg(not(target_arch = "wasm32"))]
            {
                if let Some(status) = handle.status(ledger_id).await.filter(|s| s.halted) {
                    tracing::error!(
                        ledger_id = %ledger_id,
                        base_t,
                        error = status.last_error.as_deref().unwrap_or_default(),
                        "novelty at max: writes are refused because indexing of this ledger \
                         is halted on committed data it cannot index"
                    );
                    return;
                }
            }
            if handle.trigger_if_idle(ledger_id, base_t).await {
                tracing::info!(
                    ledger_id = %ledger_id,
                    base_t,
                    "novelty at max: requested an index build so the retry has headroom"
                );
            }
        }
    }

    /// Stage a JSON-LD transaction with an optional external tracker and
    /// policy context.
    ///
    /// When `external_tracker` is provided, it is used for fuel accounting instead of
    /// the default limits-only tracker derived from the transaction body opts.
    /// When `policy` is provided, modify policies are enforced on staged flakes
    /// (unless the wrapper is root). RDF text is staged by its own lane
    /// (`stage_rdf_text_tracked`), never as JSON-LD.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_transaction_tracked(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        txn_json: &JsonValue,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<StageResult> {
        self.stage_transaction_governed(
            ledger,
            txn_type,
            txn_json,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            None,
        )
        .await
    }

    /// [`Self::stage_transaction_tracked`], governed by `request` when it is
    /// one operation of a multi-operation request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_transaction_governed(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        txn_json: &JsonValue,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);

        // Deterministic, payload-scoped blank-node identity for upsert.
        //
        // Upsert replaces the values at the slots its payload names, so
        // applying the same payload twice should leave the same data. That
        // held only for subjects the payload names: every blank-node-rooted
        // structure inside it — an anonymous `{| … |}` annotation, an OWL
        // restriction, an RDF list — was skolemized under a fresh
        // per-transaction id, so each run minted a new subject and the two
        // runs accumulated instead of collapsing. Upserting one Turtle file
        // twice left two copies of every anonymous claim in it.
        //
        // Scoping the skolem id to the payload makes the identity a function
        // of the document, the way graph sync scopes it to the target graph.
        // Two different payloads still get different scopes, so positional
        // labels cannot collide across unrelated upserts. A caller-supplied
        // id still wins.
        let mut txn_opts = txn_opts;
        if txn_type == TxnType::Upsert && txn_opts.skolem_txn_id.is_none() {
            let scope = fluree_db_core::skolem::doc_scope(upsert_payload_id(txn_json));
            txn_opts.skolem_txn_id = Some(format!("upsert{scope}"));
        }

        let txn = {
            let parse_span = tracing::debug_span!("txn_parse", txn_type = ?txn_type);
            let _guard = parse_span.enter();
            parse_transaction(
                txn_json,
                txn_type,
                txn_opts,
                &mut ns_registry,
                &ledger.snapshot.ledger_id,
            )?
        };

        self.stage_built_txn_tracked(
            ledger,
            txn,
            ns_registry,
            txn_json,
            index_config,
            external_tracker,
            policy,
            request,
        )
        .await
    }

    /// Stage a graph-sync transaction (see
    /// [`fluree_db_transact::Txn::sync_graph`]): the payload is the target
    /// graph's desired full contents, parsed with the staging registry (same
    /// namespace hand-off as any transaction) and homed on `graph`; staging's
    /// sync wave turns it into a delta-only flake set. `allow_empty` confirms
    /// that an empty RDF payload clears the graph.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_sync_transaction_tracked(
        &self,
        ledger: LedgerState,
        graph: &GraphSel,
        payload: crate::GraphPayload<'_>,
        allow_empty: bool,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<StageResult> {
        self.stage_sync_governed(
            ledger,
            graph,
            payload,
            allow_empty,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            None,
        )
        .await
    }

    /// [`Self::stage_sync_transaction_tracked`], governed by `request` when it
    /// is one operation of a multi-operation request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_sync_governed(
        &self,
        ledger: LedgerState,
        graph: &GraphSel,
        payload: crate::GraphPayload<'_>,
        allow_empty: bool,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        // Deterministic, graph-scoped blank-node identity: the payload is
        // the graph's authoritative document, so the same source label must
        // mint the same skolem IRI on every sync — otherwise every
        // bnode-rooted structure (OWL restrictions, RDF lists) would churn
        // as retract+assert on each sync even when unchanged. Exporters
        // that regenerate labels per save (e.g. Protégé's genid) still
        // churn; structural (RDFC-style) canonicalization is the designed
        // follow-up for those. A caller-supplied id wins. `@default` cannot
        // collide with a named graph, whose IRI is absolute.
        let mut txn_opts = txn_opts;
        if txn_opts.skolem_txn_id.is_none() {
            let key = match graph {
                GraphSel::Graph(iri) => iri.as_str(),
                GraphSel::Default => "@default",
            };
            let scope = fluree_db_core::skolem::doc_scope(fluree_db_core::skolem::doc_id(
                "fluree:graph-sync",
                key,
                0,
            ));
            txn_opts.skolem_txn_id = Some(format!("sync{scope}"));
        }
        let mode = GraphOpMode::Sync { allow_empty };
        self.stage_graph_payload_tracked(
            ledger,
            graph,
            payload,
            mode,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            request,
        )
        .await
    }

    /// Stage an insert of `payload`'s triples into `graph`, the default graph
    /// or one named graph. Blank nodes are fresh per transaction, as for any
    /// insert, so posting the same document twice adds two copies of its
    /// blank-node structures (RDF merge). An empty payload is refused.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_graph_insert_tracked(
        &self,
        ledger: LedgerState,
        graph: &GraphSel,
        payload: crate::GraphPayload<'_>,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<StageResult> {
        self.stage_graph_insert_governed(
            ledger,
            graph,
            payload,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            None,
        )
        .await
    }

    /// [`Self::stage_graph_insert_tracked`], governed by `request` when it is
    /// one operation of a multi-operation request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_graph_insert_governed(
        &self,
        ledger: LedgerState,
        graph: &GraphSel,
        payload: crate::GraphPayload<'_>,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        self.stage_graph_payload_tracked(
            ledger,
            graph,
            payload,
            GraphOpMode::Insert,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            request,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_graph_payload_tracked(
        &self,
        ledger: LedgerState,
        graph: &GraphSel,
        payload: crate::GraphPayload<'_>,
        mode: GraphOpMode,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (txn, txn_json) = {
            let parse_span = tracing::debug_span!("txn_parse", txn_type = "graph");
            let _guard = parse_span.enter();
            parse_graph_payload(
                graph,
                payload,
                mode,
                txn_opts,
                &mut ns_registry,
                &ledger.snapshot.ledger_id,
            )?
        };
        self.stage_built_txn_tracked(
            ledger,
            txn,
            ns_registry,
            &txn_json,
            index_config,
            external_tracker,
            policy,
            request,
        )
        .await
    }

    /// Stage RDF text (Turtle or TriG) as a `txn_type` transaction.
    ///
    /// The text is parsed once, by the Turtle parser, into templates
    /// ([`fluree_db_transact::parse_rdf_text_txn`]); nothing is re-encoded
    /// as JSON-LD. Statements land where the document puts them: the default
    /// graph's in the default graph, each block's in its graph, and a
    /// `<#txn-meta>` block's in the commit metadata. An upsert scopes its
    /// blank nodes to the document's content, so the same document upserted
    /// again addresses the same nodes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_rdf_text_tracked(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        text: &str,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<StageResult> {
        self.stage_rdf_text_governed(
            ledger,
            txn_type,
            text,
            txn_opts,
            index_config,
            external_tracker,
            policy,
            None,
        )
        .await
    }

    /// [`Self::stage_rdf_text_tracked`], governed by `request` when it is one
    /// operation of a multi-operation request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_rdf_text_governed(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        text: &str,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (txn, _) = {
            let parse_span =
                tracing::debug_span!("txn_parse", txn_type = ?txn_type, rdf_bytes = text.len());
            let _guard = parse_span.enter();
            fluree_db_transact::parse_rdf_text_txn(
                text,
                txn_type,
                Placement::AsWritten,
                false,
                txn_opts,
                &mut ns_registry,
            )
            .map_err(rdf_text_error)?
        };
        // RDF text has no JSON body: no `opts.maxFuel` to read and no
        // `@context` to compact violation messages with.
        self.stage_built_txn_tracked(
            ledger,
            txn,
            ns_registry,
            &JsonValue::Null,
            index_config,
            external_tracker,
            policy,
            request,
        )
        .await
    }

    /// Shared staging tail for a fully-built JSON-LD [`Txn`]: uniqueness /
    /// SHACL / reasoning validation and [`StageResult`] assembly.
    #[allow(clippy::too_many_arguments)]
    async fn stage_built_txn_tracked(
        &self,
        ledger: LedgerState,
        txn: Txn,
        mut ns_registry: NamespaceRegistry,
        txn_json: &JsonValue,
        index_config: Option<&IndexConfig>,
        external_tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        // Extract txn_meta before staging consumes the Txn.
        let txn_meta = txn.txn_meta.clone();
        let sync_graph = txn.sync_graph.clone();
        let read_subjects = bounded_read_subjects(&txn, &mut ns_registry, &ledger);

        // Use external tracker if provided, otherwise fall back to limits-only tracker
        let limits_tracker;
        let tracker = match external_tracker {
            Some(t) => t,
            None => {
                limits_tracker = tracker_for_limits(txn_json);
                &limits_tracker
            }
        };

        let options = stage_options(index_config, policy, Some(tracker));

        let staged = self
            .stage_and_check(
                ledger,
                txn,
                ns_registry,
                options,
                txn_json.get("@context"),
                request,
            )
            .await?;

        let scope = write_scope(
            read_subjects,
            &staged.view,
            staged.governed || policy.is_some(),
        );
        Ok(StageResult {
            view: staged.view,
            ns_registry: staged.ns_registry,
            scope,
            txn_meta,
            graph_delta: staged.graph_delta,
            sync_graph,
        })
    }

    /// Stage a pre-built transaction IR (bypasses JSON/Turtle parsing).
    ///
    /// This is used for SPARQL UPDATE where the transaction has already been
    /// lowered to the IR representation. When `policy` is `Some`, modify policies
    /// are enforced on staged flakes (unless the wrapper is root).
    pub async fn stage_transaction_from_txn(
        &self,
        ledger: LedgerState,
        txn: fluree_db_transact::Txn,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
    ) -> Result<StageResult> {
        self.stage_txn_governed(ledger, txn, index_config, policy, tracker, None)
            .await
    }

    /// [`Self::stage_transaction_from_txn`] for one operation of a
    /// multi-operation request: its checks are governed by the state before
    /// the request, and the config guard is left to the request's merged view.
    pub(crate) async fn stage_txn_governed(
        &self,
        ledger: LedgerState,
        txn: fluree_db_transact::Txn,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let sync_graph = txn.sync_graph.clone();
        let (view, ns_registry, scope, txn_meta, graph_delta) = self
            .stage_view_once(
                ledger,
                txn,
                ns_registry,
                index_config,
                policy,
                tracker,
                request,
            )
            .await?;
        Ok(StageResult {
            view,
            ns_registry,
            scope,
            txn_meta,
            graph_delta,
            sync_graph,
        })
    }

    /// Stage one transaction against `ledger` using a caller-supplied namespace
    /// registry, returning the staged view, the advanced registry, and the
    /// transaction's extracted metadata. Threading the registry lets a caller
    /// stage several transactions into one commit (see
    /// [`Self::stage_pair_from_txns`]) with consistent first-time namespace
    /// codes across the merged flake set.
    #[allow(clippy::too_many_arguments)]
    async fn stage_view_once(
        &self,
        ledger: LedgerState,
        txn: fluree_db_transact::Txn,
        mut ns_registry: NamespaceRegistry,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
        request: Option<&RequestGovernance>,
    ) -> Result<(
        StagedLedger,
        NamespaceRegistry,
        WriteScope,
        Vec<TxnMetaEntry>,
        FxHashMap<fluree_db_core::GraphId, String>,
    )> {
        // Adopt any namespace allocations the lowering step already made
        // (e.g. `lower_sparql_update` allocates IRIs against a caller-owned
        // registry to build the templates' Sids). The staging registry must
        // both (a) know about the codes for in-session lookups and (b)
        // record them in its persistence delta so the commit envelope
        // captures them — otherwise the committed snapshot omits the
        // mapping and post-commit SELECT can't resolve the predicate IRI
        // back to the same Sid the flake was stored under.
        //
        // Conflicts here are retry-safe: they happen when two concurrent
        // SPARQL UPDATEs both lower against the same pre-commit snapshot
        // and pick the same first-time namespace code for different
        // prefixes. The second writer should re-lower against the latest
        // snapshot (which now sees the first writer's namespaces) — surface
        // as `NamespaceConflict` so callers in the same family as
        // `CommitConflict` / `PublishLostRace` can treat it uniformly.
        if !txn.namespace_delta.is_empty() {
            ns_registry
                .adopt_delta_for_persistence(&txn.namespace_delta)
                .map_err(|e| {
                    ApiError::Transact(fluree_db_transact::TransactError::NamespaceConflict(
                        e.to_string(),
                    ))
                })?;
        }

        // Extract txn_meta before staging consumes the Txn.
        let txn_meta = txn.txn_meta.clone();
        let read_subjects = bounded_read_subjects(&txn, &mut ns_registry, &ledger);

        let options = stage_options(index_config, policy, tracker);

        let staged = self
            .stage_and_check(
                ledger,
                txn,
                ns_registry,
                options,
                // Txn-based entry: no source document, so no authoring
                // context to compact violation messages against.
                None,
                request,
            )
            .await?;

        let scope = write_scope(
            read_subjects,
            &staged.view,
            staged.governed || policy.is_some(),
        );
        Ok((
            staged.view,
            staged.ns_registry,
            scope,
            txn_meta,
            staged.graph_delta,
        ))
    }

    /// What is attached to the graphs of `ledger`, for a write whose WHERE may read
    /// them. A write to the config graph alone may be what repairs `config`, and takes
    /// one that cannot be read or followed as attaching nothing.
    async fn live_for_write(
        &self,
        txn: &Txn,
        ledger: &LedgerState,
        config: std::result::Result<Option<Arc<LedgerConfig>>, fluree_db_transact::TransactError>,
    ) -> std::result::Result<
        Option<fluree_db_query::lookup::LiveGraphs>,
        fluree_db_transact::TransactError,
    > {
        let live = match config {
            Ok(Some(config)) => {
                #[cfg(feature = "http")]
                let live = Box::pin(self.live_graphs(ledger, &config)).await;
                #[cfg(not(feature = "http"))]
                let live = crate::view::live_without_http(ledger, &config);
                live.map_err(|e| {
                    fluree_db_transact::TransactError::ConfigUnavailable(e.to_string())
                })
            }
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        };
        let mut templates = txn.delete_templates.iter().chain(&txn.insert_templates);
        let is_repair = |template: &fluree_db_transact::TripleTemplate| match &template.graph {
            fluree_db_transact::TemplateGraph::Iri(iri) => {
                fluree_db_core::graph_registry::names_config_graph(iri)
            }
            _ => false,
        };
        match live {
            Err(_) if templates.all(is_repair) => Ok(None),
            live => live,
        }
    }

    /// Stage an ordered pair of transactions against the same base ledger and
    /// merge them into a single [`StageResult`], so a subsequent `build_commit`
    /// publishes both as **one** commit at `t+1`. Both WHERE clauses evaluate
    /// against the same base state; the namespace registry is threaded from the
    /// first staging into the second so first-time namespace codes stay
    /// consistent across the merged flake set.
    ///
    /// This backs per-row relationship `MERGE … ON MATCH SET`, which decomposes
    /// into two disjoint operations — an `ON MATCH SET` over already-existing
    /// edges, then a find-or-create over the absent rows — that cannot share
    /// one `Txn`'s WHERE (their guards are `EXISTS` vs `NOT EXISTS`). The two
    /// write disjoint subjects and the second never reads the first's writes,
    /// so evaluating both against the same base and concatenating their flakes
    /// is equivalent to the sequential semantics — with true all-or-nothing
    /// atomicity: either the merged commit publishes, or an error returns with
    /// nothing committed.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_pair_from_txns(
        &self,
        ledger: LedgerState,
        first: fluree_db_transact::Txn,
        second: fluree_db_transact::Txn,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
        enclosing: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        // Both branches stage against the same base, under one config read,
        // and the config guard runs once, over the merged view: this pair's,
        // or, inside an enclosing request, that request's whole result.
        let own;
        let request = match enclosing {
            Some(request) => request,
            None => {
                own = RequestGovernance::new(ledger.clone(), policy);
                &own
            }
        };
        let (view1, ns_registry, _, mut txn_meta, mut graph_delta) = self
            .stage_view_once(
                ledger.clone(),
                first,
                ns_registry,
                index_config,
                policy,
                tracker,
                Some(request),
            )
            .await?;
        let (view2, ns_registry, _, meta2, gdelta2) = self
            .stage_view_once(
                ledger,
                second,
                ns_registry,
                index_config,
                policy,
                tracker,
                Some(request),
            )
            .await?;

        txn_meta.extend(meta2);
        graph_delta.extend(gdelta2);

        // Concatenate the two staged flake sets into one view over the shared
        // base. The branches write disjoint subjects (the `ON MATCH SET` over
        // existing annotation Sids; the create branch over fresh blank nodes +
        // endpoints), so no assertion/retraction reconciliation is needed.
        // Cypher writes are default-graph only, so the reverse-graph map is
        // empty (default-graph flakes route to g_id 0 with no lookup).
        let (base, mut flakes) = view1.into_parts();
        let (_, flakes2) = view2.into_parts();
        flakes.extend(flakes2);

        let reverse_graph: HashMap<fluree_db_core::Sid, GraphId> = HashMap::new();
        let mut view = StagedLedger::new(base, flakes, &reverse_graph).map_err(|e| {
            ApiError::internal(format!("merging staged Cypher MERGE branches: {e}"))
        })?;
        if enclosing.is_none() {
            guard_request_view(&mut view, &ns_registry, &graph_delta, policy).await?;
        }

        Ok(StageResult {
            view,
            ns_registry,
            // The pair path commits under the lock; nothing re-bases it.
            scope: WriteScope::Unbounded,
            txn_meta,
            graph_delta,
            sync_graph: None,
        })
    }

    /// Stage a SPARQL UPDATE request's transaction IRs **sequentially** and
    /// return ONE staged view over the original base state.
    ///
    /// SPARQL 1.1 Update §3.1: each operation of a `;`-separated request
    /// observes the graph-store state left by the previous one, while the
    /// whole request is one atomic transaction (roadmap decision D-10:
    /// sequential staging within ONE commit — not N commits).
    ///
    /// Dispatch:
    /// - exactly one `Txn` → delegates to [`Self::stage_transaction_from_txn`]
    ///   (the single-operation path is untouched);
    /// - zero `Txn`s (empty / prologue-only request) → a zero-flake staged
    ///   view; committing it reports `EmptyTransaction`, the same outcome as
    ///   an update whose WHERE matched nothing (a valid no-op);
    /// - N ≥ 2 → the sequential loop below.
    ///
    /// Loop shape, per operation:
    /// 1. stage it against the current (virtual) state with the FULL per-op
    ///    pipeline — namespace adoption, policy enforcement, SHACL,
    ///    uniqueness; the final state (base + all N ops) is exactly what op
    ///    N's validators saw. Per-op validation is a documented semantics
    ///    choice: a transiently-invalid-but-finally-valid request aborts at
    ///    the offending operation (required for ordered uniqueness;
    ///    deliberate for SHACL — no deferred constraints). What validates is
    ///    fixed for the whole request: every operation reads the config,
    ///    shapes and uniqueness constraints of the state before the request,
    ///    so an earlier operation cannot relax a later one's checks, exactly
    ///    as a single transaction's checks read its pre-transaction state.
    ///    The config guard, which checks the integrity of what is committed,
    ///    runs once, over the merged view;
    /// 2. fold its flakes into the merged set, re-stamped to the final
    ///    commit `t` (`base.t() + 1`), last-wins per fact identity
    ///    `(g, s, p, o, dt, m)`, and a fact a later operation reversed back
    ///    to how the base had it dropped — so `INSERT x ; DELETE x` commits
    ///    nothing for a new `x` and `DELETE x ; INSERT x` nothing for an
    ///    existing one, matching ordered application;
    /// 3. overlay them onto the state as committed novelty (a commit-
    ///    record-less "virtual commit",
    ///    [`LedgerState::apply_staged_flakes_for_sequential_staging`]) so
    ///    the next operation's WHERE evaluates over them.
    ///
    /// The final [`StagedLedger`] layers the merged fold over the ORIGINAL
    /// base, so `build_commit` stamps `t+1` and applies the union envelope
    /// deltas exactly as a single-operation commit would.
    pub async fn stage_transaction_from_txns(
        &self,
        ledger: LedgerState,
        txns: Vec<fluree_db_transact::Txn>,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
    ) -> Result<StageResult> {
        self.stage_txns_governed(ledger, txns, index_config, policy, tracker, None)
            .await
    }

    /// [`Self::stage_transaction_from_txns`], governed by `request` when the
    /// whole SPARQL request is one operation of an enclosing request.
    pub(crate) async fn stage_txns_governed(
        &self,
        ledger: LedgerState,
        txns: Vec<fluree_db_transact::Txn>,
        index_config: Option<&IndexConfig>,
        policy: Option<&crate::PolicyContext>,
        tracker: Option<&Tracker>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        if txns.len() == 1 {
            let txn = txns.into_iter().next().expect("length checked");
            return self
                .stage_txn_governed(ledger, txn, index_config, policy, tracker, request)
                .await;
        }

        if txns.is_empty() {
            let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
            let view = StagedLedger::new(ledger, Vec::new(), &HashMap::new())?;
            return Ok(StageResult {
                view,
                ns_registry,
                scope: WriteScope::Subjects(FxHashSet::default()),
                txn_meta: Vec::new(),
                graph_delta: FxHashMap::default(),
                sync_graph: None,
            });
        }

        let mut stager = match request {
            Some(request) => SequentialStager::within(ledger, request),
            None => SequentialStager::new(ledger, policy),
        };
        let op_count = txns.len();
        for (i, txn) in txns.into_iter().enumerate() {
            // The last operation's apply is skipped: nothing reads the
            // virtual state after it (the merged view layers over the
            // ORIGINAL base).
            let advance = i + 1 < op_count;
            stager
                .stage(self, txn, index_config, tracker, advance)
                .await?;
        }
        stager.finish().await
    }

    /// Stage a transaction with policy enforcement + tracking (opts.meta / opts.max-fuel).
    ///
    /// This is the transaction-side equivalent of `query_connection_tracked_with_policy`.
    pub(crate) async fn stage_transaction_tracked_with_policy(
        &self,
        ledger: LedgerState,
        input: TrackedTransactionInput<'_>,
        index_config: Option<&IndexConfig>,
        tracker: &Tracker,
    ) -> std::result::Result<StageResult, TrackedErrorResponse> {
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let txn = {
            let parse_span = tracing::debug_span!("txn_parse", txn_type = ?input.txn_type);
            let _guard = parse_span.enter();
            parse_transaction(
                input.txn_json,
                input.txn_type,
                input.txn_opts,
                &mut ns_registry,
                &ledger.snapshot.ledger_id,
            )
            .map_err(|e| TrackedErrorResponse::from_api(e, tracker.tally()))?
        };

        // Extract txn_meta and the sync target before staging consumes the Txn.
        let txn_meta = txn.txn_meta.clone();
        let sync_graph = txn.sync_graph.clone();

        // Build stage options with policy and tracker
        let mut options = StageOptions::new()
            .with_policy(input.policy)
            .with_tracker(tracker);
        if let Some(cfg) = index_config {
            options = options.with_index_config(cfg);
        }

        let staged = self
            .stage_and_check(
                ledger,
                txn,
                ns_registry,
                options,
                // The source document IS available here — `parse_transaction`
                // above borrows it — so violations compact against the
                // author's own terms. This entry point is where policy-bearing
                // writes land, including the tracked server write path, so
                // passing `None` here meant that on a deployed server with
                // policy on, essentially every rejected write reported full
                // IRIs while the same transaction without a policy reported
                // `ex:alex`.
                input.txn_json.get("@context"),
                None,
            )
            .await
            .map_err(|e| TrackedErrorResponse::from_api(e, tracker.tally()))?;

        Ok(StageResult {
            view: staged.view,
            ns_registry: staged.ns_registry,
            // Policy-bearing writes commit under the lock; nothing re-bases them.
            scope: WriteScope::Unbounded,
            txn_meta,
            graph_delta: staged.graph_delta,
            sync_graph,
        })
    }

    /// Convenience: stage + commit + tracking + policy.
    ///
    /// Returns `(TransactResult, TrackingTally?)` on success, or `TrackedErrorResponse` on error.
    pub async fn transact_tracked_with_policy(
        &self,
        ledger: LedgerState,
        input: TrackedTransactionInput<'_>,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> std::result::Result<(TransactResult, Option<TrackingTally>), TrackedErrorResponse> {
        let store_raw_txn = input.txn_opts.store_raw_txn.unwrap_or(false);
        let txn_json_for_commit = input.txn_json.clone();

        let opts = input.txn_json.as_object().and_then(|o| o.get("opts"));
        let tracker = Tracker::new(TrackingOptions::from_opts_value(opts));

        // Spawn raw transaction upload in parallel with staging when opted in.
        // Upload overlaps with parse/policy/flake-generation CPU work; commit()
        // awaits the handle just before writing the commit blob, so durability
        // is preserved but serial latency is eliminated on fast paths.
        let commit_opts = if commit_opts.raw_txn_upload.is_none() && store_raw_txn {
            let content_store = self.content_store(&ledger.storage_namespace());
            commit_opts
                .with_content_hash(self.content_hash())
                .with_raw_txn_spawned(content_store, txn_json_for_commit)
        } else {
            commit_opts
        };

        let txn_type = input.txn_type;
        let staged = self
            .stage_transaction_tracked_with_policy(ledger, input, Some(index_config), &tracker)
            .await?;
        let result = self
            .commit_stage_result(staged, txn_type, commit_opts, index_config)
            .await
            .map_err(|e| TrackedErrorResponse::from_api(e, tracker.tally()))?;
        Ok((result, tracker.tally()))
    }

    /// Commit `staged` — or skip the commit when it is a no-op
    /// ([`StageResult::is_noop`]) — then refresh the cache and trigger
    /// indexing.
    pub(crate) async fn commit_stage_result(
        &self,
        staged: StageResult,
        txn_type: TxnType,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        let noop = staged.is_noop(txn_type);
        let StageResult {
            view,
            ns_registry,
            txn_meta,
            graph_delta,
            ..
        } = staged;
        let (receipt, ledger) = if noop {
            let (base, flakes) = view.into_parts();
            debug_assert!(
                flakes.is_empty(),
                "no-op transaction path requires zero staged flakes"
            );
            (CommitReceipt::no_op(base.t()), base)
        } else {
            let commit_opts = commit_opts
                .with_txn_meta(txn_meta)
                .with_graph_iris(graph_delta.into_values());
            self.commit_staged(view, ns_registry, index_config, commit_opts)
                .await?
        };
        Ok(self
            .finalize_owned_commit(receipt, ledger, index_config)
            .await)
    }

    /// Commit a staged transaction (persists commit record + publishes nameservice head).
    pub async fn commit_staged(
        &self,
        mut view: StagedLedger,
        ns_registry: NamespaceRegistry,
        index_config: &IndexConfig,
        commit_opts: CommitOpts,
    ) -> Result<(CommitReceipt, LedgerState)> {
        // A commit publishes to the ledger's record and never creates one:
        // a state that has none belongs to a ledger that was never created.
        if view.base().ns_record.is_none() {
            return Err(ApiError::NotFound(format!(
                "Ledger not found: {}; create it with create_ledger before committing",
                view.base().ledger_id()
            )));
        }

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
        }

        #[cfg(feature = "native")]
        let _reconciliation = self.hold_against_reconciliation(&view).await?;
        let content_store = self.content_store(&view.base().storage_namespace());
        let publisher = self.publisher()?;
        let (receipt, ledger) = commit_txn(
            view,
            ns_registry,
            &content_store,
            publisher,
            index_config,
            commit_opts.with_content_hash(self.content_hash()),
        )
        .await?;
        Ok((receipt, ledger))
    }

    /// Write a freshly-committed owned-state `LedgerState` back into the
    /// ledger-manager cache so a subsequent `db()` / `ledger_cached()` observes
    /// the commit (read-your-writes).
    ///
    /// Only an already-cached handle is updated — an uncached ledger loads fresh
    /// from the nameservice head on next access, which already reflects the
    /// commit. A load already in flight may have read the nameservice before
    /// the commit, so it is waited for first and the handle it caches is
    /// updated: a write that returns during a cold load returns once that load
    /// lands. The replace is monotonic (skipped when the cache has advanced
    /// past `new_state`) so a concurrent writer can't be rolled back.
    ///
    /// The guarded builder path does NOT use this: it holds the write guard
    /// across stage + commit and updates the cache via `finalize_commit`.
    pub(crate) async fn sync_owned_commit_to_cache(&self, new_state: &LedgerState) {
        let Some(mgr) = self.ledger_manager.as_ref() else {
            return;
        };
        // A load in flight may have read the nameservice before this commit.
        mgr.join_load(new_state.ledger_id()).await;
        let Some(handle) = mgr.get_loaded_handle(new_state.ledger_id()).await else {
            return;
        };
        let mut guard = handle.lock_for_write().await;
        if new_state.t() <= guard.state().t() {
            return;
        }
        let mut refreshed = new_state.clone();
        if let Err(e) = self.refresh_index(&mut refreshed).await {
            // Couldn't reattach the index for the new state — evict so the next
            // access reloads fresh rather than serving a stale cached handle.
            drop(guard);
            tracing::warn!(
                error = %e,
                ledger_id = %new_state.ledger_id(),
                "post-commit cache refresh failed; evicting cached handle"
            );
            mgr.disconnect(new_state.ledger_id()).await;
            return;
        }
        handle.sync_binary_store_from_state(&refreshed).await;
        guard.replace(refreshed);
    }

    /// Shared tail for the owned-state commit methods: write the new state
    /// back into the cache (read-your-writes), compute the indexing status,
    /// and trigger background indexing when needed.
    pub(crate) async fn finalize_owned_commit(
        &self,
        receipt: CommitReceipt,
        ledger: LedgerState,
        index_config: &IndexConfig,
    ) -> TransactResult {
        self.sync_owned_commit_to_cache(&ledger).await;

        // Compute indexing status AFTER publish_commit succeeds.
        let indexing_enabled = self.indexing_mode.is_enabled() && self.defaults_indexing_enabled();
        let indexing_needed = ledger.should_reindex(index_config);
        let indexing_status = IndexingStatus {
            enabled: indexing_enabled,
            needed: indexing_needed,
            novelty_size: ledger.novelty_size(),
            index_t: ledger.index_t(),
            commit_t: receipt.t,
        };

        // Trigger indexing AFTER publish_commit succeeds (fast operation).
        if let IndexingMode::Background(handle) = &self.indexing_mode {
            if indexing_enabled && indexing_needed {
                handle.trigger(ledger.ledger_id(), receipt.t).await;
            }
        }

        TransactResult {
            receipt,
            ledger,
            indexing: indexing_status,
        }
    }

    /// Convenience: stage + commit.
    ///
    /// After a successful commit (including nameservice publish), this method:
    /// 1. Computes `IndexingStatus` with hints for external indexers
    /// 2. If `indexing_mode` is `Background` and `indexing_needed`, triggers indexing
    pub async fn transact(
        &self,
        ledger: LedgerState,
        txn_type: TxnType,
        txn_json: &JsonValue,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        let store_raw_txn = txn_opts.store_raw_txn.unwrap_or(false);

        // Spawn raw_txn upload in parallel with staging when opted in.
        let commit_opts = if commit_opts.raw_txn_upload.is_none() && store_raw_txn {
            let content_store = self.content_store(&ledger.storage_namespace());
            commit_opts
                .with_content_hash(self.content_hash())
                .with_raw_txn_spawned(content_store, txn_json.clone())
        } else {
            commit_opts
        };

        let staged = self
            .stage_transaction(ledger, txn_type, txn_json, txn_opts, Some(index_config))
            .await?;
        self.commit_stage_result(staged, txn_type, commit_opts, index_config)
            .await
    }

    /// Insert new data into the ledger
    ///
    /// Fails if any subject with a concrete `@id` already has triples in the ledger.
    /// Blank nodes are always allowed (they generate fresh IDs).
    ///
    /// # Arguments
    ///
    /// * `ledger` - The ledger state (consumed)
    /// * `data` - JSON-LD data to insert
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree.insert(ledger, json!({
    ///     "@context": {"ex": "http://example.org/"},
    ///     "@id": "ex:alice",
    ///     "ex:name": "Alice",
    ///     "ex:age": 30
    /// })).await?;
    /// ```
    pub async fn insert(&self, ledger: LedgerState, data: &JsonValue) -> Result<TransactResult> {
        let index_config = self.default_index_config();
        self.transact(
            ledger,
            TxnType::Insert,
            data,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
        )
        .await
    }

    /// Insert new data from Turtle format (direct flake path).
    ///
    /// Parses Turtle directly into assertion flakes, bypassing the
    /// JSON-LD / Txn IR intermediate representations.
    ///
    /// # Arguments
    ///
    /// * `ledger` - The ledger state (consumed)
    /// * `turtle` - Turtle (TTL) format data
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree.insert_turtle(ledger, r#"
    ///     @prefix ex: <http://example.org/> .
    ///     ex:alice ex:name "Alice" ;
    ///              ex:age 30 .
    /// "#).await?;
    /// ```
    pub async fn insert_turtle(&self, ledger: LedgerState, turtle: &str) -> Result<TransactResult> {
        let index_config = self.default_index_config();
        self.insert_turtle_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
            None,
        )
        .await
    }

    /// Insert new data from Turtle format with options (direct flake path).
    ///
    /// Same as `insert_turtle` but allows custom transaction and commit options.
    /// Prefer using the builder API: `fluree.transact(ledger).insert_turtle(ttl).txn_opts(...).execute()`.
    #[doc(hidden)]
    pub async fn insert_turtle_with_opts(
        &self,
        ledger: LedgerState,
        turtle: &str,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<TransactResult> {
        let store_raw_txn = txn_opts.store_raw_txn.unwrap_or(false);

        // Spawn raw Turtle upload in parallel with staging when opted in.
        let commit_opts = if commit_opts.raw_txn_upload.is_none() && store_raw_txn {
            let content_store = self.content_store(&ledger.storage_namespace());
            commit_opts
                .with_content_hash(self.content_hash())
                .with_raw_txn_spawned(content_store, JsonValue::String(turtle.to_string()))
        } else {
            commit_opts
        };

        let staged = self
            .stage_turtle_insert_with_opts(
                ledger,
                turtle,
                txn_opts,
                Some(index_config),
                None,
                policy,
                None,
            )
            .await?;
        self.commit_stage_result(staged, TxnType::Insert, commit_opts, index_config)
            .await
    }

    /// Stage a Turtle or TriG INSERT.
    ///
    /// Turtle is parsed directly to flakes by `FlakeSink`, bypassing JSON-LD /
    /// IR. A TriG document (graph blocks, `<#txn-meta>`) is parsed into
    /// templates, as a TriG upsert is, and staged with insert semantics.
    pub async fn stage_turtle_insert(
        &self,
        ledger: LedgerState,
        turtle: &str,
        index_config: Option<&IndexConfig>,
        tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
    ) -> Result<StageResult> {
        self.stage_turtle_insert_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            index_config,
            tracker,
            policy,
            None,
        )
        .await
    }

    /// [`Self::stage_turtle_insert`] with the caller's transaction options,
    /// which only the TriG path reads.
    ///
    /// The streaming Turtle parser has no graph-block production, so it stops
    /// at a TriG document's first block. Only then is the document read as
    /// TriG, which keeps the second parse off plain Turtle entirely.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_turtle_insert_with_opts(
        &self,
        ledger: LedgerState,
        turtle: &str,
        #[cfg_attr(not(feature = "shacl"), allow(unused_mut))] mut txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        use fluree_db_transact::{generate_txn_id, stage_flakes, FlakeSink};

        // Without SHACL support inline shapes cannot be applied, and a caller
        // that sends them expects its data checked: refuse rather than commit
        // unchecked, as the other lanes do.
        #[cfg(not(feature = "shacl"))]
        if txn_opts.shapes.is_some() {
            return Err(fluree_db_transact::TransactError::UnsupportedFeature(
                "inline SHACL shapes (opts.shapes) need a build with SHACL support".to_string(),
            )
            .into());
        }

        let span = tracing::debug_span!(
            "stage_turtle_insert",
            ledger_t = ledger.t(),
            new_t = ledger.t() + 1,
            turtle_bytes = turtle.len()
        );
        let _guard = span.enter();

        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let new_t = ledger.t() + 1;
        // Captured before `ledger` moves into `stage_flakes`, so a max-novelty
        // rejection can name the ledger and the t the indexer should build to.
        let ledger_id_owned = ledger.snapshot.ledger_id.clone();
        let base_t = ledger.t();
        let txn_id = generate_txn_id();

        let list_storage = write_list_storage(self, &ledger, request)
            .await
            .map_err(ApiError::from)?;

        // Parse Turtle directly to flakes
        let parse_span =
            tracing::debug_span!("turtle_parse_to_flakes", turtle_bytes = turtle.len());
        let parsed = {
            let _g = parse_span.enter();
            let mut sink = FlakeSink::new(&mut ns_registry, new_t, txn_id.clone())
                .with_list_storage(list_storage);
            fluree_graph_turtle::parse(turtle, &mut sink).map(|()| sink.into_flakes_and_lists())
        };
        let flakes = match parsed {
            Ok(parts) => {
                stamp_fast_path(TURTLE_INSERT_SITE, FastPathOutcome::Proceed);
                let (mut flakes, lists) = parts.map_err(ApiError::from)?;
                // An insert retracts nothing, so every list member the ledger
                // holds survives it.
                flakes.extend(
                    fluree_db_transact::lists::store_lists(&ledger, lists, &txn_id, |_| false)
                        .await
                        .map_err(ApiError::from)?,
                );
                flakes
            }
            Err(turtle_err) => {
                return self
                    .stage_trig_insert(
                        ledger,
                        turtle,
                        turtle_err.into(),
                        txn_opts,
                        index_config,
                        tracker,
                        policy,
                        request,
                    )
                    .await;
            }
        };
        tracing::info!(flake_count = flakes.len(), "turtle parsed to flakes");

        // Stage the flakes (backpressure + optional policy)
        // Carries f:modify policy for the parsed flakes. Without it a Turtle
        // write would skip transaction-time enforcement entirely (the JSON/IR
        // path applies it via StageOptions; the direct flake path must too).
        let options =
            stage_options(index_config, policy, tracker).with_new_namespaces(ns_registry.delta());
        let mut view = match stage_flakes(ledger, flakes, options).await {
            Ok(view) => view,
            Err(e) => {
                self.request_index_after_novelty_rejection(&ledger_id_owned, base_t, &e)
                    .await;
                return Err(e.into());
            }
        };
        // The checks every write lane runs on its staged view
        // (`check_staged_write`): SHACL, uniqueness and the staged-config
        // guard, under one config read. Plain Turtle has no named-graph
        // metadata (that's TriG), so there is no graph delta: every flake
        // `FlakeSink` produces is in the default graph. The text carries no
        // request settings and no JSON-LD context, so the configured posture
        // applies with the caller's programmatic options (inline shapes, a
        // requested validation mode, inline uniqueness constraints), as for
        // TriG, and violations name full IRIs.
        let mut resolve_ctx = match request {
            Some(request) => request.resolve_ctx(&ledger_id_owned, self),
            None => crate::cross_ledger::ResolveCtx::new(&ledger_id_owned, self)
                .with_data_state(view.base().clone()),
        }
        .with_policy_heads(policy);
        let checked = check_staged_write(
            &mut view,
            &mut ns_registry,
            &rustc_hash::FxHashMap::default(),
            WriteChecks {
                #[cfg(feature = "shacl")]
                shacl_request: ShaclRequest::take_opts(&mut txn_opts, policy),
                unique_properties: txn_opts.unique_properties.as_deref(),
                tracker,
                policy,
                request,
                ..WriteChecks::new(crate::config_guard::GuardScope::Authoring)
            },
            &mut resolve_ctx,
        )
        .await;
        if let Some(request) = request {
            request.pin_model_heads(&resolve_ctx);
        }
        checked.map_err(|e| ApiError::from(fluree_db_transact::TransactError::from(e)))?;

        // Plain Turtle doesn't support named graphs or txn-meta extraction (TriG support handles these)
        Ok(StageResult {
            view,
            ns_registry,
            scope: WriteScope::Unbounded,
            txn_meta: Vec::new(),
            graph_delta: rustc_hash::FxHashMap::default(),
            sync_graph: None,
        })
    }

    /// Stage a document the streaming Turtle parser rejected as a TriG insert:
    /// parsed once into templates, as a TriG upsert is, with insert semantics.
    /// A document with no graph block (`<#txn-meta>` included) isn't TriG, so
    /// its Turtle error stands; a malformed block is reported as one.
    #[allow(clippy::too_many_arguments)]
    async fn stage_trig_insert(
        &self,
        ledger: LedgerState,
        trig: &str,
        turtle_err: ApiError,
        txn_opts: TxnOpts,
        index_config: Option<&IndexConfig>,
        tracker: Option<&Tracker>,
        policy: Option<&crate::PolicyContext>,
        request: Option<&RequestGovernance>,
    ) -> Result<StageResult> {
        // Most rejected documents are plain Turtle with a typo; the locator
        // rules TriG out from tokens alone, and a TriG document is located
        // once.
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let parsed = {
            let parse_span =
                tracing::debug_span!("txn_parse", txn_type = "insert", rdf_bytes = trig.len());
            let _guard = parse_span.enter();
            fluree_db_transact::parse_trig_txn(trig, TxnType::Insert, txn_opts, &mut ns_registry)
                .map_err(rdf_text_error)?
        };
        let Some((txn, _)) = parsed else {
            return Err(turtle_err);
        };
        stamp_fast_path(
            TURTLE_INSERT_SITE,
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
        );
        self.stage_built_txn_tracked(
            ledger,
            txn,
            ns_registry,
            &JsonValue::Null,
            index_config,
            tracker,
            policy,
            request,
        )
        .await
    }

    /// Insert new data with options
    ///
    /// Same as `insert` but allows custom transaction and commit options.
    /// Prefer using the builder API: `fluree.transact(ledger).insert(data).txn_opts(...).execute()`.
    #[doc(hidden)]
    pub async fn insert_with_opts(
        &self,
        ledger: LedgerState,
        data: &JsonValue,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        self.transact(
            ledger,
            TxnType::Insert,
            data,
            txn_opts,
            commit_opts,
            index_config,
        )
        .await
    }

    /// Upsert data into the ledger
    ///
    /// For each (subject, predicate) pair in the data, any existing values are
    /// retracted before the new values are asserted. This implements "replace mode"
    /// semantics.
    ///
    /// # Arguments
    ///
    /// * `ledger` - The ledger state (consumed)
    /// * `data` - JSON-LD data to upsert
    ///
    /// # Example
    ///
    /// ```ignore
    /// // If ex:alice already has an age, it will be replaced
    /// let result = fluree.upsert(ledger, json!({
    ///     "@context": {"ex": "http://example.org/"},
    ///     "@id": "ex:alice",
    ///     "ex:age": 31
    /// })).await?;
    /// ```
    pub async fn upsert(&self, ledger: LedgerState, data: &JsonValue) -> Result<TransactResult> {
        let index_config = self.default_index_config();
        self.transact(
            ledger,
            TxnType::Upsert,
            data,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
        )
        .await
    }

    /// Upsert data from Turtle or TriG
    ///
    /// Parses the document once and upserts it into the ledger: for each
    /// (graph, subject, predicate) it names, the current values are
    /// retracted and the document's values asserted. A TriG document's
    /// blocks upsert into their graphs, and a `<#txn-meta>` block becomes
    /// commit metadata.
    ///
    /// # Arguments
    ///
    /// * `ledger` - The ledger state (consumed)
    /// * `turtle` - Turtle or TriG text
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree.upsert_turtle(ledger, r#"
    ///     @prefix ex: <http://example.org/> .
    ///     ex:alice ex:age 31 .
    /// "#).await?;
    /// ```
    pub async fn upsert_turtle(&self, ledger: LedgerState, turtle: &str) -> Result<TransactResult> {
        let index_config = self.default_index_config();
        self.upsert_turtle_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
        )
        .await
    }

    /// Upsert data from Turtle or TriG with options
    ///
    /// Same as `upsert_turtle` but allows custom transaction and commit options.
    /// Prefer using the builder API: `fluree.transact(ledger).upsert_turtle(ttl).txn_opts(...).execute()`.
    #[doc(hidden)]
    pub async fn upsert_turtle_with_opts(
        &self,
        ledger: LedgerState,
        turtle: &str,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        let store_raw_txn = txn_opts.store_raw_txn.unwrap_or(false);

        // The raw transaction is the text, as for a Turtle insert.
        let commit_opts = if commit_opts.raw_txn_upload.is_none() && store_raw_txn {
            let content_store = self.content_store(&ledger.storage_namespace());
            commit_opts
                .with_content_hash(self.content_hash())
                .with_raw_txn_spawned(content_store, JsonValue::String(turtle.to_string()))
        } else {
            commit_opts
        };

        let staged = self
            .stage_rdf_text_tracked(
                ledger,
                TxnType::Upsert,
                turtle,
                txn_opts,
                Some(index_config),
                None,
                None,
            )
            .await?;
        self.commit_stage_result(staged, TxnType::Upsert, commit_opts, index_config)
            .await
    }

    /// Upsert data with options
    ///
    /// Same as `upsert` but allows custom transaction and commit options.
    /// Prefer using the builder API: `fluree.transact(ledger).upsert(data).txn_opts(...).execute()`.
    #[doc(hidden)]
    pub async fn upsert_with_opts(
        &self,
        ledger: LedgerState,
        data: &JsonValue,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        self.transact(
            ledger,
            TxnType::Upsert,
            data,
            txn_opts,
            commit_opts,
            index_config,
        )
        .await
    }

    /// Update data with WHERE/DELETE/INSERT semantics
    ///
    /// Provides SPARQL UPDATE-style modifications where DELETE and INSERT
    /// templates reference variables bound by WHERE patterns.
    ///
    /// # Arguments
    ///
    /// * `ledger` - The ledger state (consumed)
    /// * `update_json` - Transaction with `where`, `delete`, and `insert` clauses
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Increment everyone's age by 1
    /// let result = fluree.update(ledger, json!({
    ///     "@context": {"ex": "http://example.org/"},
    ///     "where": { "@id": "?s", "ex:age": "?age" },
    ///     "delete": { "@id": "?s", "ex:age": "?age" },
    ///     "insert": { "@id": "?s", "ex:age": { "@value": "?newAge", "@type": "xsd:integer" } }
    /// })).await?;
    /// ```
    pub async fn update(
        &self,
        ledger: LedgerState,
        update_json: &JsonValue,
    ) -> Result<TransactResult> {
        let index_config = self.default_index_config();
        self.transact(
            ledger,
            TxnType::Update,
            update_json,
            TxnOpts::default(),
            CommitOpts::default(),
            &index_config,
        )
        .await
    }

    /// Update data with options
    ///
    /// Same as `update` but allows custom transaction and commit options.
    /// Prefer using the builder API: `fluree.transact(ledger).update(data).txn_opts(...).execute()`.
    #[doc(hidden)]
    pub async fn update_with_opts(
        &self,
        ledger: LedgerState,
        update_json: &JsonValue,
        txn_opts: TxnOpts,
        commit_opts: CommitOpts,
        index_config: &IndexConfig,
    ) -> Result<TransactResult> {
        self.transact(
            ledger,
            TxnType::Update,
            update_json,
            txn_opts,
            commit_opts,
            index_config,
        )
        .await
    }

    // ========================================================================
    // CREDENTIALED TRANSACTION METHODS
    // ========================================================================

    /// Execute a credentialed transaction
    ///
    /// Verifies the signed credential, extracts the identity (DID), and executes
    /// the transaction with policy enforcement based on the verified identity.
    ///
    /// The original signed envelope is stored as `raw_txn` for provenance.
    ///
    /// # Arguments
    /// * `ledger` - The ledger state (consumed)
    /// * `credential` - JWS string or JSON object containing the signed transaction
    ///
    /// # Returns
    /// Transaction result with policy enforcement applied
    ///
    /// # Errors
    /// - Credential verification errors (400/401)
    /// - Transaction execution errors
    #[cfg(feature = "credential")]
    pub async fn credential_transact(
        &self,
        ledger: LedgerState,
        credential: crate::credential::Input<'_>,
    ) -> Result<TransactResult> {
        use fluree_db_credential::CredentialInput;

        // Convert credential to JsonValue for raw_txn storage
        // - JWS string -> JsonValue::String
        // - VC object -> JsonValue object
        let raw_credential: JsonValue = match &credential {
            CredentialInput::Jws(jws) => JsonValue::String(jws.to_string()),
            CredentialInput::Json(json) => (*json).clone(),
        };

        let verified = crate::credential::verify_credential(credential)?;

        // Build policy context with verified identity. Config-aware: a
        // configured `f:policySource` redirects the policy-rule lookup to
        // the declared graph, and config policy defaults merge in — same
        // semantics as the consensus transact path. Under a cross-ledger
        // f:policySource the verified identity is bind-only (?$identity);
        // rule selection needs a f:policyClass in the ledger config, else
        // this fails closed.
        let opts = crate::GovernanceOptions {
            identity: Some(verified.did.clone()),
            ..Default::default()
        };
        let policy_ctx = crate::policy_view::build_transact_policy_context(
            self,
            &ledger.snapshot,
            ledger.novelty.as_ref(),
            Some(ledger.novelty.as_ref()),
            ledger.t(),
            &opts,
        )
        .await?
        .ok_or_else(|| {
            // opts.identity is always set above, so a same-ledger build
            // always yields a context; None would mean the gate logic
            // changed underneath us.
            ApiError::internal(
                "credential transact expected a policy context for a verified identity",
            )
        })?;

        // Context propagation: inject parent context if subject doesn't have one
        let mut txn_json = verified.subject.clone();
        if let (Some(parent_ctx), Some(obj)) = (&verified.parent_context, txn_json.as_object_mut())
        {
            if !obj.contains_key("@context") {
                obj.insert("@context".to_string(), parent_ctx.clone());
            }
        }

        // TxnOpts: context for IRI expansion. The verified DID flows into the
        // commit as `f:identity` via CommitOpts.identity / txn_signature below.
        let txn_opts = TxnOpts {
            context: verified.parent_context,
            ..Default::default()
        };

        // Compute content-addressed txn_id from the raw credential bytes
        let txn_id = {
            use fluree_db_core::sha256_hex;
            let raw_bytes = serde_json::to_vec(&raw_credential).unwrap_or_default();
            let hash_hex = sha256_hex(&raw_bytes);
            format!("fluree:tx:sha256:{hash_hex}")
        };

        // CommitOpts: identity for provenance (emitted as f:identity), raw_txn
        // upload (spawned in parallel with staging), txn_signature for audit.
        // Spawn happens here — after credential verification succeeds — so a
        // failed verification never uploads.
        let content_store = self.content_store(&ledger.storage_namespace());
        let commit_opts = CommitOpts::default()
            .identity(verified.did.clone())
            .with_content_hash(self.content_hash())
            .with_raw_txn_spawned(content_store, raw_credential)
            .with_txn_signature(fluree_db_novelty::TxnSignature {
                signer: verified.did.clone(),
                txn_id: Some(txn_id),
            });

        // Use transact_tracked_with_policy and extract result
        let index_config = self.default_index_config();
        let input = TrackedTransactionInput::new(
            TxnType::Update, // credential-transact! uses update! internally
            &txn_json,
            txn_opts,
            &policy_ctx,
        );
        let (result, _tally) = self
            .transact_tracked_with_policy(ledger, input, commit_opts, &index_config)
            .await
            .map_err(|e: TrackedErrorResponse| {
                // Map TrackedErrorResponse to ApiError, preserving HTTP status
                ApiError::http(e.status, e.error)
            })?;

        Ok(result)
    }
}

impl crate::Fluree {
    /// Update data using a transaction that specifies the ledger ID.
    ///
    /// Transaction update helper where the transaction payload includes
    /// a `ledger` field. The ledger is loaded by alias before executing the update.
    pub async fn update_with_ledger(&self, update_json: &JsonValue) -> Result<TransactResult> {
        let ledger_id = ledger_id_from_txn(update_json)?;
        let ledger = self.ledger(ledger_id).await?;
        self.update(ledger, update_json).await
    }

    /// Update data using a ledger-specified transaction with tracking enabled.
    ///
    /// Returns the transaction result plus tracking tally (if requested by opts).
    pub async fn update_with_ledger_tracked(
        &self,
        update_json: &JsonValue,
    ) -> Result<(TransactResult, Option<TrackingTally>)> {
        let ledger_id = ledger_id_from_txn(update_json)?;
        let ledger = self.ledger(ledger_id).await?;
        let policy_ctx = crate::PolicyContext::new(fluree_db_policy::PolicyWrapper::root(), None);
        let index_config = self.default_index_config();
        let input = TrackedTransactionInput::new(
            TxnType::Update,
            update_json,
            TxnOpts::default(),
            &policy_ctx,
        );
        let (result, tally) = self
            .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_config)
            .await
            .map_err(|e| ApiError::http(e.status, e.error))?;
        Ok((result, tally))
    }
}

// Keep ApiError used (avoid unused import warnings if features change)
#[allow(dead_code)]
fn _ensure_error_used(e: ApiError) -> ApiError {
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A write rejected at max novelty must ask the indexer for a build. It is
    /// the one condition no post-commit trigger can cover, because there is no
    /// commit — and only a completed build drains novelty, so without this the
    /// ledger stays wedged until a restart or a manual reindex.
    ///
    /// The catch-up sweep cannot be what queues this: the ledger is never
    /// created, so `all_records()` never reports it.
    #[tokio::test]
    async fn a_max_novelty_rejection_asks_the_indexer_for_a_build() {
        let fluree = crate::FlureeBuilder::memory()
            .with_indexing_thresholds(1_000, 2_000)
            .build_client()
            .await
            .expect("memory client");

        let pending = |id: &'static str| {
            let mode = fluree.indexing_mode.clone();
            async move {
                match &mode {
                    IndexingMode::Background(handle) => {
                        handle.is_pending(&LedgerId::parse(id).unwrap()).await
                    }
                    IndexingMode::Disabled => panic!("this test needs a background indexer"),
                }
            }
        };

        assert!(
            !pending("wedged:main").await,
            "nothing has asked for a build yet"
        );

        // `NoveltyWouldExceed` must be left alone. That rejection is already
        // self-healing — callers halve the batch and retry — so nudging on it
        // would fire on every split.
        fluree
            .request_index_after_novelty_rejection(
                &LedgerId::parse("wedged:main").unwrap(),
                42,
                &fluree_db_transact::TransactError::NoveltyWouldExceed {
                    current_bytes: 1_500,
                    delta_bytes: 900,
                    max_bytes: 2_000,
                },
            )
            .await;
        assert!(
            !pending("wedged:main").await,
            "a would-exceed rejection is self-healing; only at-max should ask for a build"
        );

        fluree
            .request_index_after_novelty_rejection(
                &LedgerId::parse("wedged:main").unwrap(),
                42,
                &fluree_db_transact::TransactError::NoveltyAtMax,
            )
            .await;
        assert!(
            pending("wedged:main").await,
            "a max-novelty rejection must ask the indexer for a build; without it \
             the write that is blocked never asks for the thing that unblocks it"
        );
    }

    /// The Turtle/TriG write family must ask for a build too.
    ///
    /// `stage_turtle_insert` reaches `at_max_novelty` through `stage_flakes`
    /// rather than through `stage`, so it sits outside the three seams the
    /// JSON-LD paths use. A deployment ingesting Turtle wedges exactly the same
    /// way and, without this, gets only the sweeps — recovery in up to two
    /// sweep intervals instead of immediately.
    ///
    /// `reindex_max_bytes: 0` makes the gate fire on any ledger (`novelty.size
    /// >= 0`), which pins the seam without having to accumulate real novelty.
    #[tokio::test]
    async fn a_turtle_insert_rejected_at_max_novelty_asks_for_a_build() {
        let mut fluree = crate::FlureeBuilder::memory()
            .build_client()
            .await
            .expect("memory client");
        let ledger = fluree
            .create_ledger("turtle:main")
            .await
            .expect("create ledger");

        // The worker is built for its handle and deliberately never spawned, so
        // nothing drains the queue underneath the assertion below. Which
        // nameservice it holds is therefore immaterial.
        let ns: std::sync::Arc<dyn fluree_db_nameservice::IndexingNameService> =
            std::sync::Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
        let (_worker, handle) = fluree_db_indexer::BackgroundIndexerWorker::new(
            fluree.backend().clone(),
            ns,
            fluree_db_indexer::IndexerConfig::default(),
        );
        fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));

        assert!(
            !handle
                .is_pending(&LedgerId::parse("turtle:main").unwrap())
                .await,
            "nothing has asked for a build yet"
        );

        let wedged = IndexConfig {
            reindex_min_bytes: 0,
            reindex_max_bytes: 0,
        };
        // `StageResult` is not `Debug`, so match rather than `expect_err`.
        let Err(err) = fluree
            .stage_turtle_insert(
                ledger,
                "@prefix ex: <http://example.org/> . ex:a ex:b \"c\" .",
                Some(&wedged),
                None,
                None,
            )
            .await
        else {
            panic!("a ledger at max novelty must reject the write");
        };
        assert!(
            matches!(
                err,
                ApiError::Transact(fluree_db_transact::TransactError::NoveltyAtMax)
            ),
            "expected NoveltyAtMax, got {err:?}"
        );

        assert!(
            handle
                .is_pending(&LedgerId::parse("turtle:main").unwrap())
                .await,
            "a Turtle write rejected at max novelty must ask the indexer for a build; \
             without it this write family never asks for the thing that unblocks it"
        );
    }

    /// Without SHACL support, a transaction carrying inline shapes is refused
    /// rather than committed unchecked.
    #[cfg(not(feature = "shacl"))]
    #[tokio::test]
    async fn inline_shapes_are_refused_without_shacl_support() {
        let fluree = crate::FlureeBuilder::memory().build_memory();
        let ledger = fluree
            .create_ledger("tx/no-shacl:main")
            .await
            .expect("create");
        let err = fluree
            .insert(
                ledger,
                &serde_json::json!({
                    "opts": {"shapes": {"@id": "http://example.org/Shape"}},
                    "@id": "http://example.org/a",
                    "http://example.org/p": 1
                }),
            )
            .await
            .expect_err("inline shapes cannot be applied");
        assert!(
            matches!(
                err,
                ApiError::Transact(fluree_db_transact::TransactError::UnsupportedFeature(_))
            ),
            "{err:?}"
        );
    }

    /// A config read failure refuses the transaction instead of admitting it
    /// unchecked. The ledger enforces uniqueness on `ex:email`; a write with a
    /// fresh email, which uniqueness accepts, is refused while config reads
    /// fail and commits once they succeed. Reading a failed config as "no
    /// config" would commit it with no enforcement at all.
    #[tokio::test]
    async fn config_read_failure_refuses_a_governed_write() {
        let fluree = crate::FlureeBuilder::memory().build_memory();
        let ledger = fluree
            .create_ledger("tx/config-read-failure:main")
            .await
            .expect("create");
        let ledger = fluree
            .insert(
                ledger,
                &serde_json::json!({
                    "@context": {"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"},
                    "@graph": [
                        {"@id": "ex:email", "f:enforceUnique": true},
                        {
                            "@id": "urn:config:main",
                            "@type": "f:LedgerConfig",
                            "@graph": "config",
                            "f:transactDefaults": {
                                "@id": "urn:config:transact",
                                "f:uniqueEnabled": true
                            }
                        }
                    ]
                }),
            )
            .await
            .expect("uniqueness config")
            .ledger;
        let record = serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:alice",
            "ex:email": "alice@example.org"
        });

        let err = {
            let _fault = crate::config_resolver::config_read_fault::arm();
            fluree
                .insert(ledger.clone(), &record)
                .await
                .expect_err("an unreadable config refuses the write")
        };
        assert!(
            matches!(
                err,
                ApiError::Transact(fluree_db_transact::TransactError::ConfigUnavailable(_))
            ),
            "{err}"
        );
        assert_eq!(
            err.status_code(),
            500,
            "a storage failure, not a request error"
        );

        fluree
            .insert(ledger, &record)
            .await
            .expect("with the config readable, the write commits");
    }

    /// Whether `err` is a failure to read the ledger config, in either of
    /// its two forms (a transaction's staging lanes, or the API's own reads).
    fn is_config_unavailable(err: &ApiError) -> bool {
        matches!(
            err,
            ApiError::ConfigUnavailable(_)
                | ApiError::Transact(fluree_db_transact::TransactError::ConfigUnavailable(_))
        )
    }

    /// A failure to read the ledger config is the same error, with the same
    /// status, on every lane that reads it: a transaction, a multi-operation
    /// update, the transaction policy context, a query, a fast-forward merge
    /// and a push. Each would otherwise run without the config's checks or
    /// report a request error.
    #[tokio::test]
    async fn config_read_failure_is_config_unavailable_on_every_lane() {
        let fluree = crate::FlureeBuilder::memory().build_memory();
        let name = "tx/config-unavailable";
        let id = format!("{name}:main");
        let ledger = fluree.create_ledger(name).await.expect("create");
        fluree
            .insert(
                ledger,
                &serde_json::json!({
                    "@context": {"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"},
                    "@graph": [
                        {"@id": "ex:email", "f:enforceUnique": true},
                        {
                            "@id": "urn:config:main",
                            "@type": "f:LedgerConfig",
                            "@graph": "config",
                            "f:transactDefaults": {
                                "@id": "urn:config:transact",
                                "f:uniqueEnabled": true
                            }
                        }
                    ]
                }),
            )
            .await
            .expect("uniqueness config");
        fluree
            .create_branch(name, "dev", None, None)
            .await
            .expect("branch");
        let dev = fluree.ledger(&format!("{name}:dev")).await.expect("dev");
        fluree
            .insert(
                dev,
                &serde_json::json!({
                    "@context": {"ex": "http://example.org/"},
                    "@id": "ex:bob",
                    "ex:email": "bob@example.org"
                }),
            )
            .await
            .expect("dev write");
        let record = serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:alice",
            "ex:email": "alice@example.org"
        });
        let dev_handle = fluree
            .ledger_cached(&format!("{name}:dev"))
            .await
            .expect("dev handle");
        let pushed = fluree
            .export_commit_range(
                &dev_handle,
                &crate::ExportCommitsRequest {
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect("export");

        let main = fluree.ledger(&id).await.expect("main");
        let mut errors: Vec<(&str, ApiError)> = Vec::new();
        {
            let _fault = crate::config_resolver::config_read_fault::arm();
            let db = crate::GraphDb::from_ledger_state(&main);
            errors.push((
                "query",
                fluree
                    .query(
                        &db,
                        &serde_json::json!({"select": "?s", "where": {"@id": "?s"}}),
                    )
                    .await
                    .expect_err("query"),
            ));
            errors.push((
                "transaction policy context",
                crate::policy_view::build_transact_policy_context(
                    &fluree,
                    &main.snapshot,
                    main.novelty.as_ref(),
                    Some(main.novelty.as_ref()),
                    main.t(),
                    &crate::GovernanceOptions::default(),
                )
                .await
                .expect_err("policy context"),
            ));
            errors.push((
                "insert",
                fluree
                    .insert(main.clone(), &record)
                    .await
                    .expect_err("insert"),
            ));
            errors.push((
                "multi-operation update",
                fluree
                    .graph(&id)
                    .transact()
                    .sparql_update(
                        "PREFIX ex: <http://example.org/>
                         INSERT DATA { ex:carol ex:email \"carol@example.org\" } ;
                         INSERT DATA { ex:dave ex:email \"dave@example.org\" }",
                    )
                    .commit()
                    .await
                    .expect_err("multi-op"),
            ));
            errors.push((
                "fast-forward merge",
                fluree
                    .merge_branch(
                        name,
                        "dev",
                        Some("main"),
                        crate::ConflictStrategy::default(),
                    )
                    .await
                    .expect_err("merge"),
            ));
            let mut commits = pushed.commits.clone();
            commits.reverse();
            errors.push((
                "push",
                fluree
                    .push_commits(
                        &id,
                        crate::PushCommitsRequest {
                            commits,
                            blobs: pushed.blobs.clone(),
                            missing_blobs: Vec::new(),
                            merged_commits: Vec::new(),
                            commit_ids: Vec::new(),
                            merged_commit_ids: Vec::new(),
                            ..Default::default()
                        },
                        &crate::GovernanceOptions::default(),
                        &fluree.default_index_config(),
                    )
                    .await
                    .expect_err("push"),
            ));
        }
        for (lane, err) in &errors {
            assert!(is_config_unavailable(err), "{lane}: {err:?}");
            assert_eq!(err.status_code(), 500, "{lane}: {err}");
        }

        fluree
            .merge_branch(
                name,
                "dev",
                Some("main"),
                crate::ConflictStrategy::default(),
            )
            .await
            .expect("with the config readable, the merge applies");
    }
}
