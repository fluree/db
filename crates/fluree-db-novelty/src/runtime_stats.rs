use crate::Novelty;
use async_trait::async_trait;
use fluree_db_core::comparator::IndexType;
use fluree_db_core::index_stats::{sort_classes, union_per_graph_classes, CLASS_UNION_GRAPH};
use fluree_db_core::is_rdf_type;
use fluree_db_core::range_provider::{RangeProvider, RangeQuery};
use fluree_db_core::{
    ClassPropertyUsage, ClassRefCount, ClassStatEntry, GraphId, GraphPropertyStatEntry,
    GraphStatsEntry, IndexStats, LedgerSnapshot, LinkStatEntry, OverlayProvider, PropertyStatEntry,
    RangeMatch, RangeOptions, RangeTest, RuntimePredicateId, RuntimeSmallDicts, SharedList, Sid,
    ValueTypeTag,
};
use fluree_db_core::{Flake, FlakeMeta, FlakeValue};
use rustc_hash::{FxHashMap, FxHashSet};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

mod segment_sums;
pub(crate) use segment_sums::SegmentSumsSlot;

#[derive(Debug, thiserror::Error)]
pub enum StatsAssemblyError {
    #[error("{0}")]
    Message(String),
}

#[async_trait]
pub trait StatsLookup: Send + Sync {
    fn runtime_small_dicts(&self) -> Option<&RuntimeSmallDicts> {
        None
    }

    fn persisted_predicate_id_for_sid(&self, _sid: &Sid) -> Option<RuntimePredicateId> {
        None
    }

    fn runtime_predicate_id_for_sid(&self, sid: &Sid) -> Option<RuntimePredicateId> {
        resolve_runtime_predicate_id(sid, self.runtime_small_dicts(), || {
            self.persisted_predicate_id_for_sid(sid)
        })
    }

    async fn lookup_subject_classes(
        &self,
        snapshot: &LedgerSnapshot,
        overlay: &dyn OverlayProvider,
        to_t: i64,
        g_id: GraphId,
        subjects: &[Sid],
    ) -> Result<HashMap<Sid, Vec<Sid>>, StatsAssemblyError>;
}

pub fn resolve_runtime_predicate_id(
    sid: &Sid,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    persisted_lookup: impl FnOnce() -> Option<RuntimePredicateId>,
) -> Option<RuntimePredicateId> {
    runtime_small_dicts
        .and_then(|dicts| dicts.predicate_id(sid))
        .or_else(persisted_lookup)
}

/// Tracing target the novelty/base reconciliation decision is stamped on.
/// Subscribe (e.g. `RUST_LOG=fluree::stats=debug`) to see whether an
/// assembly reconciled or fell back to the blind delta log — the routing
/// stamp regression tests assert against.
pub const STATS_MERGE_TARGET: &str = "fluree::stats";

/// Canonical `site` labels for [`NoveltyMerge::Reconciled`], one per calling
/// surface.
///
/// Constants rather than string literals at the call sites so a routing
/// assertion and the code it asserts about cannot drift apart, and so adding a
/// reconciling surface is a visible edit here.
pub mod stats_merge_site {
    /// `fluree info` / the ledger-info route, class-attributing arm — the
    /// default, since `LedgerInfoOptions::realtime_property_details` is `true`.
    pub const LEDGER_INFO_FULL: &str = "ledger-info-full";
    /// `fluree info` with `realtime_property_details` explicitly disabled.
    pub const LEDGER_INFO_FAST: &str = "ledger-info-fast";
    /// The Cypher `apoc.meta.data` per-`(class, property)` rollup.
    pub const APOC_META_DATA: &str = "apoc-meta-data";
    /// The Cypher catalog shims — `db.labels` / `db.relationshipTypes` /
    /// `db.propertyKeys` / `db.schema.visualization`.
    pub const MERGED_STATS: &str = "merged-stats";
    /// GraphQL schema derivation: which classes are types and which properties
    /// are their fields.
    pub const GRAPHQL_SCHEMA: &str = "graphql-schema";
}

/// Above this many novelty flakes an assembly that asked for
/// [`NoveltyMerge::Reconciled`] declines and falls back to
/// [`NoveltyMerge::Estimate`].
///
/// Reconciliation costs one base-index point lookup per distinct
/// `(graph, subject, predicate)` touched by novelty, so it is bounded work
/// proportional to the window. Measured worst case — every flake a duplicate
/// on its own `(s, p)`, so the probe cache misses on every one, release build,
/// local file-backed ledger (`issue_1391_reconciliation_cost` in
/// `crates/fluree-db-api/tests/it_fast_stats_1391_regression.rs`, run with
/// `--ignored`):
///
/// ```text
/// novelty= 10,008 flakes   estimate 1.5ms   reconciled  41.7ms   (28.0x)
/// novelty= 48,008 flakes   estimate 7.6ms   reconciled 210.0ms   (27.7x)
/// ```
///
/// So ~4.3us per novelty flake, and ~210ms at the ceiling this cap permits.
/// That is a per-request metadata cost, not a query one, and it needs a
/// deliberately raised reindex threshold to reach — the default is low enough
/// that `server_defaults.rs` describes it as reindexing roughly every commit,
/// which keeps the window tiny and all of this in the noise. Real windows also
/// share `(s, p)` across values and carry new subjects, whose dictionary
/// lookup misses cheaply, so they land well under the worst case.
///
/// Above the cap, declining keeps the surface responsive and the counts carry
/// the same drift this fix removes — the stamp records which happened.
const MAX_RECONCILED_NOVELTY_FLAKES: usize = 50_000;

/// How novelty is folded onto the indexed base counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NoveltyMerge {
    /// Charge `+1` per novelty assertion and `-1` per retraction, blindly.
    ///
    /// Fast (no index reads) and wrong by exactly the number of novelty
    /// assertions that restate a fact already in the base index, plus the
    /// number of retractions of facts that were never there. Planner-grade:
    /// selectivity estimation tolerates it, and every COUNT-answering fast
    /// path declines outright when novelty is non-empty, so no query answer
    /// rides on it.
    #[default]
    Estimate,
    /// Resolve each novelty fact identity against the persisted base index
    /// before charging it, so an idempotent re-assert counts zero and a
    /// retraction of an absent fact counts zero.
    ///
    /// For surfaces that render counts to users (`fluree info`, the Cypher
    /// `apoc.meta.data` / `db.*` catalog shims). Falls back to
    /// [`NoveltyMerge::Estimate`] when the snapshot carries no base index to
    /// probe or novelty exceeds [`MAX_RECONCILED_NOVELTY_FLAKES`].
    ///
    /// `site` names the calling surface and is stamped on
    /// [`STATS_MERGE_TARGET`]. It is required, not optional, because a stamp
    /// shared across entry points is useless as a routing assertion: with
    /// several surfaces reconciling inside one capture window, a must-fire
    /// check on a shared label is satisfied by *any* of them rather than by the
    /// one whose numbers are under test.
    Reconciled { site: &'static str },
}

/// Whether merging `novelty` into `indexed` at `to_t` would reproduce `indexed`
/// unchanged: the window is empty, or `to_t` is at or below the published
/// index `t`, which novelty never reaches below.
pub fn merge_is_identity(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    novelty: &Novelty,
    to_t: i64,
) -> bool {
    novelty.is_empty() || to_t <= indexed_t(indexed, snapshot)
}

/// Stats for the query planner: an [`NoveltyMerge::Estimate`] merge that
/// returns `indexed` itself when the merge is an identity.
///
/// The class table carries instance counts only, with no per-class property
/// usage and no per-graph class tables. Anything that reads those needs
/// [`assemble_fast_stats_with`] or [`assemble_full_stats_with`] instead.
pub fn assemble_planner_stats(
    indexed: &Arc<IndexStats>,
    snapshot: &LedgerSnapshot,
    novelty: &Novelty,
    to_t: i64,
    lookup: Option<&dyn StatsLookup>,
) -> Arc<IndexStats> {
    if merge_is_identity(indexed, snapshot, novelty, to_t) {
        return Arc::clone(indexed);
    }
    if let Some(stats) = segment_sums::planner_stats(indexed, snapshot, novelty, to_t, lookup) {
        return Arc::new(stats);
    }
    let mut deltas = NoveltyDeltaResolver::new(indexed, snapshot, novelty, NoveltyMerge::Estimate);
    let stats = assemble_fast_stats_inner(
        indexed,
        snapshot,
        novelty,
        to_t,
        lookup,
        &mut deltas,
        RestatedAttribution::IntraPass,
        ClassDetail::CountsOnly,
    );
    deltas.finish();
    Arc::new(stats)
}

/// Merge novelty into `indexed` with planner-grade [`NoveltyMerge::Estimate`]
/// semantics. See [`assemble_fast_stats_with`] for the reconciled variant.
pub fn assemble_fast_stats(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    novelty: &Novelty,
    to_t: i64,
    lookup: Option<&dyn StatsLookup>,
) -> IndexStats {
    assemble_fast_stats_with(
        indexed,
        snapshot,
        novelty,
        to_t,
        lookup,
        NoveltyMerge::default(),
    )
}

/// Merge novelty into `indexed` under an explicit [`NoveltyMerge`] policy.
pub fn assemble_fast_stats_with(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    novelty: &Novelty,
    to_t: i64,
    lookup: Option<&dyn StatsLookup>,
    merge: NoveltyMerge,
) -> IndexStats {
    let mut deltas = NoveltyDeltaResolver::new(indexed, snapshot, novelty, merge);
    let stats = assemble_fast_stats_inner(
        indexed,
        snapshot,
        novelty,
        to_t,
        lookup,
        &mut deltas,
        RestatedAttribution::IntraPass,
        ClassDetail::Full,
    );
    deltas.finish();
    stats
}

/// How much of the class table a merge produces.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ClassDetail {
    /// Per-class property usage and per-graph class tables, as ledger-info,
    /// GraphQL, the Cypher catalog shims and policy read them.
    Full,
    /// Ledger-wide instance counts only. The planner reads nothing more once
    /// novelty is present: its one use of class property usage, the
    /// redundant-`rdf:type` coverage proof, requires an empty window.
    CountsOnly,
}

/// Who attributes a base-present restatement to a class its subject only gains
/// inside the novelty window.
///
/// The base rollup filed that fact under the subject's *base* classes, so it
/// never counted it under the gained one — the reconciled delta of `0` is right
/// for the flat counts and wrong for that class. Exactly one pass may make up
/// the difference or the class-property breakdown doubles it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestatedAttribution {
    /// No class-attributing second pass follows, so
    /// [`assemble_fast_stats_inner`]'s intra-pass `rdf:type` side table is the
    /// only class information there is: it does the attribution itself.
    IntraPass,
    /// [`assemble_full_stats_with`]'s second pass follows and resolves classes
    /// through [`StatsLookup::lookup_subject_classes`], which is authoritative
    /// and independent of where `rdf:type` lands in POST order. Leave it there.
    DeferredToLookup,
}

/// Full (class-attributing) assembly with planner-grade
/// [`NoveltyMerge::Estimate`] semantics.
pub async fn assemble_full_stats(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    overlay: &dyn OverlayProvider,
    novelty: &Novelty,
    to_t: i64,
    lookup: &dyn StatsLookup,
) -> Result<IndexStats, StatsAssemblyError> {
    assemble_full_stats_with(
        indexed,
        snapshot,
        overlay,
        novelty,
        to_t,
        lookup,
        NoveltyMerge::default(),
    )
    .await
}

/// Full (class-attributing) assembly under an explicit [`NoveltyMerge`] policy.
#[allow(clippy::too_many_arguments)]
pub async fn assemble_full_stats_with(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    overlay: &dyn OverlayProvider,
    novelty: &Novelty,
    to_t: i64,
    lookup: &dyn StatsLookup,
    merge: NoveltyMerge,
) -> Result<IndexStats, StatsAssemblyError> {
    let mut deltas = NoveltyDeltaResolver::new(indexed, snapshot, novelty, merge);
    let mut stats = assemble_fast_stats_inner(
        indexed,
        snapshot,
        novelty,
        to_t,
        Some(lookup),
        &mut deltas,
        RestatedAttribution::DeferredToLookup,
        ClassDetail::Full,
    );
    // Second pass over the same POST stream: restarting run tracking replays
    // the same first-flake-per-identity decisions, and the probe's per-(g,s,p)
    // cache is already warm, so reconciliation costs no extra index reads here.
    deltas.restart_walk();
    let mut touched_by_graph: HashMap<GraphId, HashSet<Sid>> = HashMap::new();
    let mut object_refs_by_graph: HashMap<GraphId, HashSet<Sid>> = HashMap::new();
    let mut subject_props: HashMap<(GraphId, Sid), HashMap<Sid, PropertyDelta>> = HashMap::new();
    // Facts the base index already holds, restated inside this window. They move
    // no count, so they belong under a class only if the base rollup could not
    // already have counted them there — see `gained_classes`.
    let mut restated_props: HashMap<(GraphId, Sid), HashMap<Sid, PropertyDelta>> = HashMap::new();
    // `(graph, subject)` → the classes whose membership is new in this window.
    // A base-present fact on such a subject is still attributable under these,
    // because the base rollup attributed it under the subject's *base* classes
    // and the subject did not have this one at index time. Only built when
    // reconciling: the blind delta log resolves nothing to zero, so it would
    // never be read.
    let track_gained = deltas.is_reconciling();
    let mut gained_classes: HashMap<(GraphId, Sid), HashSet<Sid>> = HashMap::new();

    for flake in novelty.iter_flakes(IndexType::Post) {
        // Mirror the delta pass's filter order exactly, so this resolver walks
        // the same subsequence and makes the same per-identity decisions.
        if flake.t > to_t {
            continue;
        }
        let g_id = graph_id_for_flake(snapshot, flake);
        let delta = deltas.delta_in_graph(g_id, flake);
        if !include_in_runtime_stats(flake, to_t) {
            continue;
        }
        if is_rdf_type(&flake.p) {
            if delta == 0 {
                // Membership unchanged from base: no attribution moves, and the
                // subject gains nothing this window's facts must be re-filed
                // under.
                continue;
            }
            touched_by_graph
                .entry(g_id)
                .or_default()
                .insert(flake.s.clone());
            if let FlakeValue::Ref(target_class) = &flake.o {
                touched_by_graph
                    .entry(g_id)
                    .or_default()
                    .insert(target_class.clone());
                if track_gained && delta > 0 {
                    gained_classes
                        .entry((g_id, flake.s.clone()))
                        .or_default()
                        .insert(target_class.clone());
                }
            }
            continue;
        }
        if delta == 0 && !flake.op {
            // Retraction of a fact the base never held: nothing changes, under
            // any class.
            continue;
        }

        if delta == 0 {
            // Base-present and restated. It contributes no datatype/lang/ref
            // churn under the classes the base rollup already filed it under,
            // but the rollup could not have filed it under a class the subject
            // only gains here.
            restated_props
                .entry((g_id, flake.s.clone()))
                .or_default()
                .entry(flake.p.clone())
                .or_default()
                .apply_flake(flake);
            continue;
        }

        touched_by_graph
            .entry(g_id)
            .or_default()
            .insert(flake.s.clone());

        let entry = subject_props
            .entry((g_id, flake.s.clone()))
            .or_default()
            .entry(flake.p.clone())
            .or_default();
        entry.apply_flake(flake);

        if let FlakeValue::Ref(target) = &flake.o {
            object_refs_by_graph
                .entry(g_id)
                .or_default()
                .insert(target.clone());
        }
    }

    deltas.finish();

    // A restated fact on a subject that gained no class is exactly the no-op the
    // reconciliation says it is. Dropping those here keeps the class lookups
    // proportional to the subjects that actually moved: every surviving subject
    // is already in `touched_by_graph`, put there by the type flake that made it
    // gain.
    restated_props.retain(|key, _| gained_classes.contains_key(key));
    for ((g_id, _), props) in &restated_props {
        for delta in props.values() {
            for target in &delta.ref_targets {
                object_refs_by_graph
                    .entry(*g_id)
                    .or_default()
                    .insert(target.clone());
            }
        }
    }

    if subject_props.is_empty() && restated_props.is_empty() {
        return Ok(stats);
    }

    let mut graph_subject_classes: HashMap<(GraphId, Sid), Vec<Sid>> = HashMap::new();
    for (g_id, subjects) in &touched_by_graph {
        let subject_vec: Vec<Sid> = subjects.iter().cloned().collect();
        let resolved = lookup
            .lookup_subject_classes(snapshot, overlay, to_t, *g_id, &subject_vec)
            .await?;
        for (subject, classes) in resolved {
            graph_subject_classes.insert((*g_id, subject), classes);
        }
    }

    for (g_id, objects) in &object_refs_by_graph {
        let object_vec: Vec<Sid> = objects.iter().cloned().collect();
        let resolved = lookup
            .lookup_subject_classes(snapshot, overlay, to_t, *g_id, &object_vec)
            .await?;
        for (subject, classes) in resolved {
            graph_subject_classes.insert((*g_id, subject), classes);
        }
    }

    let graphs = stats.graphs.get_or_insert_with(Vec::new);
    let mut graph_index: FxHashMap<GraphId, usize> = graphs
        .iter()
        .enumerate()
        .map(|(idx, entry)| (entry.g_id, idx))
        .collect();

    // KNOWN DRIFT, pre-existing and not addressed here: a subject whose
    // `rdf:type` lands in this same window is attributed TWICE for its property
    // flakes — once by the first pass, off its intra-pass `graph_subject_classes`
    // side table, and again here off `lookup_subject_classes`. One fact then
    // reports a class-property count of 2, under either merge mode. Closing it
    // means deciding which pass owns class attribution for the two-pass
    // assembly, which is a bigger change than reconciliation; see the residuals
    // list on #1391.
    // The per-graph class tables in the index's statistics store: the
    // first pass filed its class deltas onto the union, and this one does
    // the same.
    let mut store_classes = StoreClasses::of(indexed).map(|mut store| {
        store.union = stats.classes.take();
        store
    });
    let mut class_index = GraphClassIndex::default();
    for (props_by_subject, gained_only) in [(subject_props, false), (restated_props, true)] {
        for ((g_id, subject), props) in props_by_subject {
            let Some(class_sids) = graph_subject_classes.get(&(g_id, subject.clone())) else {
                continue;
            };
            let gained = gained_classes.get(&(g_id, subject.clone()));
            let class_sids = class_sids
                .iter()
                .filter(|class_sid| !gained_only || gained.is_some_and(|g| g.contains(*class_sid)));
            if let Some(union) = store_classes.as_mut().and_then(|s| s.union.as_mut()) {
                for class_sid in class_sids.clone() {
                    let class_entry = class_index.entry(CLASS_UNION_GRAPH, union, class_sid);
                    attribute_properties(class_entry, &props, g_id, &graph_subject_classes);
                }
            }
            if !StoreClasses::per_graph(&store_classes, g_id) {
                continue;
            }
            let graph_entry = get_or_insert_graph_entry(graphs, &mut graph_index, g_id);
            let classes = graph_entry
                .classes
                .get_or_insert_with(SharedList::default)
                .make_mut();
            for class_sid in class_sids {
                let class_entry = class_index.entry(g_id, classes, class_sid);
                attribute_properties(class_entry, &props, g_id, &graph_subject_classes);
            }
        }
    }

    graphs.sort_by_key(|entry| entry.g_id);
    for graph in graphs.iter_mut() {
        if let Some(classes) = &mut graph.classes {
            classes.sort_canonical();
        }
    }

    match store_classes {
        Some(store_classes) => store_classes.finish(&mut stats),
        None => stats.classes = union_per_graph_classes(graphs),
    }
    Ok(stats)
}

/// File one subject's property deltas under one of its classes.
fn attribute_properties(
    class_entry: &mut ClassStatEntry,
    props: &HashMap<Sid, PropertyDelta>,
    g_id: GraphId,
    graph_subject_classes: &HashMap<(GraphId, Sid), Vec<Sid>>,
) {
    for (property_sid, delta) in props {
        let prop_usage = get_or_insert_class_property(class_entry, property_sid);
        merge_datatypes(&mut prop_usage.datatypes, &delta.datatypes);
        merge_langs(&mut prop_usage.langs, &delta.langs);
        for target in &delta.ref_targets {
            if let Some(target_classes) = graph_subject_classes.get(&(g_id, target.clone())) {
                for target_class in target_classes {
                    increment_ref_class(&mut prop_usage.ref_classes, target_class, 1);
                }
            }
        }
    }
}

/// How a merge files class statistics when the index keeps its per-graph
/// class tables in its statistics store rather than with the stats: each
/// class delta goes onto the ledger-wide union, which is the sum of the
/// per-graph tables, and onto a graph's own table only when the caller
/// loaded that graph's base table into the stats it merges into. Every other
/// graph's table comes out unknown, since novelty alone is not its table.
struct StoreClasses {
    /// The base union, `None` when it is unknown.
    union: Option<Vec<ClassStatEntry>>,
    /// The graphs whose base tables the caller loaded.
    loaded: FxHashSet<GraphId>,
}

impl StoreClasses {
    fn of(indexed: &IndexStats) -> Option<Self> {
        indexed.class_placement.detail_in_store().then(|| Self {
            union: indexed.classes.clone(),
            loaded: indexed
                .graphs
                .iter()
                .flatten()
                .filter(|g| g.classes.is_some())
                .map(|g| g.g_id)
                .collect(),
        })
    }

    /// Whether a class delta in `g_id` goes onto its own table.
    fn per_graph(this: &Option<Self>, g_id: GraphId) -> bool {
        this.as_ref().is_none_or(|s| s.loaded.contains(&g_id))
    }

    fn finish(self, stats: &mut IndexStats) {
        stats.classes = self.union.map(|mut union| {
            sort_classes(&mut union);
            union
        });
        for graph in stats.graphs.iter_mut().flatten() {
            if !self.loaded.contains(&graph.g_id) {
                graph.classes = None;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn assemble_fast_stats_inner(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    novelty: &Novelty,
    to_t: i64,
    lookup: Option<&dyn StatsLookup>,
    deltas: &mut NoveltyDeltaResolver<'_>,
    restated: RestatedAttribution,
    class_detail: ClassDetail,
) -> IndexStats {
    // Below the published index `t` the base index already answers the query:
    // novelty only ever holds flakes after it. Note the returned stats are
    // current state *as of the publish*, not as of `to_t` — a caller that reads
    // any of this as a statement about `to_t` (`observed_datatypes` is the one
    // that matters, see `StatsView::property_ref_only`) has to handle the
    // historical case itself.
    if merge_is_identity(indexed, snapshot, novelty, to_t) {
        return indexed.clone();
    }

    let mut property_deltas = build_property_deltas(indexed);

    // Distinct-value / distinct-subject tracking for predicates whose indexed
    // entry carries no ndv — i.e. every predicate on an unindexed (memory-
    // mode) ledger, and brand-new predicates on indexed ones. The planner's
    // bound-object estimate is `count / ndv_values`; with ndv stuck at 0 a
    // one-value predicate and a unique-key predicate rank identically and
    // lowering order picks the join order (a per-focus sh:sparql uniqueness
    // query went quadratic in the group size exactly this way). Retraction
    // pairs net each entry to zero, so positive entries = live facts.
    // Predicates that already have indexed ndv skip this entirely.
    // These maps are keyed by the ledger's own terms, borrowed from novelty
    // for the length of the pass, and are hashed for every novelty flake:
    // FxHash, which needs no protection from adversarial keys here.
    let indexed_ndv: FxHashSet<(u16, &str)> = indexed
        .properties
        .as_ref()
        .map(|props| {
            props
                .iter()
                .filter(|p| p.ndv_values > 0 || p.ndv_subjects > 0)
                .map(|p| (p.sid.0, p.sid.1.as_str()))
                .collect()
        })
        .unwrap_or_default();
    type NdvAcc<'f> = (
        FxHashMap<(&'f FlakeValue, &'f Sid), i64>,
        FxHashMap<&'f Sid, i64>,
    );
    let mut ndv_acc: FxHashMap<(u16, &str), NdvAcc<'_>> = FxHashMap::default();
    let counts_only = class_detail == ClassDetail::CountsOnly;
    let mut store_classes = (!counts_only).then(|| StoreClasses::of(indexed)).flatten();
    // With per-graph base stats the class table is re-derived by
    // `union_per_graph_classes` after the loop, so this accumulator is unused.
    let classes_from_graphs = indexed.graphs.as_ref().is_some_and(|g| !g.is_empty());
    let track_class_data = !counts_only && !classes_from_graphs && store_classes.is_none();
    let mut class_data = if track_class_data {
        build_class_data(indexed)
    } else {
        HashMap::new()
    };
    let mut class_count_deltas: HashMap<Sid, i64> = HashMap::new();
    let mut graphs = match class_detail {
        ClassDetail::Full => indexed.graphs.clone().unwrap_or_default(),
        ClassDetail::CountsOnly => graphs_without_classes(indexed),
    };
    let mut class_index = GraphClassIndex::default();
    let mut graph_index: FxHashMap<GraphId, usize> = graphs
        .iter()
        .enumerate()
        .map(|(idx, entry)| (entry.g_id, idx))
        .collect();
    let mut flakes_delta: i64 = 0;
    let mut link_deltas: HashMap<Sid, i64> = HashMap::new();
    let mut graph_subject_classes: HashMap<(GraphId, Sid), HashSet<Sid>> = HashMap::new();
    // The subset of `graph_subject_classes` whose membership is new relative to
    // the base index — see [`RestatedAttribution`]. Only built when this pass
    // is the one that will use it, so the planner's blind delta log (where no
    // flake resolves to zero and the question never arises) pays nothing.
    let track_gained = restated == RestatedAttribution::IntraPass && deltas.is_reconciling();
    let mut gained_classes: HashMap<(GraphId, Sid), HashSet<Sid>> = HashMap::new();

    for flake in novelty.iter_flakes(IndexType::Post) {
        if flake.t > to_t {
            continue;
        }

        let g_id = graph_id_for_flake(snapshot, flake);
        let delta = deltas.delta_in_graph(g_id, flake);
        flakes_delta += delta;

        let graph_entry = get_or_insert_graph_entry(&mut graphs, &mut graph_index, g_id);
        graph_entry.flakes = ((graph_entry.flakes as i64) + delta).max(0) as u64;

        if !include_in_runtime_stats(flake, to_t) {
            continue;
        }

        if is_rdf_type(&flake.p) {
            if let FlakeValue::Ref(class_sid) = &flake.o {
                if counts_only {
                    *class_count_deltas.entry(class_sid.clone()).or_insert(0) += delta;
                    continue;
                }
                if track_class_data {
                    let data = class_data.entry(class_sid.clone()).or_default();
                    data.count_delta += delta;
                }
                if let Some(union) = store_classes.as_mut().and_then(|s| s.union.as_mut()) {
                    let class_entry = class_index.entry(CLASS_UNION_GRAPH, union, class_sid);
                    class_entry.count = ((class_entry.count as i64) + delta).max(0) as u64;
                }
                if StoreClasses::per_graph(&store_classes, g_id) {
                    let graph_entry =
                        get_or_insert_graph_entry(&mut graphs, &mut graph_index, g_id);
                    let classes = graph_entry
                        .classes
                        .get_or_insert_with(SharedList::default)
                        .make_mut();
                    let class_entry = class_index.entry(g_id, classes, class_sid);
                    class_entry.count = ((class_entry.count as i64) + delta).max(0) as u64;
                }

                let subject_classes = graph_subject_classes
                    .entry((g_id, flake.s.clone()))
                    .or_default();
                if flake.op {
                    subject_classes.insert(class_sid.clone());
                } else {
                    subject_classes.remove(class_sid);
                }
                if track_gained && delta > 0 {
                    gained_classes
                        .entry((g_id, flake.s.clone()))
                        .or_default()
                        .insert(class_sid.clone());
                } else if track_gained && delta < 0 {
                    if let Some(gained) = gained_classes.get_mut(&(g_id, flake.s.clone())) {
                        gained.remove(class_sid);
                    }
                }
            }
            continue;
        }

        if let FlakeValue::TripleTerm(term) = &flake.o {
            if fluree_db_core::is_rdf_reifies(&flake.p) {
                *link_deltas.entry(term.p.clone()).or_insert(0) += delta;
            }
        }

        let datatype_tag = runtime_datatype_tag(flake);
        let sid_key = (flake.p.namespace_code, &*flake.p.name);
        if !indexed_ndv.contains(&sid_key) {
            let acc = ndv_acc.entry(sid_key).or_default();
            *acc.0.entry((&flake.o, &flake.dt)).or_insert(0) += delta;
            *acc.1.entry(&flake.s).or_insert(0) += delta;
        }
        let property = property_deltas.entry(sid_key).or_default();
        property.count += delta;
        if flake.op {
            property.asserted_datatypes.insert(datatype_tag);
        }
        *property.datatype_deltas.entry(datatype_tag).or_insert(0) += delta;

        if let Some(stats_lookup) = lookup {
            if let Some(p_id) = stats_lookup.runtime_predicate_id_for_sid(&flake.p) {
                let graph_entry = get_or_insert_graph_entry(&mut graphs, &mut graph_index, g_id);
                let prop_entry = get_or_insert_graph_property(graph_entry, p_id);
                // The summary and table describe the index snapshot;
                // novelty's flakes are not netted against them, so the
                // summary no longer holds and the table is only an estimate.
                prop_entry.integers = None;
                if let Some(values) = prop_entry.values.as_mut() {
                    values.exact = false;
                }
                prop_entry.count = ((prop_entry.count as i64) + delta).max(0) as u64;
                prop_entry.last_modified_t = prop_entry.last_modified_t.max(flake.t);
                update_graph_property_datatypes(prop_entry, flake, delta);
            }
        }

        if counts_only {
            continue;
        }
        if let Some(class_sids) = graph_subject_classes.get(&(g_id, flake.s.clone())) {
            let gained = gained_classes.get(&(g_id, flake.s.clone()));
            for class_sid in class_sids {
                // A restatement of a fact the base index already holds moves no
                // count — except under a class the subject only gains in this
                // window, which the base rollup could not have filed it under.
                let class_delta = if delta == 0
                    && flake.op
                    && gained.is_some_and(|gained| gained.contains(class_sid))
                {
                    1
                } else {
                    delta
                };
                if track_class_data {
                    let class = class_data.entry(class_sid.clone()).or_default();
                    let prop = class.properties.entry(flake.p.clone()).or_default();
                    prop.count_delta += class_delta;
                }
                if let Some(union) = store_classes.as_mut().and_then(|s| s.union.as_mut()) {
                    let class_entry = class_index.entry(CLASS_UNION_GRAPH, union, class_sid);
                    let prop_usage = get_or_insert_class_property(class_entry, &flake.p);
                    update_class_property_usage(
                        prop_usage,
                        flake,
                        class_delta,
                        &graph_subject_classes,
                        g_id,
                    );
                }
                if !StoreClasses::per_graph(&store_classes, g_id) {
                    continue;
                }

                let graph_entry = get_or_insert_graph_entry(&mut graphs, &mut graph_index, g_id);
                let classes = graph_entry
                    .classes
                    .get_or_insert_with(SharedList::default)
                    .make_mut();
                let class_entry = class_index.entry(g_id, classes, class_sid);
                let prop_usage = get_or_insert_class_property(class_entry, &flake.p);
                update_class_property_usage(
                    prop_usage,
                    flake,
                    class_delta,
                    &graph_subject_classes,
                    g_id,
                );
            }
        }
    }

    let novelty_ndv: FxHashMap<(u16, &str), (u64, u64)> = ndv_acc
        .into_iter()
        .map(|(sid, (values, subjects))| {
            (
                sid,
                (
                    values.values().filter(|&&c| c > 0).count() as u64,
                    subjects.values().filter(|&&c| c > 0).count() as u64,
                ),
            )
        })
        .collect();

    let mut stats = IndexStats {
        flakes: (indexed.flakes as i64 + flakes_delta).max(0) as u64,
        size: indexed.size + novelty.size as u64,
        properties: finalize_properties(indexed, property_deltas, &novelty_ndv),
        classes: None,
        graphs: None,
        graph_classes: None,
        historical_since_t: indexed.historical_since_t,
        links: finalize_links(indexed, snapshot, link_deltas),
        class_placement: indexed.class_placement,
    };
    if graphs.is_empty() || indexed.graphs_unfilled() {
        // The base's per-graph section is `None` or empty, so this copies
        // nothing; or it is unknown, and novelty alone is not the graphs'.
        stats.graphs = indexed.graphs.clone();
        stats.graph_classes = indexed.graph_classes.clone();
        stats.classes = match class_detail {
            // The union the store keeps, moved by novelty: `StoreClasses::finish`.
            ClassDetail::Full if store_classes.is_some() => None,
            ClassDetail::Full => {
                debug_assert!(
                    track_class_data,
                    "per-graph base stats imply non-empty graphs"
                );
                finalize_classes(indexed, class_data)
            }
            ClassDetail::CountsOnly => counts_only_classes(indexed, class_count_deltas),
        };
    } else {
        graphs.sort_by_key(|entry| entry.g_id);
        for graph in &mut graphs {
            graph.properties.sort_by_p_id();
            if let Some(classes) = &mut graph.classes {
                classes.sort_canonical();
            }
        }
        stats.classes = match class_detail {
            ClassDetail::Full => union_per_graph_classes(&graphs),
            ClassDetail::CountsOnly => counts_only_classes(indexed, class_count_deltas),
        };
        stats.graphs = Some(graphs);
    }
    if let Some(store_classes) = store_classes {
        store_classes.finish(&mut stats);
    }
    stats
}

// ---------------------------------------------------------------------------
// Novelty → base reconciliation (#1391)
// ---------------------------------------------------------------------------

/// Cache key for one base-index probe: the `(graph, subject, predicate)` the
/// scan was bounded to.
type BaseFactKey = (GraphId, Sid, Sid);

/// One currently-asserted base fact under a [`BaseFactKey`]: `(o, dt, m)` —
/// the rest of the identity `NoveltyFactState` keys on.
type BaseFact = (FlakeValue, Sid, Option<FlakeMeta>);

/// Point-lookup oracle for "does the persisted base index already hold this
/// fact?", with a per-`(graph, subject, predicate)` result cache.
///
/// The cache is what makes reconciliation affordable: novelty is walked in
/// POST order, so the same `(s, p)` recurs across objects and across the two
/// passes [`assemble_full_stats_with`] makes, and each distinct pair costs one
/// bounded SPOT scan of the base index (`s` and `p` both bound). Reads go
/// against an *empty* overlay at the indexed `t` — the question is strictly
/// about the base, not about the merged view.
struct BaseIndexProbe<'a> {
    /// Calling surface, for the routing stamp.
    site: &'static str,
    provider: &'a dyn RangeProvider,
    /// The `t` the `indexed` stats describe — the base state to probe.
    ///
    /// This must be the same `t` novelty was flushed to, or a partial flush
    /// could leave a retraction in the window whose matching assert has already
    /// moved into a base this probe reads as of an earlier `t`, charging `0`
    /// where the truth is `-1`. It is, by construction: both production callers
    /// of `Novelty::clear_up_to` (`crates/fluree-db-ledger/src/lib.rs`) pass
    /// `new_snapshot.t` — the cutoff and the snapshot installed alongside it are
    /// the same value — and both refuse a snapshot whose `t` is below the
    /// current index `t`, so it cannot lag.
    indexed_t: i64,
    /// Read base-only: an overlay with nothing in it.
    empty_overlay: Novelty,
    /// `(g_id, s, p)` → the base facts currently asserted for that pair, as
    /// `(o, dt, m)`. Fan-out per `(s, p)` is small in practice.
    cache: HashMap<BaseFactKey, Vec<BaseFact>>,
    /// Base scans issued (one per cache miss) — stamped for observability.
    scans: usize,
    /// Novelty facts found already present in base — the over-count this
    /// reconciliation removes. Stamped so a regression test can prove the
    /// pass actually did something rather than passing vacuously.
    duplicates: usize,
}

impl<'a> BaseIndexProbe<'a> {
    /// Build a probe when `merge` asks for reconciliation AND the snapshot can
    /// answer it cheaply enough. Returns `None` (blind delta log, today's
    /// behavior) otherwise, stamping why.
    fn open(
        indexed: &IndexStats,
        snapshot: &'a LedgerSnapshot,
        novelty: &Novelty,
        merge: NoveltyMerge,
    ) -> Option<BaseIndexProbe<'a>> {
        let NoveltyMerge::Reconciled { site } = merge else {
            return None;
        };
        // Nothing indexed yet ⇒ no base fact can be duplicated; every novelty
        // assertion is genuinely new and the blind delta is already exact.
        if indexed.graphs.is_none() && indexed.properties.is_none() && indexed.classes.is_none() {
            stamp_merge(site, "declined:no_base_index", 0, 0);
            return None;
        }
        let Some(provider) = snapshot.range_provider.as_ref() else {
            stamp_merge(site, "declined:no_range_provider", 0, 0);
            return None;
        };
        if novelty.len() > MAX_RECONCILED_NOVELTY_FLAKES {
            stamp_merge(site, "declined:novelty_too_large", 0, 0);
            return None;
        }
        Some(BaseIndexProbe {
            site,
            provider: provider.as_ref(),
            indexed_t: snapshot.t,
            empty_overlay: Novelty::new(0),
            cache: HashMap::new(),
            scans: 0,
            duplicates: 0,
        })
    }

    /// Is `flake`'s fact identity `(s, p, o, dt, m)` currently asserted in the
    /// base index of graph `g_id`?
    ///
    /// `o` and `dt` are compared with `Ord` because the cached facts are kept
    /// sorted on `(o, dt)` for the binary search below, and that ordering is
    /// the one the index comparators and `NoveltyFactState`'s keys already use.
    ///
    /// `Ord` is not the stricter relation here — on numerics it is the same
    /// one. `FlakeValue`'s `cmp` and its `eq` both route cross-representation
    /// numerics through `numeric_cmp`, so `Long(3)` and `Double(3.0)` compare
    /// `Equal` under either. What keeps them from being one identity is the
    /// `dt` tiebreak applied alongside `o`; drop that and this would suppress a
    /// legitimate assertion whichever relation `o` used.
    ///
    /// `m` is matched with `==` rather than `cmp` because it is not part of the
    /// sort key: the block the search lands on is ordered on `(o, dt)` only, so
    /// `m` filters that block rather than continuing the ordering. (#1727
    /// brings `FlakeMeta`'s `Ord` into agreement with its `Eq`, so the pairing
    /// holds either way.)
    ///
    /// Binary-searching to the matching block and walking only that is what
    /// keeps the work bounded: a `(s, p)` with large base fan-out — an RDF
    /// list, a heavily multi-valued predicate — would otherwise cost
    /// `O(identities x fan-out)` on the surface whose whole point is bounded work.
    fn base_contains(&mut self, g_id: GraphId, flake: &Flake) -> bool {
        let key = (g_id, flake.s.clone(), flake.p.clone());
        if !self.cache.contains_key(&key) {
            self.scans += 1;
            let facts = self.scan_base(g_id, &flake.s, &flake.p);
            self.cache.insert(key.clone(), facts);
        }
        let facts = &self.cache[&key];
        let start = facts.partition_point(|(o, dt, _)| {
            o.cmp(&flake.o).then_with(|| dt.cmp(&flake.dt)) == Ordering::Less
        });
        let hit = facts[start..]
            .iter()
            .take_while(|(o, dt, _)| {
                o.cmp(&flake.o) == Ordering::Equal && dt.cmp(&flake.dt) == Ordering::Equal
            })
            .any(|(_, _, m)| *m == flake.m);
        if hit && flake.op {
            self.duplicates += 1;
        }
        hit
    }

    /// One bounded base scan for `(s, p)`, sorted on `(o, dt)` for
    /// [`Self::base_contains`]'s binary search.
    ///
    /// The sort is defensive rather than necessary — SPOT is
    /// `(s, p, o, dt, t, op, m)`, so with `s` and `p` bound a provider returns
    /// this already ordered — but it costs `O(n log n)` once per `(s, p)` and
    /// removes a silent dependency on provider ordering.
    ///
    /// A provider error (or an absent index order) yields an empty set, which
    /// degrades to today's blind delta for that pair — never to a suppressed
    /// assertion.
    fn scan_base(&self, g_id: GraphId, s: &Sid, p: &Sid) -> Vec<BaseFact> {
        let match_val = RangeMatch::subject_predicate(s.clone(), p.clone());
        let opts = RangeOptions::new().with_to_t(self.indexed_t);
        let query = RangeQuery {
            g_id,
            index: IndexType::Spot,
            test: RangeTest::Eq,
            match_val: &match_val,
            opts: &opts,
            overlay: &self.empty_overlay,
            tracker: None,
        };
        match self.provider.range(&query) {
            Ok(flakes) => {
                let mut facts: Vec<BaseFact> = flakes
                    .into_iter()
                    .filter(|f| f.op)
                    .map(|f| (f.o, f.dt, f.m))
                    .collect();
                facts.sort_by(|(o1, dt1, _), (o2, dt2, _)| o1.cmp(o2).then_with(|| dt1.cmp(dt2)));
                facts
            }
            Err(e) => {
                tracing::debug!(
                    target: STATS_MERGE_TARGET,
                    error = %e,
                    "base-presence probe failed; falling back to the blind novelty delta"
                );
                Vec::new()
            }
        }
    }
}

/// Stamp one reconciliation decision on [`STATS_MERGE_TARGET`], labelled with
/// the calling surface so a routing assertion can name the lane it means.
fn stamp_merge(site: &'static str, outcome: &'static str, scans: usize, duplicates: usize) {
    tracing::debug!(
        target: STATS_MERGE_TARGET,
        site,
        outcome,
        scans,
        duplicates,
        "fast-stats novelty merge outcome",
    );
}

/// Turns the novelty POST stream into per-flake current-state deltas.
///
/// Drive this over a novelty walk in `IndexType::Post` order to get each
/// flake's *current-state* delta instead of a blind `±1`.
///
/// It folds **presence**, not ops. Per fact identity it carries the op that has
/// won lifecycle resolution so far and charges each flake the change in
/// presence it causes; the first flake of an identity costs one base-index
/// probe and charges `op − base_present`. Those deltas telescope, so the sum
/// over an identity is `final_present − base_present` regardless of how many
/// flakes the window holds or what order they arrive in.
///
/// It deliberately does **not** assume kept flakes alternate assert/retract.
/// Novelty's set semantics are one-sided — `Novelty::apply_commit` suppresses
/// redundant *asserts* only — and a same-`t` assert/retract pair (which
/// commits written before the staging fix hold) can land in novelty, so runs
/// like `(retract, retract)` and `(retract, assert, retract, assert)` are
/// reachable. See `delta_in_graph`.
///
/// Any consumer that folds novelty into indexed counts by hand — the stats
/// assemblers here, `apoc.meta.data`'s per-`(class, property)` rollup — should
/// take its deltas from one of these rather than reading `flake.op` directly,
/// or it inherits #1391.
///
/// One caveat for consumers that attribute per class rather than counting flat:
/// a delta of `0` says the fact's presence is unchanged from the base index, not
/// that the base rollup counted it under the class you are about to file it
/// under. The rollup filed each base fact under the classes its subject held AT
/// INDEX TIME, so a class the subject gains inside this window has no base
/// contribution to double, and a restatement is the only thing that can put the
/// fact there. `delta > 0` on the `rdf:type` flake is the signal, and both
/// assemblers here and `meta_data_rows` use it.
///
/// # Ordering contract
///
/// Flakes must arrive grouped by graph, and in `IndexType::Post` order —
/// `(p, o, dt, s, t, op, m)` — within each graph. That is exactly what
/// `Novelty::iter_flakes(IndexType::Post)` yields: `present_graphs()` ascending,
/// each graph's segments k-way merged on the POST comparator. A debug build
/// asserts it. Skipping flakes is fine as long as the filter is by identity
/// component (predicate, subject, graph): a partially consumed run still
/// resolves correctly because same-run flakes stay contiguous.
pub struct NoveltyDeltaResolver<'a> {
    snapshot: &'a LedgerSnapshot,
    probe: Option<BaseIndexProbe<'a>>,
    /// Identity components of the run in progress, `(g_id, p, o, dt, s)`.
    run: Option<(GraphId, Sid, FlakeValue, Sid, Sid)>,
    /// Per-identity lifecycle state for the run in progress: `(m, t, op)`,
    /// where `(t, op)` is the op that has WON resolution so far. Only `m`
    /// varies within a run, so this vec is as long as the value's distinct
    /// language tags / list positions.
    seen: Vec<(Option<FlakeMeta>, i64, bool)>,
}

impl<'a> NoveltyDeltaResolver<'a> {
    /// Open a resolver. Under [`NoveltyMerge::Estimate`], or when the snapshot
    /// carries no base index to probe, or when novelty is larger than
    /// reconciliation's budget, this degrades to the blind `±1` delta log and
    /// stamps why on [`STATS_MERGE_TARGET`].
    pub fn new(
        indexed: &IndexStats,
        snapshot: &'a LedgerSnapshot,
        novelty: &Novelty,
        merge: NoveltyMerge,
    ) -> Self {
        Self {
            snapshot,
            probe: BaseIndexProbe::open(indexed, snapshot, novelty, merge),
            run: None,
            seen: Vec::new(),
        }
    }

    /// Whether this resolver is actually reconciling against the base index.
    pub fn is_reconciling(&self) -> bool {
        self.probe.is_some()
    }

    /// Delta `flake` contributes to current-state counts, resolving its graph
    /// from the snapshot's registry.
    pub fn delta_for(&mut self, flake: &Flake) -> i64 {
        let g_id = graph_id_for_flake(self.snapshot, flake);
        self.delta_in_graph(g_id, flake)
    }

    /// Delta `flake` contributes, for callers that already resolved its graph.
    ///
    /// This is a running fold over *presence*, not over ops. The first flake of
    /// an identity costs one base probe and charges `op − base_present`; each
    /// later flake charges `new_present − old_present`, where the new presence
    /// is whatever lifecycle resolution says it is. The deltas telescope, so
    /// their sum over an identity is exactly `final_present − base_present`
    /// however many flakes the window holds.
    ///
    /// Resolution is the same rule [`crate::Novelty`]'s `fact_state::record`
    /// applies ([`fluree_db_core::same_t::supersedes`]: the highest `t` wins,
    /// and at equal `t` the assert holds), so the fold cannot disagree with
    /// what a read would see, whatever order a run's flakes arrive in. It
    /// deliberately does **not** assume kept flakes alternate assert/retract.
    /// They do not: `Novelty::apply_commit`'s dedup gate suppresses redundant
    /// *asserts* only and never examines a retraction, and `bulk_apply_commits`
    /// replays raw persisted flakes on cold load, which can hold a same-`t`
    /// pair (`same_t_assert_retract_holds_the_assertion` in lib.rs pins that
    /// state as legal).
    ///
    /// POST order puts `m` last, so flakes sharing `(p, o, dt, s)` are
    /// contiguous while distinct `m`s (language tags, list positions) interleave
    /// by `t` within that run — hence per-identity state keyed on `m`. The run
    /// key carries `g_id` too: the same triple can live in two named graphs, and
    /// each has its own base-index state to resolve against.
    pub fn delta_in_graph(&mut self, g_id: GraphId, flake: &Flake) -> i64 {
        let Some(probe) = self.probe.as_mut() else {
            return if flake.op { 1 } else { -1 };
        };
        // Commit-metadata flakes: subject is the commit's own CID digest hex
        // (`commit_flakes.rs`), so it is content-addressed and unique per
        // commit — no base fact can share the identity, and the blind delta is
        // already exact. Probing them anyway would be 7-10 guaranteed cache
        // misses per commit in the window, and `include_in_runtime_stats`
        // discards every one of them from the per-class and per-property counts
        // this reconciliation exists to fix. Skipping is legal under the
        // ordering contract above: the subject namespace is an identity
        // component, so the skipped set is disjoint by identity from the
        // resolved set and no run is left half-consumed.
        if fluree_db_core::commit_subject::is_commit_sid(&flake.s) {
            return if flake.op { 1 } else { -1 };
        }
        // Contiguity is what lets per-identity state live in a per-run vec
        // instead of a map over the whole window: if a run could reopen after
        // closing, an identity's first flake would be charged against base
        // presence twice. Fail loudly in debug rather than silently mis-count
        // if the stream ever stops being non-decreasing within a graph (a
        // segmented-novelty merge regression). Note this checks *contiguity*
        // only — the fold makes no assumption about op order within a run.
        #[cfg(debug_assertions)]
        if let Some((prev_g, p, o, dt, s)) = self.run.as_ref() {
            let ord = p
                .cmp(&flake.p)
                .then_with(|| o.cmp(&flake.o))
                .then_with(|| dt.cmp(&flake.dt))
                .then_with(|| s.cmp(&flake.s));
            debug_assert!(
                *prev_g != g_id || ord != Ordering::Greater,
                "NoveltyDeltaResolver requires a non-decreasing POST stream \
                 within a graph; got {:?}/{:?} after {p:?}/{o:?} in graph {g_id}",
                flake.p,
                flake.o,
            );
        }
        if !self.run.as_ref().is_some_and(|(g, p, o, dt, s)| {
            *g == g_id
                && *p == flake.p
                && o.cmp(&flake.o) == Ordering::Equal
                && *dt == flake.dt
                && *s == flake.s
        }) {
            self.run = Some((
                g_id,
                flake.p.clone(),
                flake.o.clone(),
                flake.dt.clone(),
                flake.s.clone(),
            ));
            self.seen.clear();
        }
        if let Some((_, cur_t, cur_op)) = self.seen.iter_mut().find(|(m, _, _)| *m == flake.m) {
            // Lifecycle resolution, as `NoveltyFactState::record` applies it.
            // A flake that does not win changes no presence and charges zero —
            // that covers a redundant retract repeated at a later `t`.
            if !fluree_db_core::same_t::supersedes((flake.t, flake.op), (*cur_t, *cur_op)) {
                return 0;
            }
            let delta = i64::from(flake.op) - i64::from(*cur_op);
            *cur_t = flake.t;
            *cur_op = flake.op;
            return delta;
        }
        self.seen.push((flake.m.clone(), flake.t, flake.op));
        let base = i64::from(probe.base_contains(g_id, flake));
        i64::from(flake.op) - base
    }

    /// Restart run tracking for a second walk of the same POST stream, keeping
    /// the base-probe cache warm so the second pass reads no extra leaflets.
    ///
    /// `duplicates` resets with it: `base_contains` counts a duplicate on every
    /// call, so without this the two-pass `assemble_full_stats_with` would stamp
    /// 2x. That matters because the regression test's anti-vacuity guard is a
    /// *floor* on `duplicates` — inflating it makes the guard easier to satisfy,
    /// which is the wrong direction for a check whose job is to prove the pass
    /// did real work. `scans` deliberately keeps accumulating: it measures index
    /// reads, and the second pass genuinely issues none.
    pub fn restart_walk(&mut self) {
        self.run = None;
        self.seen.clear();
        if let Some(probe) = self.probe.as_mut() {
            probe.duplicates = 0;
        }
    }

    /// Stamp what this resolver did. Call once per assembly; a resolver that
    /// declined already stamped its reason at construction.
    pub fn finish(&self) {
        if let Some(probe) = self.probe.as_ref() {
            stamp_merge(probe.site, "reconciled", probe.scans, probe.duplicates);
        }
    }
}

#[derive(Debug, Default)]
struct PropertyDelta {
    datatypes: Vec<(u8, u64)>,
    langs: Vec<(String, u64)>,
    ref_targets: Vec<Sid>,
}

impl PropertyDelta {
    fn apply_flake(&mut self, flake: &Flake) {
        let delta = if flake.op { 1 } else { -1 };
        increment_count(&mut self.datatypes, runtime_datatype_tag(flake), delta);
        if let Some(lang) = flake.m.as_ref().and_then(|meta| meta.lang.as_ref()) {
            increment_string_count(&mut self.langs, lang.clone(), delta);
        }
        if let FlakeValue::Ref(target) = &flake.o {
            if flake.op {
                self.ref_targets.push(target.clone());
            }
        }
    }
}

fn include_in_runtime_stats(flake: &Flake, to_t: i64) -> bool {
    if flake.t > to_t {
        return false;
    }
    if fluree_db_core::commit_subject::is_commit_sid(&flake.s) {
        return false;
    }
    if let Some(g) = &flake.g {
        let name = g.name.as_ref();
        if name.contains("txn-meta") {
            return false;
        }
    }
    true
}

fn graph_id_for_flake(snapshot: &LedgerSnapshot, flake: &Flake) -> GraphId {
    let Some(g_sid) = &flake.g else {
        return 0;
    };
    snapshot
        .decode_sid(g_sid)
        .and_then(|iri| snapshot.graph_registry.assigned_graph_id(&iri))
        .unwrap_or(0)
}

/// The base's live-link counts moved by novelty's links. A ledger never
/// indexed starts from none; a base whose counts are unknown stays unknown.
fn finalize_links(
    indexed: &IndexStats,
    snapshot: &LedgerSnapshot,
    deltas: HashMap<Sid, i64>,
) -> Option<Vec<LinkStatEntry>> {
    let base: &[LinkStatEntry] = match &indexed.links {
        Some(links) => links,
        None if snapshot.t == 0 => &[],
        None => return None,
    };
    let mut counts: HashMap<(u16, String), i64> = base
        .iter()
        .map(|l| (l.sid.clone(), l.count as i64))
        .collect();
    for (sid, delta) in deltas {
        *counts
            .entry((sid.namespace_code, sid.name.to_string()))
            .or_insert(0) += delta;
    }
    let mut links: Vec<LinkStatEntry> = counts
        .into_iter()
        .filter(|(_, n)| *n > 0)
        .map(|(sid, n)| LinkStatEntry {
            sid,
            count: n as u64,
        })
        .collect();
    links.sort_by(|a, b| a.sid.cmp(&b.sid));
    Some(links)
}

fn indexed_t(indexed: &IndexStats, snapshot: &LedgerSnapshot) -> i64 {
    if indexed.graphs.is_some()
        || indexed.graphs_unfilled()
        || indexed.properties.is_some()
        || indexed.classes.is_some()
    {
        snapshot.t
    } else {
        0
    }
}

fn get_or_insert_graph_entry<'a>(
    graphs: &'a mut Vec<GraphStatsEntry>,
    graph_index: &mut FxHashMap<GraphId, usize>,
    g_id: GraphId,
) -> &'a mut GraphStatsEntry {
    if let Some(idx) = graph_index.get(&g_id).copied() {
        return &mut graphs[idx];
    }
    let idx = graphs.len();
    graphs.push(GraphStatsEntry {
        g_id,
        flakes: 0,
        size: 0,
        properties: SharedList::default(),
        classes: Some(SharedList::default()),
    });
    graph_index.insert(g_id, idx);
    &mut graphs[idx]
}

fn get_or_insert_graph_property(
    graph_entry: &mut GraphStatsEntry,
    p_id: RuntimePredicateId,
) -> &mut GraphPropertyStatEntry {
    // Copies this graph's table only, if another snapshot shares it.
    let properties = graph_entry.properties.make_mut();
    if let Some(idx) = properties
        .iter()
        .position(|entry| entry.p_id == p_id.as_u32())
    {
        return &mut properties[idx];
    }
    properties.push(GraphPropertyStatEntry {
        p_id: p_id.as_u32(),
        count: 0,
        ndv_values: 0,
        ndv_subjects: 0,
        last_modified_t: 0,
        datatypes: Vec::new(),
        observed_datatypes: Vec::new(),
        historical_datatypes: Vec::new(),
        integers: None,
        values: None,
    });
    properties.last_mut().expect("just inserted")
}

/// Position index over each graph's `GraphStatsEntry::classes`, so class
/// attribution is not a linear scan per novelty flake.
///
/// Positions are valid only while the vectors are append-only. Both passes
/// sort them afterwards, so an index must not outlive its pass.
#[derive(Default)]
struct GraphClassIndex {
    by_graph: HashMap<GraphId, HashMap<Sid, usize>>,
}

impl GraphClassIndex {
    fn entry<'a>(
        &mut self,
        g_id: GraphId,
        classes: &'a mut Vec<ClassStatEntry>,
        class_sid: &Sid,
    ) -> &'a mut ClassStatEntry {
        let positions = self.by_graph.entry(g_id).or_insert_with(|| {
            let mut positions = HashMap::with_capacity(classes.len());
            for (idx, entry) in classes.iter().enumerate() {
                // First occurrence wins, matching the scan this replaces.
                positions.entry(entry.class_sid.clone()).or_insert(idx);
            }
            positions
        });
        let idx = if let Some(&idx) = positions.get(class_sid) {
            idx
        } else {
            classes.push(ClassStatEntry {
                class_sid: class_sid.clone(),
                count: 0,
                properties: Vec::new(),
            });
            positions.insert(class_sid.clone(), classes.len() - 1);
            classes.len() - 1
        };
        &mut classes[idx]
    }
}

fn get_or_insert_class_property<'a>(
    class_entry: &'a mut ClassStatEntry,
    property_sid: &Sid,
) -> &'a mut ClassPropertyUsage {
    if let Some(idx) = class_entry
        .properties
        .iter()
        .position(|entry| entry.property_sid == *property_sid)
    {
        return &mut class_entry.properties[idx];
    }
    class_entry.properties.push(ClassPropertyUsage {
        property_sid: property_sid.clone(),
        datatypes: Vec::new(),
        langs: Vec::new(),
        ref_classes: Vec::new(),
    });
    class_entry.properties.last_mut().expect("just inserted")
}

fn update_graph_property_datatypes(
    prop_entry: &mut GraphPropertyStatEntry,
    flake: &Flake,
    delta: i64,
) {
    let tag = runtime_datatype_tag(flake);
    increment_count(&mut prop_entry.datatypes, tag, delta);
    // The graph-scoped twin of the aggregate lane's `asserted_datatypes`
    // (#1738): the counts above are a blind ±1 delta log, so the *set* a
    // consumer may license a rewrite on is maintained separately — assertions
    // only ever add to it, so no retraction, spurious or not, can take a tag
    // away. `historical_datatypes` is deliberately not touched here: the
    // runtime merge's output is never consulted below the index `t`, and the
    // historical sets are owned by the build pipelines and decoders.
    if flake.op {
        note_observed_tag(&mut prop_entry.observed_datatypes, tag);
    }
}

fn update_class_property_usage(
    prop_usage: &mut ClassPropertyUsage,
    flake: &Flake,
    delta: i64,
    graph_subject_classes: &HashMap<(GraphId, Sid), HashSet<Sid>>,
    g_id: GraphId,
) {
    increment_count(
        &mut prop_usage.datatypes,
        runtime_datatype_tag(flake),
        delta,
    );
    if let Some(lang) = flake.m.as_ref().and_then(|meta| meta.lang.as_ref()) {
        increment_string_count(&mut prop_usage.langs, lang.clone(), delta);
    }
    if let FlakeValue::Ref(target_sid) = &flake.o {
        if let Some(target_classes) = graph_subject_classes.get(&(g_id, target_sid.clone())) {
            for target_class in target_classes {
                increment_ref_class(&mut prop_usage.ref_classes, target_class, delta);
            }
        }
    }
}

fn runtime_datatype_tag(flake: &Flake) -> u8 {
    if matches!(flake.o, FlakeValue::Ref(_)) {
        ValueTypeTag::JSON_LD_ID.as_u8()
    } else {
        ValueTypeTag::from_ns_name(flake.dt.namespace_code, &flake.dt.name).as_u8()
    }
}

/// Insert `tag` into a sorted, deduplicated tag set.
fn note_observed_tag(tags: &mut Vec<u8>, tag: u8) {
    if let Err(idx) = tags.binary_search(&tag) {
        tags.insert(idx, tag);
    }
}

fn increment_count(entries: &mut Vec<(u8, u64)>, tag: u8, delta: i64) {
    if let Some(entry) = entries.iter_mut().find(|entry| entry.0 == tag) {
        entry.1 = ((entry.1 as i64) + delta).max(0) as u64;
    } else if delta > 0 {
        entries.push((tag, delta as u64));
    }
    entries.retain(|entry| entry.1 > 0);
}

fn increment_string_count(entries: &mut Vec<(String, u64)>, key: String, delta: i64) {
    if let Some(entry) = entries.iter_mut().find(|entry| entry.0 == key) {
        entry.1 = ((entry.1 as i64) + delta).max(0) as u64;
    } else if delta > 0 {
        entries.push((key, delta as u64));
    }
    entries.retain(|entry| entry.1 > 0);
}

fn merge_datatypes(target: &mut Vec<(u8, u64)>, source: &[(u8, u64)]) {
    for (tag, count) in source {
        increment_count(target, *tag, *count as i64);
    }
}

fn merge_langs(target: &mut Vec<(String, u64)>, source: &[(String, u64)]) {
    for (lang, count) in source {
        increment_string_count(target, lang.clone(), *count as i64);
    }
}

fn increment_ref_class(entries: &mut Vec<ClassRefCount>, class_sid: &Sid, delta: i64) {
    if let Some(entry) = entries
        .iter_mut()
        .find(|entry| entry.class_sid == *class_sid)
    {
        entry.count = ((entry.count as i64) + delta).max(0) as u64;
    } else if delta > 0 {
        entries.push(ClassRefCount {
            class_sid: class_sid.clone(),
            count: delta as u64,
        });
    }
    entries.retain(|entry| entry.count > 0);
}

/// Everything the novelty walk accumulates per predicate, in one entry.
///
/// The three quantities below are keyed by the same `(namespace_code, name)`
/// pair, so keeping them in three maps cost three key constructions — three
/// heap allocations, when the key owned its name — for every flake in the
/// window. The walk covers the whole novelty window on every stats-cache
/// rebuild (once per overlay epoch), so it is worth keying once. Borrowing the
/// name from the flake (or from the index entry that seeded it) drops that to
/// zero allocations per flake; the owned `String` the wire format wants is
/// built once per distinct predicate in [`finalize_stats`].
#[derive(Debug, Default)]
struct PropertyStatDelta {
    /// Index count, then novelty's ±1 per flake.
    count: i64,
    /// Per-datatype ±1 from novelty, so the aggregate `datatypes` breakdown
    /// tracks novelty rather than the index alone. Estimates only — see
    /// [`merge_property_datatypes`].
    datatype_deltas: HashMap<u8, i64>,
    /// The tags novelty **asserted**. Unioned with the base index's tags this
    /// gives `PropertyStatEntry::observed_datatypes`, which is what the
    /// equijoin-filter fold's node-only soundness guard reads. Assertions only
    /// ever add to it, so no retraction — spurious or not — can take a literal
    /// tag away and make a mixed predicate read as all-ref.
    asserted_datatypes: HashSet<u8>,
}

type PropertyDeltaMap<'a> = FxHashMap<(u16, &'a str), PropertyStatDelta>;

fn build_property_deltas(indexed: &IndexStats) -> PropertyDeltaMap<'_> {
    let mut deltas = PropertyDeltaMap::default();
    if let Some(ref props) = indexed.properties {
        for entry in props {
            deltas.insert(
                (entry.sid.0, entry.sid.1.as_str()),
                PropertyStatDelta {
                    count: entry.count as i64,
                    ..PropertyStatDelta::default()
                },
            );
        }
    }
    deltas
}

#[derive(Debug, Default)]
struct ClassDataMut {
    count_delta: i64,
    properties: HashMap<Sid, PropertyDataMut>,
}

#[derive(Debug, Default)]
struct PropertyDataMut {
    count_delta: i64,
    ref_classes: Vec<ClassRefCount>,
}

fn build_class_data(indexed: &IndexStats) -> HashMap<Sid, ClassDataMut> {
    let mut class_data = HashMap::new();
    if let Some(ref classes) = indexed.classes {
        for entry in classes {
            let mut props = HashMap::new();
            for prop_usage in &entry.properties {
                props.insert(
                    prop_usage.property_sid.clone(),
                    PropertyDataMut {
                        count_delta: 1,
                        ref_classes: prop_usage.ref_classes.clone(),
                    },
                );
            }
            class_data.insert(
                entry.class_sid.clone(),
                ClassDataMut {
                    count_delta: entry.count as i64,
                    properties: props,
                },
            );
        }
    }
    class_data
}

/// Merge index per-datatype counts with novelty deltas, dropping any datatype
/// whose current-state count is zero. Keeps the aggregate `datatypes` breakdown
/// tracking novelty rather than the index alone, for the estimators that sum it.
///
/// These are estimates, and the drop is not reliable: a retraction of a fact the
/// base index never held still charges its `-1`, so a tag can vanish while the
/// data it described is still there. Read [`union_observed_datatypes`] instead
/// of this if you need the *set* of datatypes a property carries.
fn merge_property_datatypes(index: &[(u8, u64)], deltas: &HashMap<u8, i64>) -> Vec<(u8, u64)> {
    let mut merged: HashMap<u8, i64> = index.iter().map(|&(t, c)| (t, c as i64)).collect();
    for (&tag, &d) in deltas {
        *merged.entry(tag).or_insert(0) += d;
    }
    let mut out: Vec<(u8, u64)> = merged
        .into_iter()
        .filter(|&(_, c)| c > 0)
        .map(|(t, c)| (t, c as u64))
        .collect();
    out.sort_by_key(|&(t, _)| t);
    out
}

/// Union the base index's observed datatype tags with the tags novelty
/// ASSERTED, which is the input to `StatsView::property_ref_only`.
///
/// Deliberately not derived from [`merge_property_datatypes`]: that merge is
/// arithmetic over a blind ±1 delta log, so a retraction of a fact the base
/// index never held drives a tag's count to zero and drops it — and a predicate
/// carrying both refs and literals then reads as all-ref, licensing the
/// equijoin-filter fold to rewrite a `FILTER(?x = ?y)` it must not touch
/// (#1721). A union over assertions cannot lose a tag, so the flag it feeds can
/// only ever be conservative: after legitimately deleting every literal under a
/// predicate the fold stays declined until the next index publish reissues the
/// base tag set without it.
fn union_observed_datatypes(base: &[u8], asserted: &HashSet<u8>) -> Vec<u8> {
    let mut tags: Vec<u8> = base.to_vec();
    tags.extend(asserted.iter().copied());
    tags.sort_unstable();
    tags.dedup();
    tags
}

fn finalize_properties(
    indexed: &IndexStats,
    property_deltas: PropertyDeltaMap<'_>,
    novelty_ndv: &FxHashMap<(u16, &str), (u64, u64)>,
) -> Option<Vec<PropertyStatEntry>> {
    if property_deltas.is_empty() {
        indexed.properties.clone()
    } else {
        let indexed_props: HashMap<(u16, &str), &PropertyStatEntry> = indexed
            .properties
            .as_ref()
            .map(|props| {
                props
                    .iter()
                    .map(|p| ((p.sid.0, p.sid.1.as_str()), p))
                    .collect()
            })
            .unwrap_or_default();

        let mut entries: Vec<_> = property_deltas.into_iter().collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let props: Vec<PropertyStatEntry> = entries
            .into_iter()
            .filter(|(_, delta)| delta.count > 0)
            .map(|(sid, delta)| {
                let indexed_entry = indexed_props.get(&sid);
                let datatypes = merge_property_datatypes(
                    indexed_entry.map(|e| e.datatypes.as_slice()).unwrap_or(&[]),
                    &delta.datatype_deltas,
                );
                let observed_datatypes = union_observed_datatypes(
                    indexed_entry
                        .map(|e| e.observed_datatypes.as_slice())
                        .unwrap_or(&[]),
                    &delta.asserted_datatypes,
                );
                // ndv: prefer the indexed figure; fall back to the live-set
                // counts assembled from novelty for predicates the index has
                // no (or zero) ndv for — without this, memory-mode planning
                // saw every bound-object probe as equally unselective.
                let (novelty_values, novelty_subjects) =
                    novelty_ndv.get(&sid).copied().unwrap_or((0, 0));
                PropertyStatEntry {
                    sid: (sid.0, sid.1.to_string()),
                    count: delta.count.max(0) as u64,
                    ndv_values: indexed_entry
                        .map(|e| e.ndv_values)
                        .filter(|&v| v > 0)
                        .unwrap_or(novelty_values),
                    ndv_subjects: indexed_entry
                        .map(|e| e.ndv_subjects)
                        .filter(|&v| v > 0)
                        .unwrap_or(novelty_subjects),
                    last_modified_t: indexed_entry.map(|e| e.last_modified_t).unwrap_or(0),
                    datatypes,
                    observed_datatypes,
                    // Owned by the build pipelines: the runtime merge's output
                    // is never consulted below the index `t`, so the base's
                    // set passes through untouched.
                    historical_datatypes: indexed_entry
                        .map(|e| e.historical_datatypes.clone())
                        .unwrap_or_default(),
                }
            })
            .collect();
        if props.is_empty() {
            None
        } else {
            Some(props)
        }
    }
}

/// Ledger-wide class table from the top-level accumulator. Only reached when
/// the base carries no per-graph stats to union instead.
fn finalize_classes(
    indexed: &IndexStats,
    class_data: HashMap<Sid, ClassDataMut>,
) -> Option<Vec<ClassStatEntry>> {
    if class_data.is_empty() {
        indexed.classes.clone()
    } else {
        let mut entries: Vec<_> = class_data.into_iter().collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let class_entries: Vec<ClassStatEntry> = entries
            .into_iter()
            .filter(|(_, data)| data.count_delta > 0)
            .map(|(class_sid, data)| {
                let mut prop_entries: Vec<_> = data.properties.into_iter().collect();
                prop_entries.sort_by(|a, b| a.0.cmp(&b.0));
                let properties: Vec<ClassPropertyUsage> = prop_entries
                    .into_iter()
                    .filter(|(_, prop)| prop.count_delta > 0)
                    .map(|(property_sid, prop)| ClassPropertyUsage {
                        property_sid,
                        datatypes: Vec::new(),
                        langs: Vec::new(),
                        ref_classes: prop.ref_classes,
                    })
                    .collect();
                ClassStatEntry {
                    class_sid,
                    count: data.count_delta.max(0) as u64,
                    properties,
                }
            })
            .collect();
        if class_entries.is_empty() {
            None
        } else {
            Some(class_entries)
        }
    }
}

/// [`ClassDetail::CountsOnly`] class table: base instance counts plus the
/// window's `rdf:type` deltas, sorted by `class_sid`.
///
/// Touched classes are kept even at zero, as the full merge keeps them, since
/// the planner treats a known-empty class differently from an unknown one.
/// Clamping happens once on the total rather than per graph per flake as in
/// the full merge; the two differ only when a window retracts type assertions
/// that were never made.
fn counts_only_classes(
    indexed: &IndexStats,
    mut deltas: HashMap<Sid, i64>,
) -> Option<Vec<ClassStatEntry>> {
    let base = indexed.classes.as_deref().unwrap_or(&[]);
    let mut classes = Vec::with_capacity(base.len() + deltas.len());
    for entry in base {
        let delta = if deltas.is_empty() {
            0
        } else {
            deltas.remove(&entry.class_sid).unwrap_or(0)
        };
        classes.push(ClassStatEntry {
            class_sid: entry.class_sid.clone(),
            count: (entry.count as i64 + delta).max(0) as u64,
            properties: Vec::new(),
        });
    }
    if !deltas.is_empty() {
        classes.extend(deltas.into_iter().map(|(class_sid, delta)| ClassStatEntry {
            class_sid,
            count: delta.max(0) as u64,
            properties: Vec::new(),
        }));
        classes.sort_by(|a, b| a.class_sid.cmp(&b.class_sid));
    }
    if classes.is_empty() {
        None
    } else {
        Some(classes)
    }
}

/// The base's per-graph stats without their class tables.
fn graphs_without_classes(indexed: &IndexStats) -> Vec<GraphStatsEntry> {
    indexed
        .graphs
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|graph| GraphStatsEntry {
            g_id: graph.g_id,
            flakes: graph.flakes,
            size: graph.size,
            properties: graph.properties.clone(),
            classes: None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Novelty;
    use fluree_db_core::{
        Flake, GraphStatsEntry, PropertyStatEntry, RuntimePredicateId, ValueTypeTag,
    };

    /// Site label for resolver unit tests.
    const TEST_RECONCILE: NoveltyMerge = NoveltyMerge::Reconciled { site: "unit-test" };

    fn sid(ns: u16, name: &str) -> Sid {
        Sid::new(ns, name)
    }

    fn prop_flake(subject: Sid, property: Sid, value: i64, t: i64) -> Flake {
        Flake::new(
            subject,
            property,
            FlakeValue::Long(value),
            Sid::new(
                fluree_vocab::namespaces::XSD,
                fluree_vocab::xsd_names::INTEGER,
            ),
            t,
            true,
            None,
        )
    }

    fn ref_prop_flake(subject: Sid, property: Sid, target: Sid, t: i64) -> Flake {
        Flake::new(
            subject,
            property,
            FlakeValue::Ref(target),
            Sid::new(fluree_vocab::namespaces::JSON_LD, "@id"),
            t,
            true,
            None,
        )
    }

    /// A base index for `ex:p`: five ref objects and exactly one integer
    /// literal, i.e. the mixed ref/literal shape the ref-only guard exists for.
    fn mixed_property_index(p: &Sid) -> IndexStats {
        let datatypes = vec![
            (ValueTypeTag::INTEGER.as_u8(), 1),
            (ValueTypeTag::JSON_LD_ID.as_u8(), 5),
        ];
        IndexStats {
            graph_classes: None,
            flakes: 6,
            size: 60,
            properties: Some(vec![PropertyStatEntry {
                sid: (p.namespace_code, p.name.to_string()),
                count: 6,
                ndv_values: 6,
                ndv_subjects: 6,
                last_modified_t: 1,
                observed_datatypes: PropertyStatEntry::tags_of(&datatypes),
                historical_datatypes: vec![],
                datatypes,
            }]),
            classes: None,
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        }
    }

    /// #1721: novelty is merged into the aggregate datatype breakdown as a blind
    /// ±1 delta log, so a retraction of a fact the base index never held charges
    /// a `-1` against a tag it does not own and can zero it out. The tag set the
    /// ref-only flag reads must survive that: a predicate that carries literals
    /// may not start reading as all-ref because of a delete that removed
    /// nothing.
    #[test]
    fn spurious_retraction_keeps_a_literal_datatype_observed() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let p = sid(10, "p");
        let indexed = mixed_property_index(&p);

        let base_view = fluree_db_core::StatsView::from_db_stats(&indexed);
        assert_eq!(base_view.is_property_ref_only(&p), Some(false), "baseline");

        // ONE retraction of an integer literal the base index never contained:
        // different subject, different value.
        let mut retract = prop_flake(sid(10, "ghost"), p.clone(), 999, 2);
        retract.op = false;
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(vec![retract], 2, &HashMap::new())
            .expect("apply retraction");

        let merged = assemble_fast_stats(&indexed, &snapshot, &novelty, 2, None);
        let entry = merged
            .properties
            .as_ref()
            .expect("properties")
            .iter()
            .find(|e| e.sid == (10, "p".to_string()))
            .expect("ex:p entry");

        // The counts still drift — they are estimates and the fix does not try
        // to reconcile them — but the observed-tag set does not.
        assert_eq!(
            entry.datatypes,
            vec![(ValueTypeTag::JSON_LD_ID.as_u8(), 5)],
            "the count breakdown is expected to drop the zeroed tag"
        );
        assert_eq!(
            entry.observed_datatypes,
            vec![
                ValueTypeTag::INTEGER.as_u8(),
                ValueTypeTag::JSON_LD_ID.as_u8()
            ]
        );

        let view = fluree_db_core::StatsView::from_db_stats(&merged);
        assert_eq!(
            view.is_property_ref_only(&p),
            Some(false),
            "a spurious retraction made a mixed predicate read as ref-only"
        );
    }

    /// The other direction has to keep working: the flag is monotone under
    /// retraction, not frozen. A novelty assertion that introduces a literal
    /// under a previously all-ref predicate must take the ref-only licence away.
    #[test]
    fn novelty_assertion_can_add_a_literal_datatype() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let p = sid(10, "p");
        let datatypes = vec![(ValueTypeTag::JSON_LD_ID.as_u8(), 5)];
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 5,
            size: 50,
            properties: Some(vec![PropertyStatEntry {
                sid: (10, "p".to_string()),
                count: 5,
                ndv_values: 5,
                ndv_subjects: 5,
                last_modified_t: 1,
                observed_datatypes: PropertyStatEntry::tags_of(&datatypes),
                historical_datatypes: vec![],
                datatypes,
            }]),
            classes: None,
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        assert_eq!(
            fluree_db_core::StatsView::from_db_stats(&indexed).is_property_ref_only(&p),
            Some(true),
            "an all-ref base index must still license the fold"
        );

        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![prop_flake(sid(10, "s6"), p.clone(), 42, 2)],
                2,
                &HashMap::new(),
            )
            .expect("apply assertion");

        let merged = assemble_fast_stats(&indexed, &snapshot, &novelty, 2, None);
        assert_eq!(
            fluree_db_core::StatsView::from_db_stats(&merged).is_property_ref_only(&p),
            Some(false),
            "a novelty literal must revoke the ref-only licence"
        );
    }

    /// A predicate that novelty introduces outright, with only ref objects,
    /// still qualifies — the fix must not cost the optimization on ledgers with
    /// no published index at all.
    #[test]
    fn novelty_only_ref_predicate_is_ref_only() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let p = sid(10, "knows");
        let indexed = IndexStats::default();

        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![ref_prop_flake(sid(10, "s1"), p.clone(), sid(10, "s2"), 2)],
                2,
                &HashMap::new(),
            )
            .expect("apply assertion");

        let merged = assemble_fast_stats(&indexed, &snapshot, &novelty, 2, None);
        assert_eq!(
            fluree_db_core::StatsView::from_db_stats(&merged).is_property_ref_only(&p),
            Some(true)
        );
    }

    fn type_flake(subject: Sid, class_sid: Sid, t: i64) -> Flake {
        Flake::new(
            subject,
            Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_TYPE,
            ),
            FlakeValue::Ref(class_sid),
            Sid::new(fluree_vocab::namespaces::JSON_LD, "@id"),
            t,
            true,
            None,
        )
    }

    struct StubLookup {
        p_ids: HashMap<Sid, RuntimePredicateId>,
        classes: HashMap<Sid, Vec<Sid>>,
    }

    #[async_trait]
    impl StatsLookup for StubLookup {
        fn runtime_predicate_id_for_sid(&self, sid: &Sid) -> Option<RuntimePredicateId> {
            self.p_ids.get(sid).copied()
        }

        async fn lookup_subject_classes(
            &self,
            _snapshot: &LedgerSnapshot,
            _overlay: &dyn OverlayProvider,
            _to_t: i64,
            _g_id: GraphId,
            subjects: &[Sid],
        ) -> Result<HashMap<Sid, Vec<Sid>>, StatsAssemblyError> {
            Ok(subjects
                .iter()
                .filter_map(|subject| {
                    self.classes
                        .get(subject)
                        .cloned()
                        .map(|classes| (subject.clone(), classes))
                })
                .collect())
        }
    }

    /// Regression for the segmented-novelty top hazard: fast-stats reads the
    /// POST index as a +1/-1 delta log AND builds an order-dependent
    /// `graph_subject_classes` side table (rdf:type assert/retract per subject)
    /// that it reads mid-pass to attribute properties. The k-way merge over
    /// multiple segments must feed that consumer in the SAME comparator order as
    /// a single segment — so the same flakes split per-commit (many segments) vs
    /// bulk-loaded (one segment) must yield identical stats, including a class
    /// asserted in one segment and retracted in a later one.
    #[test]
    fn fast_stats_match_across_segment_boundaries() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 0,
            size: 0,
            properties: None,
            classes: None,
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        let alice = sid(10, "alice");
        let bob = sid(10, "bob");
        let person = sid(10, "Person");
        let name = sid(10, "name");
        let mut retract_alice_type = type_flake(alice.clone(), person.clone(), 3);
        retract_alice_type.op = false;
        let commits = vec![
            (
                vec![
                    type_flake(alice.clone(), person.clone(), 1),
                    prop_flake(alice.clone(), name.clone(), 1, 1),
                ],
                1i64,
            ),
            (
                vec![
                    type_flake(bob.clone(), person.clone(), 2),
                    prop_flake(bob.clone(), name.clone(), 2, 2),
                ],
                2,
            ),
            (vec![retract_alice_type], 3),
        ];

        // Per-commit application => three segments.
        let mut seg_nov = Novelty::new(0);
        for (flakes, t) in &commits {
            seg_nov
                .apply_commit(flakes.clone(), *t, &HashMap::new())
                .unwrap();
        }
        // Bulk application => one consolidated segment.
        let mut bulk_nov = Novelty::new(0);
        bulk_nov
            .bulk_apply_commits(commits.clone(), &HashMap::new())
            .unwrap();

        let a = assemble_fast_stats(&indexed, &snapshot, &seg_nov, 3, None);
        let b = assemble_fast_stats(&indexed, &snapshot, &bulk_nov, 3, None);

        let class_count = |s: &IndexStats, class: &Sid| {
            s.classes
                .as_ref()
                .and_then(|cs| cs.iter().find(|c| &c.class_sid == class))
                .map_or(0, |c| c.count)
        };
        let prop_count = |s: &IndexStats| {
            s.properties
                .as_ref()
                .and_then(|ps| ps.iter().find(|p| p.sid == (10, "name".to_string())))
                .map_or(0, |p| p.count)
        };

        assert_eq!(a.flakes, b.flakes, "flake delta differs across layouts");
        assert_eq!(a.flakes, 3, "4 asserts - 1 retract");
        assert_eq!(
            class_count(&a, &person),
            class_count(&b, &person),
            "Person count differs across segment layout"
        );
        assert_eq!(
            class_count(&a, &person),
            1,
            "alice un-typed (later segment), bob remains => 1 Person"
        );
        assert_eq!(prop_count(&a), prop_count(&b), "name count differs");
        assert_eq!(prop_count(&a), 2, "two name assertions survive");
    }

    #[test]
    fn fast_stats_updates_graph_datatypes() {
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 1,
            size: 10,
            properties: Some(vec![PropertyStatEntry {
                sid: (10, "name".to_string()),
                count: 1,
                ndv_values: 0,
                ndv_subjects: 0,
                last_modified_t: 1,
                datatypes: vec![],
                observed_datatypes: vec![],
                historical_datatypes: vec![],
            }]),
            classes: None,
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 1,
                size: 10,
                properties: vec![].into(),
                classes: Some(vec![].into()),
            }]),
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let mut novelty = Novelty::new(1);
        let subject = sid(10, "alice");
        let property = sid(10, "name");
        novelty
            .apply_commit(
                vec![
                    type_flake(subject.clone(), sid(10, "Person"), 2),
                    prop_flake(subject, property.clone(), 42, 2),
                ],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(property, RuntimePredicateId::from_u32(7))]),
            classes: HashMap::new(),
        };

        let stats = assemble_fast_stats(&indexed, &snapshot, &novelty, 2, Some(&lookup));
        let graph_prop = stats
            .graphs
            .as_ref()
            .and_then(|graphs| graphs[0].properties.iter().find(|entry| entry.p_id == 7))
            .expect("graph property stats");
        assert_eq!(graph_prop.count, 1);
        assert_eq!(
            graph_prop.datatypes,
            vec![(ValueTypeTag::INTEGER.as_u8(), 1)]
        );
    }

    #[tokio::test]
    async fn full_stats_recovers_class_property_from_lookup() {
        let person = sid(10, "Person");
        let property = sid(10, "name");
        let subject = sid(10, "alice");
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 0,
            size: 0,
            properties: None,
            classes: Some(vec![ClassStatEntry {
                class_sid: person.clone(),
                count: 1,
                properties: Vec::new(),
            }]),
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 0,
                size: 0,
                properties: vec![].into(),
                classes: Some(
                    vec![ClassStatEntry {
                        class_sid: person.clone(),
                        count: 1,
                        properties: Vec::new(),
                    }]
                    .into(),
                ),
            }]),
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![prop_flake(subject.clone(), property.clone(), 42, 2)],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(property.clone(), RuntimePredicateId::from_u32(7))]),
            classes: HashMap::from([(subject, vec![person.clone()])]),
        };

        let stats = assemble_full_stats(&indexed, &snapshot, &novelty, &novelty, 2, &lookup)
            .await
            .expect("full stats");
        let class_entry = stats
            .graphs
            .as_ref()
            .and_then(|graphs| graphs[0].classes.as_ref())
            .and_then(|classes| classes.iter().find(|entry| entry.class_sid == person))
            .expect("class entry");
        assert_eq!(class_entry.count, 1);
        assert!(
            class_entry
                .properties
                .iter()
                .any(|usage| usage.property_sid == property),
            "full lookup should recover property attribution from base class membership"
        );
    }

    // -----------------------------------------------------------------------
    // #1391: novelty asserts reconciled against the base index
    // -----------------------------------------------------------------------

    /// A stand-in base index holding a fixed set of currently-asserted facts
    /// **in graph 0**, so the reconciliation fold can be driven without a real
    /// store (and so a probe against any other graph correctly finds nothing).
    struct StubBase {
        facts: Vec<Flake>,
        /// Scans issued — pins that the `(g, s, p)` cache actually caches.
        scans: std::sync::atomic::AtomicUsize,
    }

    impl fluree_db_core::RangeProvider for StubBase {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn range(
            &self,
            query: &fluree_db_core::range_provider::RangeQuery<'_>,
        ) -> std::io::Result<Vec<Flake>> {
            self.scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if query.g_id != 0 {
                return Ok(Vec::new());
            }
            let m = query.match_val;
            Ok(self
                .facts
                .iter()
                .filter(|f| {
                    m.s.as_ref().is_none_or(|s| *s == f.s) && m.p.as_ref().is_none_or(|p| *p == f.p)
                })
                .cloned()
                .collect())
        }
    }

    fn string_flake(s: &Sid, p: &Sid, value: &str, t: i64, op: bool, lang: Option<&str>) -> Flake {
        Flake::new(
            s.clone(),
            p.clone(),
            FlakeValue::String(value.to_string()),
            Sid::new(fluree_vocab::namespaces::XSD, "string"),
            t,
            op,
            lang.map(fluree_db_core::FlakeMeta::with_lang),
        )
    }

    /// Non-empty indexed stats + a stub base index, so `BaseIndexProbe::open`
    /// takes the reconciling path.
    fn reconciling_snapshot(
        base: Vec<Flake>,
    ) -> (LedgerSnapshot, IndexStats, std::sync::Arc<StubBase>) {
        let provider = std::sync::Arc::new(StubBase {
            facts: base,
            scans: std::sync::atomic::AtomicUsize::new(0),
        });
        let snapshot = LedgerSnapshot::genesis("test:main").with_range_provider(
            provider.clone() as std::sync::Arc<dyn fluree_db_core::RangeProvider>
        );
        let indexed = IndexStats {
            graph_classes: None,
            historical_since_t: None,
            flakes: 1,
            size: 0,
            properties: Some(Vec::new()),
            classes: None,
            graphs: None,
            links: None,
            class_placement: Default::default(),
        };
        (snapshot, indexed, provider)
    }

    /// Deltas the resolver assigns to a POST-ordered novelty walk.
    fn deltas_over(base: Vec<Flake>, novelty_flakes: Vec<Flake>) -> (Vec<i64>, usize) {
        let (snapshot, indexed, provider) = reconciling_snapshot(base);
        let mut novelty = Novelty::new(0);
        // One commit per t so `apply_commit`'s set-semantics dedup sees the
        // same sequence a real ledger would.
        let mut by_t: Vec<(i64, Vec<Flake>)> = Vec::new();
        for f in novelty_flakes {
            match by_t.iter_mut().find(|(t, _)| *t == f.t) {
                Some((_, batch)) => batch.push(f),
                None => by_t.push((f.t, vec![f])),
            }
        }
        by_t.sort_by_key(|(t, _)| *t);
        for (t, batch) in by_t {
            novelty.apply_commit(batch, t, &HashMap::new()).unwrap();
        }
        let mut resolver = NoveltyDeltaResolver::new(&indexed, &snapshot, &novelty, TEST_RECONCILE);
        assert!(
            resolver.is_reconciling(),
            "fixture must take the reconciling path, or the assertions are vacuous"
        );
        let deltas: Vec<i64> = novelty
            .iter_flakes(IndexType::Post)
            .map(|f| resolver.delta_for(f))
            .collect();
        (
            deltas,
            provider.scans.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    #[test]
    fn reconcile_charges_zero_for_a_reassert_already_in_base() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![string_flake(&s, &p, "a", 1, true, None)];
        // Identical fact re-asserted after it was indexed: novelty's own
        // set-semantics dedup can't see the base, so the flake is kept.
        let (deltas, _) = deltas_over(base, vec![string_flake(&s, &p, "a", 2, true, None)]);
        assert_eq!(deltas, vec![0], "an idempotent re-assert adds nothing");
    }

    #[test]
    fn reconcile_keeps_a_genuinely_new_assert() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![string_flake(&s, &p, "a", 1, true, None)];
        let (deltas, _) = deltas_over(base, vec![string_flake(&s, &p, "b", 2, true, None)]);
        assert_eq!(deltas, vec![1], "a new value on an indexed subject counts");
    }

    #[test]
    fn reconcile_keeps_a_retraction_of_an_indexed_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![string_flake(&s, &p, "a", 1, true, None)];
        let (deltas, _) = deltas_over(base, vec![string_flake(&s, &p, "a", 2, false, None)]);
        assert_eq!(deltas, vec![-1], "retracting an indexed fact removes it");
    }

    #[test]
    fn reconcile_charges_zero_for_a_retraction_of_an_absent_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // The mirror image of the over-count: novelty accepts every
        // retraction, so a DELETE that matched nothing used to drive counts
        // BELOW the truth.
        let (deltas, _) = deltas_over(
            Vec::new(),
            vec![string_flake(&s, &p, "gone", 2, false, None)],
        );
        assert_eq!(
            deltas,
            vec![0],
            "retracting what was never there is a no-op"
        );
    }

    #[test]
    fn reconcile_folds_a_reassert_retract_pair_over_a_base_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![string_flake(&s, &p, "a", 1, true, None)];
        // Re-assert (duplicate) at t=2 then retract at t=3. Blind arithmetic
        // nets 0; the truth is -1, because base held the fact all along.
        let (deltas, _) = deltas_over(
            base,
            vec![
                string_flake(&s, &p, "a", 2, true, None),
                string_flake(&s, &p, "a", 3, false, None),
            ],
        );
        assert_eq!(deltas, vec![0, -1], "only the retraction moves the count");
        assert_eq!(deltas.iter().sum::<i64>(), -1);
    }

    #[test]
    fn reconcile_folds_a_retract_reassert_pair_over_a_base_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![string_flake(&s, &p, "a", 1, true, None)];
        // Retract then re-assert: the fact is present before and after, so
        // the window nets zero. Only the FIRST flake of the identity is
        // charged against base presence; the re-assert is a true transition.
        let (deltas, _) = deltas_over(
            base,
            vec![
                string_flake(&s, &p, "a", 2, false, None),
                string_flake(&s, &p, "a", 3, true, None),
            ],
        );
        assert_eq!(deltas, vec![-1, 1]);
        assert_eq!(deltas.iter().sum::<i64>(), 0, "net presence unchanged");
    }

    #[test]
    fn reconcile_treats_language_tags_as_distinct_identities() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // Same (s, p, o, dt); only the tag differs. POST sorts `m` LAST, so
        // these interleave inside one run and the resolver must keep them
        // apart — otherwise the `@fr` assert would be charged as a duplicate.
        let base = vec![string_flake(&s, &p, "a", 1, true, Some("en"))];
        let (deltas, _) = deltas_over(
            base,
            vec![
                string_flake(&s, &p, "a", 2, true, Some("en")),
                string_flake(&s, &p, "a", 2, true, Some("fr")),
            ],
        );
        assert_eq!(
            deltas.iter().sum::<i64>(),
            1,
            "the @en re-assert is a duplicate; the @fr assert is new: {deltas:?}"
        );
    }

    #[test]
    fn reconcile_probes_each_subject_predicate_pair_once() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let base = vec![
            string_flake(&s, &p, "a", 1, true, None),
            string_flake(&s, &p, "b", 1, true, None),
        ];
        // Three objects under one (s, p): POST order interleaves them by
        // object, so without the cache this would be three base scans.
        let (deltas, scans) = deltas_over(
            base,
            vec![
                string_flake(&s, &p, "a", 2, true, None),
                string_flake(&s, &p, "b", 2, true, None),
                string_flake(&s, &p, "c", 2, true, None),
            ],
        );
        assert_eq!(deltas.iter().sum::<i64>(), 1, "only `c` is new: {deltas:?}");
        assert_eq!(scans, 1, "one base scan per (graph, subject, predicate)");
    }

    // -- Non-alternating runs (adversarial review of #1699) ----------------
    //
    // Novelty's set semantics are ONE-SIDED: `Novelty::apply_commit`'s gate is
    // `if flake.op && self.fact_state.is_asserted(..)`, which short-circuits so
    // a retraction is never examined and never dropped. Kept flakes therefore
    // do NOT strictly alternate, and the resolver may not assume they do.

    #[test]
    fn reconcile_ignores_a_repeated_retraction_of_an_absent_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // The same no-op DELETE run twice. Both retractions are kept (novelty
        // dedups asserts only), so the run is (retract, retract) — the second
        // is not a state transition and must charge zero.
        let (deltas, _) = deltas_over(
            Vec::new(),
            vec![
                string_flake(&s, &p, "gone", 2, false, None),
                string_flake(&s, &p, "gone", 3, false, None),
            ],
        );
        assert_eq!(deltas, vec![0, 0], "neither retraction removes anything");
    }

    #[test]
    fn reconcile_folds_a_same_t_pair_then_reassert() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // `bulk_apply_commits` (cold load) replays raw persisted flakes, so an
        // assert+retract of one identity at the SAME `t` can both land — see
        // `same_t_assert_retract_holds_the_assertion` in lib.rs. The pair holds
        // the assertion, so the later re-assert is a no-op `apply_commit`
        // dedups, and the walk sees (retract@1, assert@1).
        let (deltas, _) = deltas_over(
            Vec::new(),
            vec![
                string_flake(&s, &p, "a", 1, true, None),
                string_flake(&s, &p, "a", 1, false, None),
                string_flake(&s, &p, "a", 2, true, None),
            ],
        );
        assert_eq!(
            deltas.iter().sum::<i64>(),
            1,
            "the fact ends up asserted exactly once: {deltas:?}"
        );
    }

    #[test]
    fn reconcile_folds_two_consecutive_same_t_pairs() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // Two same-`t` assert/retract pairs back to back. The first pair leaves
        // the fact present (the assert holds); the second pair's assert is
        // kept because its own commit retracts it, so both of its ops land.
        // The walk sees (retract@1, assert@1, retract@2, assert@2). Resolving
        // presence the way `fact_state::record` does charges each flake its
        // change in presence, and the fact ends present.
        let (deltas, _) = deltas_over(
            Vec::new(),
            vec![
                string_flake(&s, &p, "a", 1, true, None),
                string_flake(&s, &p, "a", 1, false, None),
                string_flake(&s, &p, "a", 2, true, None),
                string_flake(&s, &p, "a", 2, false, None),
            ],
        );
        assert_eq!(
            deltas.iter().sum::<i64>(),
            1,
            "the assert holds at t=2, so the fact is present and was never in base: {deltas:?}"
        );
    }

    #[test]
    fn reconcile_treats_list_positions_as_distinct_identities() {
        let s = sid(10, "alice");
        let p = sid(10, "items");
        // Same (s, p, o, dt) at two `@list` positions. POST sorts `m` last, so
        // these interleave inside one run exactly like language tags do, and
        // `NoveltyFactState`'s FactKey includes `m` — so position 1 must not be
        // charged as a duplicate of the already-indexed position 0.
        let at = |i: i32, t: i64| {
            let mut f = string_flake(&s, &p, "a", t, true, None);
            f.m = Some(fluree_db_core::FlakeMeta {
                i: Some(i),
                list: 0,
                ..Default::default()
            });
            f
        };
        let (deltas, _) = deltas_over(vec![at(0, 1)], vec![at(0, 2), at(1, 2)]);
        assert_eq!(
            deltas.iter().sum::<i64>(),
            1,
            "position 0 duplicates the base fact; position 1 is new: {deltas:?}"
        );
    }

    #[test]
    fn reconcile_folds_a_same_t_pair_then_reassert_over_a_base_fact() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        // Same sequence, but base already holds the fact: it is present before
        // and after, so the window nets zero.
        let base = vec![string_flake(&s, &p, "a", 0, true, None)];
        let (deltas, _) = deltas_over(
            base,
            vec![
                string_flake(&s, &p, "a", 1, true, None),
                string_flake(&s, &p, "a", 1, false, None),
                string_flake(&s, &p, "a", 2, true, None),
            ],
        );
        assert_eq!(
            deltas.iter().sum::<i64>(),
            0,
            "present in base, present at the end: {deltas:?}"
        );
    }

    #[test]
    fn reconcile_resolves_the_same_triple_per_graph() {
        // `iter_flakes` walks graph 0's POST stream, then graph 1's — so the
        // SAME (p, o, dt, s) can reappear after its run closed. The run key
        // carries `g_id` for exactly this: graph 1 has its own base state (here,
        // nothing), so its assertion is new even though graph 0's duplicates.
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let (snapshot, indexed, _) =
            reconciling_snapshot(vec![string_flake(&s, &p, "a", 1, true, None)]);
        let mut novelty = Novelty::new(0);
        novelty
            .apply_commit(
                vec![string_flake(&s, &p, "a", 2, true, None)],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let mut resolver = NoveltyDeltaResolver::new(&indexed, &snapshot, &novelty, TEST_RECONCILE);
        let flake = novelty
            .iter_flakes(IndexType::Post)
            .next()
            .expect("one flake")
            .clone();
        assert_eq!(
            resolver.delta_in_graph(0, &flake),
            0,
            "graph 0 already holds it"
        );
        assert_eq!(
            resolver.delta_in_graph(1, &flake),
            1,
            "graph 1 does not — the run must reopen across the graph boundary"
        );
    }

    #[test]
    fn estimate_lane_keeps_the_blind_delta_log() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let (snapshot, indexed, provider) =
            reconciling_snapshot(vec![string_flake(&s, &p, "a", 1, true, None)]);
        let mut novelty = Novelty::new(0);
        novelty
            .apply_commit(
                vec![string_flake(&s, &p, "a", 2, true, None)],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let mut resolver =
            NoveltyDeltaResolver::new(&indexed, &snapshot, &novelty, NoveltyMerge::Estimate);
        assert!(!resolver.is_reconciling());
        let deltas: Vec<i64> = novelty
            .iter_flakes(IndexType::Post)
            .map(|f| resolver.delta_for(f))
            .collect();
        assert_eq!(deltas, vec![1], "the planner lane stays blind by design");
        assert_eq!(
            provider.scans.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "and reads no leaflets"
        );
    }

    #[test]
    fn reconciled_assembly_matches_current_state_counts() {
        let s = sid(10, "alice");
        let p = sid(10, "name");
        let (snapshot, _, provider) =
            reconciling_snapshot(vec![string_flake(&s, &p, "a", 1, true, None)]);
        let indexed = IndexStats {
            graph_classes: None,
            historical_since_t: None,
            flakes: 1,
            size: 0,
            properties: Some(vec![PropertyStatEntry {
                sid: (10, "name".to_string()),
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
                last_modified_t: 1,
                datatypes: vec![(ValueTypeTag::STRING.as_u8(), 1)],
                observed_datatypes: vec![ValueTypeTag::STRING.as_u8()],
                historical_datatypes: vec![],
            }]),
            classes: None,
            graphs: None,
            links: None,
            class_placement: Default::default(),
        };
        let mut novelty = Novelty::new(0);
        novelty
            .apply_commit(
                vec![string_flake(&s, &p, "a", 2, true, None)],
                2,
                &HashMap::new(),
            )
            .unwrap();

        let name_count = |stats: &IndexStats| {
            stats
                .properties
                .as_ref()
                .and_then(|props| props.iter().find(|e| e.sid == (10, "name".to_string())))
                .map_or(0, |e| e.count)
        };

        let estimate = assemble_fast_stats(&indexed, &snapshot, &novelty, 2, None);
        assert_eq!(name_count(&estimate), 2, "the estimate lane double-counts");
        assert_eq!(estimate.flakes, 2);
        assert_eq!(provider.scans.load(std::sync::atomic::Ordering::Relaxed), 0);

        let reconciled =
            assemble_fast_stats_with(&indexed, &snapshot, &novelty, 2, None, TEST_RECONCILE);
        assert_eq!(name_count(&reconciled), 1, "one fact, asserted twice");
        assert_eq!(reconciled.flakes, 1);
        assert_eq!(
            reconciled.properties.as_ref().unwrap()[0].datatypes,
            vec![(ValueTypeTag::STRING.as_u8(), 1)],
            "the per-datatype breakdown must not double-count either"
        );
    }

    // -- Class attribution on a subject typed inside the window -------------
    //
    // The base-presence probe answers "is this fact in the base index?", but
    // class attribution needs "did the base rollup count this fact under THIS
    // class?". Those diverge exactly when the subject's class membership is new
    // in the window: the fact is base-present, so it charges zero, yet the
    // rollup filed it under the subject's classes AS OF THE INDEX and this one
    // was not among them. The ordinary trigger is a whole-document re-upsert
    // that adds `@type` to documents imported untyped.

    /// Indexed stats for a base holding `alice ex:name "n"` under `classes`.
    fn indexed_with_classes(classes: Option<Vec<ClassStatEntry>>) -> IndexStats {
        IndexStats {
            graph_classes: None,
            historical_since_t: None,
            flakes: 1,
            size: 0,
            properties: Some(vec![PropertyStatEntry {
                sid: (10, "name".to_string()),
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
                last_modified_t: 1,
                datatypes: vec![(ValueTypeTag::STRING.as_u8(), 1)],
                observed_datatypes: vec![ValueTypeTag::STRING.as_u8()],
                historical_datatypes: vec![],
            }]),
            classes: classes.clone(),
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 1,
                size: 0,
                properties: vec![].into(),
                classes: classes.map(Into::into),
            }]),
            links: None,
            class_placement: Default::default(),
        }
    }

    /// One class rolled up with `ex:name` used once by its instances.
    fn class_with_name(class_sid: &Sid, name: &Sid) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: class_sid.clone(),
            count: 1,
            properties: vec![ClassPropertyUsage {
                property_sid: name.clone(),
                datatypes: vec![(ValueTypeTag::STRING.as_u8(), 1)],
                langs: Vec::new(),
                ref_classes: Vec::new(),
            }],
        }
    }

    /// `ex:name`'s per-datatype counts under `class`, on both assembly arms.
    /// Returns `(fast_arm, full_arm)`.
    async fn name_usage_under(
        indexed: &IndexStats,
        snapshot: &LedgerSnapshot,
        novelty: &Novelty,
        lookup: &StubLookup,
        class: &Sid,
        name: &Sid,
        merge: NoveltyMerge,
    ) -> (Vec<(u8, u64)>, Vec<(u8, u64)>) {
        let read = |stats: IndexStats| -> Vec<(u8, u64)> {
            stats
                .graphs
                .as_ref()
                .and_then(|graphs| graphs.iter().find(|g| g.g_id == 0))
                .and_then(|graph| graph.classes.as_ref())
                .and_then(|classes| classes.iter().find(|c| c.class_sid == *class))
                .and_then(|c| c.properties.iter().find(|u| u.property_sid == *name))
                .map(|u| u.datatypes.clone())
                .unwrap_or_default()
        };
        let fast = read(assemble_fast_stats_with(
            indexed,
            snapshot,
            novelty,
            2,
            Some(lookup as &dyn StatsLookup),
            merge,
        ));
        let full = read(
            assemble_full_stats_with(indexed, snapshot, novelty, novelty, 2, lookup, merge)
                .await
                .expect("full stats"),
        );
        (fast, full)
    }

    #[tokio::test]
    async fn reconcile_attributes_a_restatement_under_a_class_gained_in_the_window() {
        let alice = sid(10, "alice");
        let name = sid(10, "name");
        let person = sid(10, "Person");
        // Base holds the name and NO type for alice, so the base rollup has no
        // `Person` at all. Novelty types her and restates the name verbatim.
        let (snapshot, _, _) =
            reconciling_snapshot(vec![string_flake(&alice, &name, "n", 1, true, None)]);
        let indexed = indexed_with_classes(None);
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![
                    type_flake(alice.clone(), person.clone(), 2),
                    string_flake(&alice, &name, "n", 2, true, None),
                ],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(name.clone(), RuntimePredicateId::from_u32(7))]),
            classes: HashMap::from([(alice.clone(), vec![person.clone()])]),
        };

        let (fast, full) = name_usage_under(
            &indexed,
            &snapshot,
            &novelty,
            &lookup,
            &person,
            &name,
            TEST_RECONCILE,
        )
        .await;
        let one = vec![(ValueTypeTag::STRING.as_u8(), 1)];
        // Charging the restatement zero here drops the only contribution
        // `Person ex:name` has — `apoc.meta.data` skips zero-count datatypes,
        // so the row disappears entirely: #1391's own shape, inverted.
        assert_eq!(fast, one, "fast arm lost the newly typed subject's name");
        assert_eq!(full, one, "full arm lost the newly typed subject's name");
    }

    #[tokio::test]
    async fn reconcile_leaves_a_restatement_alone_when_the_class_set_is_unchanged() {
        let alice = sid(10, "alice");
        let name = sid(10, "name");
        let person = sid(10, "Person");
        // Both facts already indexed and both restated: the rollup already
        // counted the name under `Person`, so the window must add nothing.
        let (snapshot, _, _) = reconciling_snapshot(vec![
            string_flake(&alice, &name, "n", 1, true, None),
            type_flake(alice.clone(), person.clone(), 1),
        ]);
        let indexed = indexed_with_classes(Some(vec![class_with_name(&person, &name)]));
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![
                    type_flake(alice.clone(), person.clone(), 2),
                    string_flake(&alice, &name, "n", 2, true, None),
                ],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(name.clone(), RuntimePredicateId::from_u32(7))]),
            classes: HashMap::from([(alice.clone(), vec![person.clone()])]),
        };

        let (fast, full) = name_usage_under(
            &indexed,
            &snapshot,
            &novelty,
            &lookup,
            &person,
            &name,
            TEST_RECONCILE,
        )
        .await;
        let one = vec![(ValueTypeTag::STRING.as_u8(), 1)];
        assert_eq!(fast, one, "a restated type is not a gained one");
        assert_eq!(full, one, "a restated type is not a gained one");
    }

    #[tokio::test]
    async fn reconcile_credits_only_the_gained_class_not_the_ones_base_already_filed() {
        let alice = sid(10, "alice");
        let name = sid(10, "name");
        let employee = sid(10, "Employee");
        let person = sid(10, "Person");
        // alice is an indexed `Employee` with an indexed name; the window adds
        // `Person`. The restated name belongs under `Person` (the rollup could
        // not have filed it there) and NOT again under `Employee` (it did).
        let (snapshot, _, _) = reconciling_snapshot(vec![
            string_flake(&alice, &name, "n", 1, true, None),
            type_flake(alice.clone(), employee.clone(), 1),
        ]);
        let indexed = indexed_with_classes(Some(vec![class_with_name(&employee, &name)]));
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![
                    type_flake(alice.clone(), person.clone(), 2),
                    string_flake(&alice, &name, "n", 2, true, None),
                ],
                2,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(name.clone(), RuntimePredicateId::from_u32(7))]),
            classes: HashMap::from([(alice.clone(), vec![employee.clone(), person.clone()])]),
        };

        let one = vec![(ValueTypeTag::STRING.as_u8(), 1)];
        let (fast_person, full_person) = name_usage_under(
            &indexed,
            &snapshot,
            &novelty,
            &lookup,
            &person,
            &name,
            TEST_RECONCILE,
        )
        .await;
        assert_eq!(fast_person, one, "the gained class needs the restatement");
        assert_eq!(full_person, one, "the gained class needs the restatement");

        let (fast_employee, full_employee) = name_usage_under(
            &indexed,
            &snapshot,
            &novelty,
            &lookup,
            &employee,
            &name,
            TEST_RECONCILE,
        )
        .await;
        assert_eq!(
            fast_employee, one,
            "the base class already counted it — charging it again is the \
             over-count this whole change exists to remove"
        );
        assert_eq!(full_employee, one, "same, on the class-lookup arm");
    }

    // --- planner stats: counts-only class detail ---------------------------

    fn retracted(mut flake: Flake) -> Flake {
        flake.op = false;
        flake
    }

    fn class_entry(class_sid: &Sid, count: u64, props: &[(&Sid, u64)]) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: class_sid.clone(),
            count,
            properties: props
                .iter()
                .map(|(property, flakes)| ClassPropertyUsage {
                    property_sid: (*property).clone(),
                    datatypes: vec![(ValueTypeTag::INTEGER.as_u8(), *flakes)],
                    langs: Vec::new(),
                    ref_classes: Vec::new(),
                })
                .collect(),
        }
    }

    /// Everything the planner reads from merged stats, rendered comparably.
    /// Class tables are reduced to `(class, count)`.
    fn planner_projection(stats: &IndexStats) -> String {
        let classes: Vec<(&Sid, u64)> = stats
            .classes
            .iter()
            .flatten()
            .map(|entry| (&entry.class_sid, entry.count))
            .collect();
        let graphs: Vec<String> = stats
            .graphs
            .iter()
            .flatten()
            .map(|graph| {
                format!(
                    "{}:{}:{}:{:?}",
                    graph.g_id, graph.flakes, graph.size, graph.properties
                )
            })
            .collect();
        format!(
            "flakes={} size={} since={:?}\nproperties={:?}\nclasses={:?}\ngraphs={:?}\nlinks={:?}",
            stats.flakes,
            stats.size,
            stats.historical_since_t,
            stats.properties,
            classes,
            graphs,
            stats.links
        )
    }

    /// The planner merge as the walk computes it, which segment sums replace.
    fn walked_planner_stats(
        indexed: &IndexStats,
        snapshot: &LedgerSnapshot,
        novelty: &Novelty,
        to_t: i64,
        lookup: Option<&dyn StatsLookup>,
    ) -> IndexStats {
        let mut deltas =
            NoveltyDeltaResolver::new(indexed, snapshot, novelty, NoveltyMerge::Estimate);
        let stats = assemble_fast_stats_inner(
            indexed,
            snapshot,
            novelty,
            to_t,
            lookup,
            &mut deltas,
            RestatedAttribution::IntraPass,
            ClassDetail::CountsOnly,
        );
        deltas.finish();
        stats
    }

    /// [`planner_projection`] with each graph property's datatype breakdown
    /// in tag order: the walk lists tags first-seen, the sums sorted.
    fn sorted_planner_projection(stats: &IndexStats) -> String {
        let mut stats = stats.clone();
        for graph in stats.graphs.iter_mut().flatten() {
            for property in graph.properties.make_mut() {
                property.datatypes.sort_unstable();
            }
        }
        planner_projection(&stats)
    }

    /// Several commits over an indexed base: new and base facts asserted and
    /// retracted, a type gained and lost, a predicate the index has no ndv
    /// for, a language-tagged string, commit metadata, and `rdf:reifies`
    /// links made and removed. Every segment sums to what walking every flake
    /// gives.
    #[test]
    fn segment_sums_match_the_walk() {
        let (score, name, fresh, class_a) = (
            sid(10, "score"),
            sid(10, "name"),
            sid(10, "fresh"),
            sid(10, "A"),
        );
        let string_dt = Sid::new(fluree_vocab::namespaces::XSD, "string");
        let lang_dt = Sid::new(fluree_vocab::namespaces::RDF, "langString");
        let name_flake = |s: &str, v: &str, t: i64| {
            Flake::new(
                sid(10, s),
                name.clone(),
                FlakeValue::String(v.into()),
                string_dt.clone(),
                t,
                true,
                None,
            )
        };
        let link = |reifier: &str, p: &str, t: i64, op: bool| {
            let term = fluree_db_core::TripleTermValue {
                s: sid(10, "a1"),
                p: sid(10, p),
                o: FlakeValue::Ref(sid(10, "a2")),
                dt: fluree_db_core::edge::id_datatype_sid(),
                lang: None,
            };
            Flake::new(
                sid(10, reifier),
                fluree_db_core::rdf_reifies_sid().clone(),
                FlakeValue::TripleTerm(Box::new(term)),
                fluree_db_core::triple_term_datatype_sid().clone(),
                t,
                op,
                None,
            )
        };
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 40,
            size: 400,
            properties: Some(vec![
                PropertyStatEntry {
                    sid: (10, "score".into()),
                    count: 20,
                    ndv_values: 10,
                    ndv_subjects: 20,
                    last_modified_t: 1,
                    datatypes: vec![(ValueTypeTag::INTEGER.as_u8(), 20)],
                    observed_datatypes: vec![ValueTypeTag::INTEGER.as_u8()],
                    historical_datatypes: vec![],
                },
                PropertyStatEntry {
                    sid: (10, "name".into()),
                    count: 20,
                    ndv_values: 20,
                    ndv_subjects: 20,
                    last_modified_t: 1,
                    datatypes: vec![(ValueTypeTag::STRING.as_u8(), 20)],
                    observed_datatypes: vec![ValueTypeTag::STRING.as_u8()],
                    historical_datatypes: vec![],
                },
            ]),
            classes: Some(vec![class_entry(&class_a, 20, &[])]),
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 40,
                size: 400,
                properties: vec![GraphPropertyStatEntry {
                    p_id: 7,
                    count: 20,
                    ndv_values: 10,
                    ndv_subjects: 20,
                    last_modified_t: 1,
                    datatypes: vec![(ValueTypeTag::INTEGER.as_u8(), 20)],
                    observed_datatypes: vec![ValueTypeTag::INTEGER.as_u8()],
                    historical_datatypes: vec![],
                    integers: None,
                    values: None,
                }]
                .into(),
                classes: None,
            }]),
            historical_since_t: Some(0),
            links: None,
            class_placement: Default::default(),
        };

        let mut novelty = Novelty::new(1);
        let commits: Vec<Vec<Flake>> = vec![
            vec![
                prop_flake(sid(10, "a1"), score.clone(), 5, 2),
                prop_flake(sid(10, "a2"), score.clone(), 6, 2),
                retracted(prop_flake(sid(10, "b1"), score.clone(), 1, 2)),
                type_flake(sid(10, "n1"), class_a.clone(), 2),
                name_flake("n1", "new one", 2),
                prop_flake(
                    sid(fluree_vocab::namespaces::FLUREE_COMMIT, "c2"),
                    sid(10, "t"),
                    2,
                    2,
                ),
                link("r1", "knows", 2, true),
                link("r2", "knows", 2, true),
            ],
            vec![
                link("r3", "likes", 3, true),
                prop_flake(sid(10, "n1"), fresh.clone(), 1, 3),
                prop_flake(sid(10, "n2"), fresh.clone(), 1, 3),
                prop_flake(sid(10, "n3"), fresh.clone(), 2, 3),
                Flake::new(
                    sid(10, "n2"),
                    name.clone(),
                    FlakeValue::String("bonjour".into()),
                    lang_dt,
                    3,
                    true,
                    Some(FlakeMeta::with_lang("fr")),
                ),
            ],
            vec![
                retracted(type_flake(sid(10, "n1"), class_a.clone(), 4)),
                retracted(prop_flake(sid(10, "n2"), fresh.clone(), 1, 4)),
                retracted(name_flake("b2", "old", 4)),
                prop_flake(sid(10, "a1"), score.clone(), 5, 4),
                link("r2", "knows", 4, false),
            ],
        ];
        for (t, flakes) in (2..).zip(commits) {
            novelty.apply_commit(flakes, t, &HashMap::new()).unwrap();
        }
        let lookup = StubLookup {
            p_ids: HashMap::from([
                (score, RuntimePredicateId::from_u32(7)),
                (name, RuntimePredicateId::from_u32(8)),
                (fresh, RuntimePredicateId::from_u32(9)),
            ]),
            classes: HashMap::new(),
        };
        let snapshot = LedgerSnapshot::genesis("test:main");

        for lookup in [Some(&lookup as &dyn StatsLookup), None] {
            let summed = segment_sums::planner_stats(&indexed, &snapshot, &novelty, 4, lookup)
                .expect("every segment is at or below t=4");
            let walked = walked_planner_stats(&indexed, &snapshot, &novelty, 4, lookup);
            assert_eq!(
                sorted_planner_projection(&summed),
                sorted_planner_projection(&walked)
            );
            // Twice: the second answer is served from the segment cache.
            let again = segment_sums::planner_stats(&indexed, &snapshot, &novelty, 4, lookup)
                .expect("cached");
            assert_eq!(
                sorted_planner_projection(&again),
                sorted_planner_projection(&walked)
            );
        }
        let fresh_entry = segment_sums::planner_stats(&indexed, &snapshot, &novelty, 4, None)
            .and_then(|stats| stats.properties)
            .and_then(|props| props.into_iter().find(|p| p.sid.1 == "fresh"))
            .expect("the window's new predicate");
        assert_eq!(
            (
                fresh_entry.count,
                fresh_entry.ndv_values,
                fresh_entry.ndv_subjects
            ),
            (2, 2, 2),
            "ndv for a predicate the index has none for comes from the window"
        );
        assert!(novelty.has_annotations());
        assert_eq!(
            segment_sums::planner_stats(&indexed, &snapshot, &novelty, 4, None)
                .and_then(|stats| stats.links),
            Some(vec![
                LinkStatEntry {
                    sid: (10, "knows".to_string()),
                    count: 1
                },
                LinkStatEntry {
                    sid: (10, "likes".to_string()),
                    count: 1
                },
            ]),
            "a window holding links is still summed, and its links counted"
        );

        // A segment past `to_t` cannot be summed whole: the walk answers.
        assert!(segment_sums::planner_stats(&indexed, &snapshot, &novelty, 3, None).is_none());
        let historical =
            assemble_planner_stats(&Arc::new(indexed.clone()), &snapshot, &novelty, 3, None);
        let walked = walked_planner_stats(&indexed, &snapshot, &novelty, 3, None);
        assert_eq!(
            sorted_planner_projection(&historical),
            sorted_planner_projection(&walked)
        );
    }

    /// A base with a populated class table and a window that exercises every
    /// class-count transition: a class gaining an instance, one losing an
    /// instance, one losing its last instance, a brand-new class, and a class
    /// asserted and retracted inside the window.
    fn class_transition_fixture() -> (IndexStats, Novelty, StubLookup) {
        let (a, b, c, d, e) = (
            sid(10, "A"),
            sid(10, "B"),
            sid(10, "C"),
            sid(10, "D"),
            sid(10, "E"),
        );
        let score = sid(10, "score");
        let base_classes = vec![
            class_entry(&a, 2, &[(&score, 2)]),
            class_entry(&b, 2, &[(&score, 2)]),
            class_entry(&c, 1, &[(&score, 1)]),
        ];
        let indexed = IndexStats {
            graph_classes: None,
            flakes: 10,
            size: 100,
            properties: Some(vec![PropertyStatEntry {
                sid: (10, "score".to_string()),
                count: 5,
                ndv_values: 5,
                ndv_subjects: 5,
                last_modified_t: 1,
                datatypes: vec![(ValueTypeTag::INTEGER.as_u8(), 5)],
                observed_datatypes: vec![ValueTypeTag::INTEGER.as_u8()],
                historical_datatypes: vec![],
            }]),
            classes: Some(base_classes.clone()),
            graphs: Some(vec![GraphStatsEntry {
                g_id: 0,
                flakes: 10,
                size: 100,
                properties: vec![GraphPropertyStatEntry {
                    p_id: 7,
                    count: 5,
                    ndv_values: 5,
                    ndv_subjects: 5,
                    last_modified_t: 1,
                    datatypes: vec![(ValueTypeTag::INTEGER.as_u8(), 5)],
                    observed_datatypes: vec![ValueTypeTag::INTEGER.as_u8()],
                    historical_datatypes: vec![],
                    integers: None,
                    values: None,
                }]
                .into(),
                classes: Some(base_classes.into()),
            }]),
            historical_since_t: Some(0),
            links: None,
            class_placement: Default::default(),
        };

        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![
                    type_flake(sid(10, "a3"), a.clone(), 2),
                    prop_flake(sid(10, "a3"), score.clone(), 3, 2),
                    retracted(type_flake(sid(10, "b1"), b.clone(), 2)),
                    retracted(type_flake(sid(10, "c1"), c.clone(), 2)),
                    type_flake(sid(10, "d1"), d.clone(), 2),
                    prop_flake(sid(10, "d1"), score.clone(), 4, 2),
                    type_flake(sid(10, "e1"), e.clone(), 2),
                ],
                2,
                &HashMap::new(),
            )
            .unwrap();
        novelty
            .apply_commit(
                vec![retracted(type_flake(sid(10, "e1"), e, 3))],
                3,
                &HashMap::new(),
            )
            .unwrap();
        let lookup = StubLookup {
            p_ids: HashMap::from([(score, RuntimePredicateId::from_u32(7))]),
            classes: HashMap::new(),
        };
        (indexed, novelty, lookup)
    }

    /// With the per-graph class tables in the statistics store, a merge
    /// files class deltas onto the union, which comes out as the inline
    /// merge's; a graph's own table comes out only when its base was loaded.
    #[tokio::test]
    async fn a_merge_over_class_tables_in_the_store_moves_the_union_as_inline() {
        use fluree_db_core::index_stats::ClassPlacement;
        let (inline, novelty, lookup) = class_transition_fixture();
        let mut stored = inline.clone();
        stored.class_placement = ClassPlacement::DetailInStore;
        for graph in stored.graphs.iter_mut().flatten() {
            graph.classes = None;
        }
        let mut loaded = stored.clone();
        let base_table = inline.graphs.as_ref().unwrap()[0].classes.clone().unwrap();
        loaded.put_graph_classes(0, base_table);
        // Per-graph property stats left unread too (an unreadable store at
        // install): the union still moves, and the graphs stay unknown.
        let mut unfilled = stored.clone();
        unfilled.graphs = None;
        unfilled.mark_graphs_in_store();
        let snapshot = LedgerSnapshot::genesis("test:main");
        let fast = |indexed: &IndexStats| {
            assemble_fast_stats(indexed, &snapshot, &novelty, 3, Some(&lookup))
        };
        let full = |indexed: IndexStats| {
            let (snapshot, novelty, lookup) = (&snapshot, &novelty, &lookup);
            async move {
                assemble_full_stats(&indexed, snapshot, novelty, novelty, 3, lookup)
                    .await
                    .unwrap()
            }
        };
        let graph_classes = |stats: &IndexStats| {
            stats.graphs.as_ref().unwrap()[0]
                .classes
                .as_ref()
                .map(|c| c.to_vec())
        };
        for (inline, stored, loaded, unfilled) in [
            (fast(&inline), fast(&stored), fast(&loaded), fast(&unfilled)),
            (
                full(inline.clone()).await,
                full(stored.clone()).await,
                full(loaded.clone()).await,
                full(unfilled.clone()).await,
            ),
        ] {
            assert!(inline.classes.is_some());
            assert_eq!(unfilled.classes, inline.classes);
            assert!(unfilled.graphs_unfilled());
            assert_eq!(stored.classes, inline.classes);
            assert_eq!(
                graph_classes(&stored),
                None,
                "novelty alone is not the table"
            );
            assert_eq!(loaded.classes, inline.classes);
            assert_eq!(graph_classes(&loaded), graph_classes(&inline));
        }
    }

    /// A merge copies only the tables of the graphs its window touches: an
    /// untouched graph keeps the indexed property and class tables.
    #[test]
    fn a_merge_shares_the_tables_of_graphs_its_window_does_not_touch() {
        let (mut indexed, novelty, lookup) = class_transition_fixture();
        let touched = indexed.graphs.as_ref().unwrap()[0].clone();
        indexed.graphs.as_mut().unwrap().push(GraphStatsEntry {
            g_id: 2,
            properties: touched.properties.to_vec().into(),
            classes: touched.classes.as_ref().map(|c| c.to_vec().into()),
            ..touched
        });
        let snapshot = LedgerSnapshot::genesis("test:main");
        let indexed = Arc::new(indexed);
        let full = assemble_fast_stats(&indexed, &snapshot, &novelty, 3, Some(&lookup));
        let planner = assemble_planner_stats(&indexed, &snapshot, &novelty, 3, Some(&lookup));

        let graph = |stats: &IndexStats, g_id| {
            stats
                .graphs
                .iter()
                .flatten()
                .find(|g| g.g_id == g_id)
                .cloned()
                .expect("graph in the stats")
        };
        let (base_touched, base_untouched) = (graph(&indexed, 0), graph(&indexed, 2));
        for (merge, stats) in [("full", &full), ("planner", &*planner)] {
            assert!(
                SharedList::ptr_eq(&base_untouched.properties, &graph(stats, 2).properties),
                "{merge}: the untouched graph's property table is the indexed one"
            );
            assert!(
                !SharedList::ptr_eq(&base_touched.properties, &graph(stats, 0).properties),
                "{merge}: the touched graph's property table is its own"
            );
        }
        assert!(
            SharedList::ptr_eq(
                base_untouched.classes.as_ref().unwrap(),
                graph(&full, 2).classes.as_ref().unwrap()
            ),
            "the untouched graph's class table is the indexed one"
        );
    }

    /// The planner's merge may drop class property usage, but everything the
    /// planner does read must match the full estimate merge exactly —
    /// including classes that net to zero, which the planner reads as
    /// known-empty rather than unknown.
    #[test]
    fn planner_stats_match_full_merge_on_everything_the_planner_reads() {
        let (indexed, novelty, lookup) = class_transition_fixture();
        let snapshot = LedgerSnapshot::genesis("test:main");
        let indexed = Arc::new(indexed);

        let full = assemble_fast_stats(&indexed, &snapshot, &novelty, 3, Some(&lookup));
        let planner = assemble_planner_stats(&indexed, &snapshot, &novelty, 3, Some(&lookup));

        assert_eq!(planner_projection(&planner), planner_projection(&full));

        let counts: Vec<(&str, u64)> = planner
            .classes
            .iter()
            .flatten()
            .map(|entry| (&*entry.class_sid.name, entry.count))
            .collect();
        assert_eq!(
            counts,
            vec![("A", 3), ("B", 1), ("C", 0), ("D", 1), ("E", 0)],
            "fixture must exercise gain, loss, loss-to-zero, new, and net-zero"
        );
        assert!(
            planner
                .classes
                .iter()
                .flatten()
                .all(|entry| entry.properties.is_empty()),
            "planner stats carry no class property usage"
        );
        assert!(
            planner
                .graphs
                .iter()
                .flatten()
                .all(|graph| graph.classes.as_ref().is_none_or(|c| c.is_empty())),
            "planner stats carry no per-graph class entries"
        );
        assert!(
            full.classes
                .iter()
                .flatten()
                .any(|entry| !entry.properties.is_empty()),
            "the full merge must still attribute property usage, or this test \
             compares two degraded outputs"
        );
    }

    /// A base with a top-level class table but no per-graph section. The full
    /// merge still creates per-graph entries for the window's flakes and then
    /// replaces the class table with their union, which knows only the classes
    /// the window touched and counts them from zero. The planner lane applies
    /// the window to the base's own table instead. This pins that divergence
    /// as deliberate: the planner's counts are the correct ones.
    #[test]
    fn planner_stats_keep_base_class_counts_without_per_graph_base_stats() {
        let (mut indexed, novelty, _) = class_transition_fixture();
        indexed.graphs = None;
        let snapshot = LedgerSnapshot::genesis("test:main");
        let indexed = Arc::new(indexed);

        let full = assemble_fast_stats(&indexed, &snapshot, &novelty, 3, None);
        let planner = assemble_planner_stats(&indexed, &snapshot, &novelty, 3, None);

        let counts = |stats: &IndexStats| -> Vec<(String, u64)> {
            stats
                .classes
                .iter()
                .flatten()
                .map(|entry| (entry.class_sid.name.to_string(), entry.count))
                .collect()
        };
        let expect = |pairs: &[(&str, u64)]| -> Vec<(String, u64)> {
            pairs.iter().map(|(n, c)| (n.to_string(), *c)).collect()
        };
        assert_eq!(
            counts(&planner),
            expect(&[("A", 3), ("B", 1), ("C", 0), ("D", 1), ("E", 0)])
        );
        // The full merge is not compared on counts: without a base per-graph
        // section it rebuilds the class table from the window alone. The
        // indexer always writes that section alongside root classes, so only
        // hand-built stats reach this shape.
        assert_eq!(
            format!("{:?}", planner.properties),
            format!("{:?}", full.properties)
        );
    }

    /// An empty window, or a read at or below the published index `t`, must
    /// hand back the caller's stats rather than a copy.
    #[test]
    fn planner_stats_share_the_base_when_the_merge_is_an_identity() {
        let (indexed, novelty, lookup) = class_transition_fixture();
        let indexed = Arc::new(indexed);

        let genesis = LedgerSnapshot::genesis("test:main");
        let empty = Novelty::new(1);
        let shared = assemble_planner_stats(&indexed, &genesis, &empty, 3, Some(&lookup));
        assert!(Arc::ptr_eq(&shared, &indexed), "empty window");

        let mut published = LedgerSnapshot::genesis("test:main");
        published.t = 5;
        let shared = assemble_planner_stats(&indexed, &published, &novelty, 5, Some(&lookup));
        assert!(Arc::ptr_eq(&shared, &indexed), "read at the published t");

        let merged = assemble_planner_stats(&indexed, &genesis, &novelty, 3, Some(&lookup));
        assert!(!Arc::ptr_eq(&merged, &indexed), "a real window must merge");
    }

    /// Novelty's links move the base's live-link counts by inner predicate. A
    /// ledger never indexed counts from none; a base without counts stays
    /// unknown.
    #[test]
    fn novelty_links_move_the_live_link_counts() {
        let knows = sid(10, "knows");
        let likes = sid(10, "likes");
        let link = |reifier: &str, p: &Sid, t: i64, op: bool| {
            let term = fluree_db_core::TripleTermValue {
                s: sid(10, "alice"),
                p: p.clone(),
                o: FlakeValue::Ref(sid(10, "bob")),
                dt: fluree_db_core::edge::id_datatype_sid(),
                lang: None,
            };
            Flake::new(
                sid(10, reifier),
                fluree_db_core::rdf_reifies_sid().clone(),
                FlakeValue::TripleTerm(Box::new(term)),
                fluree_db_core::triple_term_datatype_sid().clone(),
                t,
                op,
                None,
            )
        };
        let mut novelty = Novelty::new(1);
        novelty
            .apply_commit(
                vec![link("r1", &knows, 2, true), link("r2", &likes, 2, true)],
                2,
                &HashMap::new(),
            )
            .expect("links");
        novelty
            .apply_commit(vec![link("r3", &knows, 3, false)], 3, &HashMap::new())
            .expect("retract");

        let mut indexed = mixed_property_index(&sid(10, "p"));
        indexed.links = Some(vec![LinkStatEntry {
            sid: (10, "knows".to_string()),
            count: 5,
        }]);
        let mut snapshot = LedgerSnapshot::genesis("test:main");
        snapshot.t = 1;
        let merged = assemble_fast_stats(&indexed, &snapshot, &novelty, 3, None);
        assert_eq!(
            merged.links,
            Some(vec![
                LinkStatEntry {
                    sid: (10, "knows".to_string()),
                    count: 5
                },
                LinkStatEntry {
                    sid: (10, "likes".to_string()),
                    count: 1
                },
            ])
        );

        indexed.links = None;
        let merged = assemble_fast_stats(&indexed, &snapshot, &novelty, 3, None);
        assert_eq!(merged.links, None, "unknown base counts stay unknown");

        let genesis = LedgerSnapshot::genesis("test:main");
        let merged = assemble_fast_stats(&IndexStats::default(), &genesis, &novelty, 3, None);
        assert_eq!(
            merged.links,
            Some(vec![LinkStatEntry {
                sid: (10, "likes".to_string()),
                count: 1
            }]),
            "a ledger never indexed counts its novelty's links"
        );
    }
}
