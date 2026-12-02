//! Index statistics types.
//!
//! These types describe per-property, per-class, and per-graph statistics
//! collected during indexing. They are used by the query planner for
//! selectivity estimation and by the index root for metadata.

use crate::ids::GraphId;
use crate::integer_summary::IntegerSummary;
use crate::sid::Sid;
use crate::value_counts::ValueTable;
use std::collections::HashMap;
use std::sync::Arc;

/// A graph's property or class table, shared by every snapshot holding it:
/// cloning one bumps a count instead of copying the table, so a snapshot
/// that changes a few graphs leaves the rest shared. Reads go through
/// `Deref`; every change goes through [`Self::make_mut`], which copies the
/// table only while another snapshot still holds it.
pub struct SharedList<T>(Arc<Vec<T>>);

/// Whether `classes` and their nested lists are in canonical order.
fn classes_sorted(classes: &[ClassStatEntry]) -> bool {
    classes.is_sorted_by(|a, b| a.class_sid <= b.class_sid)
        && classes.iter().all(|class| {
            class
                .properties
                .is_sorted_by(|a, b| a.property_sid <= b.property_sid)
                && class.properties.iter().all(|usage| {
                    usage.datatypes.is_sorted_by_key(|d| d.0)
                        && usage.langs.is_sorted_by(|a, b| a.0 <= b.0)
                        && usage
                            .ref_classes
                            .is_sorted_by(|a, b| a.class_sid <= b.class_sid)
                })
        })
}

/// Put `classes` and their nested lists in canonical order.
pub fn sort_classes(classes: &mut [ClassStatEntry]) {
    classes.sort_by(|a, b| a.class_sid.cmp(&b.class_sid));
    for class in classes {
        class
            .properties
            .sort_by(|a, b| a.property_sid.cmp(&b.property_sid));
        for usage in &mut class.properties {
            usage.datatypes.sort_by_key(|d| d.0);
            usage.langs.sort_by(|a, b| a.0.cmp(&b.0));
            usage
                .ref_classes
                .sort_by(|a, b| a.class_sid.cmp(&b.class_sid));
        }
    }
}

impl<T> SharedList<T> {
    /// The table itself, copied only if another snapshot holds it.
    pub fn into_vec(self) -> Vec<T>
    where
        T: Clone,
    {
        Arc::unwrap_or_clone(self.0)
    }

    /// The table to change, copied first if another snapshot holds it.
    pub fn make_mut(&mut self) -> &mut Vec<T>
    where
        T: Clone,
    {
        Arc::make_mut(&mut self.0)
    }

    /// Whether `a` and `b` are one table, not two equal ones.
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        Arc::ptr_eq(&a.0, &b.0)
    }
}

impl SharedList<GraphPropertyStatEntry> {
    /// Sort by `p_id`, copying the table only if it is out of order.
    pub fn sort_by_p_id(&mut self) {
        if !self.is_sorted_by_key(|p| p.p_id) {
            self.make_mut().sort_by_key(|p| p.p_id);
        }
    }
}

impl SharedList<ClassStatEntry> {
    /// Put the table in canonical order, copying it only if it is not.
    pub fn sort_canonical(&mut self) {
        if !classes_sorted(self) {
            sort_classes(self.make_mut());
        }
    }
}

impl<T> Clone for SharedList<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for SharedList<T> {
    fn default() -> Self {
        Self(Arc::new(Vec::new()))
    }
}

impl<T> std::ops::Deref for SharedList<T> {
    type Target = Vec<T>;
    fn deref(&self) -> &Vec<T> {
        &self.0
    }
}

impl<T> From<Vec<T>> for SharedList<T> {
    fn from(v: Vec<T>) -> Self {
        Self(Arc::new(v))
    }
}

impl<T> FromIterator<T> for SharedList<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self(Arc::new(iter.into_iter().collect()))
    }
}

impl<'a, T> IntoIterator for &'a SharedList<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for SharedList<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.as_slice().fmt(f)
    }
}

impl<T: PartialEq> PartialEq for SharedList<T> {
    fn eq(&self, other: &Self) -> bool {
        Self::ptr_eq(self, other) || self.0 == other.0
    }
}

// === Per-Property Statistics ===

/// Per-property statistics entry.
///
/// Contains HLL-derived NDV estimates for a single property.
/// Stored sorted by SID for determinism.
#[derive(Debug, Clone)]
pub struct PropertyStatEntry {
    /// Predicate SID as (namespace_code, name).
    pub sid: (u16, String),
    /// Total number of flakes with this property (including history).
    pub count: u64,
    /// Estimated number of distinct object values (via HLL).
    pub ndv_values: u64,
    /// Estimated number of distinct subjects using this property (via HLL).
    pub ndv_subjects: u64,
    /// Most recent transaction time that modified this property.
    pub last_modified_t: i64,
    /// Per-datatype flake counts for this property (ValueTypeTag.0, count).
    ///
    /// This is the **ledger-wide aggregate** view (across all graphs).
    /// Graph-scoped property stats (authoritative for range narrowing) live under
    /// `IndexStats.graphs[*].properties[*].datatypes`.
    pub datatypes: Vec<(u8, u64)>,
    /// The datatype tags this property carries in **current state as of this
    /// stats snapshot** — re-derived from the exact `datatypes` breakdown at
    /// every index publish and every decode, then unioned at query time with
    /// the tags novelty *asserted*. Sorted and deduplicated. **Monotone under
    /// retraction within the novelty window**: a novelty assertion may add a
    /// tag, a novelty retraction never removes one; the next publish re-derives
    /// the set from current state, which is what lets a tag whose data is
    /// genuinely gone age out.
    ///
    /// This exists because `datatypes` is not monotone even within the window.
    /// On the query path the breakdown is the base index merged with novelty as
    /// a blind ±1 delta log, so a retraction of a fact that was never asserted
    /// charges a `-1` against a tag it does not own and can drive that tag's
    /// count to zero — dropping it from `datatypes` while the data it described
    /// is still there. Anything that reads `datatypes` as a *set* ("does this
    /// property carry literals?") rather than as counts must read this field
    /// instead. The counts stay in `datatypes`, unclamped, for the estimators
    /// that sum them.
    ///
    /// Because each publish re-derives it, this field says nothing about a `t`
    /// below the published index: a read there must consult
    /// [`Self::historical_datatypes`] (gated by
    /// [`IndexStats::historical_since_t`]) instead.
    ///
    /// Empty means "unknown", not "no datatypes": consumers must fail closed.
    pub observed_datatypes: Vec<u8>,
    /// The datatype tags this property has carried at **any** `t` in
    /// `[IndexStats::historical_since_t, index_t]`, sorted and deduplicated.
    /// **Monotone across publishes**: each index build unions the prior
    /// persisted set with every tag it observes, so unlike
    /// [`Self::observed_datatypes`] a publish never resets it. Persisted on the
    /// stats wire (the historical tail section); empty on blobs that predate it.
    ///
    /// This is the sound licence for time travel: for any read at
    /// `t >= historical_since_t`, this set contains every tag visible at that
    /// `t`, so a consumer that treats it as an over-approximation (extra tags
    /// only *decline* an optimization) may use it below the published index `t`
    /// where `observed_datatypes` is a fact about the wrong graph. Below
    /// `historical_since_t` — or when the boundary is absent — there is no
    /// licence and consumers must fall back to "unknown".
    ///
    /// Empty means "unknown", not "no datatypes": consumers must fail closed.
    pub historical_datatypes: Vec<u8>,
}

impl PropertyStatEntry {
    /// The distinct datatype tags of an exact breakdown, sorted — the value for
    /// [`Self::observed_datatypes`] on every path whose `datatypes` counts are
    /// exact (the base index and its decoders). Only the novelty merge, which
    /// arithmetically applies deltas it cannot reconcile against the base, has
    /// to derive the tag set some other way.
    pub fn tags_of(datatypes: &[(u8, u64)]) -> Vec<u8> {
        let mut tags: Vec<u8> = datatypes.iter().map(|&(tag, _)| tag).collect();
        tags.sort_unstable();
        tags.dedup();
        tags
    }

    /// Union two tag sets into a sorted, deduplicated one.
    pub fn union_tags(a: &[u8], b: &[u8]) -> Vec<u8> {
        let mut tags: Vec<u8> = Vec::with_capacity(a.len() + b.len());
        tags.extend_from_slice(a);
        tags.extend_from_slice(b);
        tags.sort_unstable();
        tags.dedup();
        tags
    }
}

// === Reification Link Statistics ===

/// Live `rdf:reifies` links whose triple term has one inner predicate,
/// ledger-wide. A predicate's handle interval holds its terms, not its live
/// links: one term can have many reifiers, and a term outlives its retracted
/// links, so the planner reads this count instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkStatEntry {
    /// The inner predicate's SID as (namespace_code, name).
    pub sid: (u16, String),
    /// Live links.
    pub count: u64,
}

// === Index Statistics ===

/// Index statistics (fast estimates).
///
/// Maintained incrementally during indexing/refresh. Must not require walking
/// the full index tree.
///
/// - `flakes`: total flakes in the index (including history; after dedup)
/// - `size`: estimated total bytes of flakes (speed over accuracy)
/// - `properties`: per-property HLL statistics (optional)
/// - `classes`: per-class property usage statistics (optional)
/// - `graphs`: per-graph ID-based statistics (authoritative)
#[derive(Debug, Clone, Default)]
pub struct IndexStats {
    /// Total number of flakes in the index (including history; after dedup).
    pub flakes: u64,
    /// Estimated total bytes of flakes in the index (not storage bytes of index nodes).
    pub size: u64,
    /// DEPRECATED: Sid-keyed aggregate view, kept for backward compatibility with
    /// StatsView, current_stats(), and the query planner. Derived from `graphs`
    /// when both are present. Will be removed once all consumers migrate to
    /// ID-based lookups via `graphs`.
    pub properties: Option<Vec<PropertyStatEntry>>,
    /// Per-class property usage statistics (sorted by class SID for determinism).
    /// Tracks which properties are used by instances of each class.
    ///
    /// IMPORTANT: Detailed per-property stats (counts/NDV/datatypes) must live in
    /// `graphs[*].properties` (graph-scoped) and NOT under classes.
    pub classes: Option<Vec<ClassStatEntry>>,
    /// Per-graph statistics keyed by numeric IDs (authoritative, ID-based).
    /// Each entry contains per-property stats including datatype usage.
    /// Sorted by g_id for determinism.
    ///
    /// A root whose statistics store has base segments does not carry these:
    /// the store does, and they are filled from it ([`Self::fill_graphs`])
    /// when the index is attached. A smaller root carries them inline.
    /// `None` means unknown, never "no graphs".
    pub graphs: Option<Vec<GraphStatsEntry>>,
    /// `Some` exactly while the per-graph stats are held in the index's
    /// statistics store and [`Self::graphs`] is not filled from it: each
    /// graph's class table, by `g_id`, which the root keeps beside the store.
    /// Filling `graphs` moves them into its entries. See
    /// [`Self::graphs_unfilled`].
    pub graph_classes: Option<Vec<(GraphId, SharedList<ClassStatEntry>)>>,
    /// The `t` since which the `historical_datatypes` sets (aggregate and
    /// graph-scoped) have been accumulated monotonically across publishes.
    /// `None` means no accumulation exists — an old wire blob, or a build that
    /// had no sound base to accumulate from — and consumers must treat every
    /// historical set as absent.
    ///
    /// Soundness invariant, maintained inductively by the three build
    /// pipelines: for every property P and every `t` in
    /// `[historical_since_t, index_t]`, every datatype tag on a P-flake
    /// visible at `t` is contained in P's `historical_datatypes`.
    ///
    /// - Full rebuild and import replay the entire commit history, observing
    ///   the tag of every record ever written, so they claim `Some(0)`.
    /// - An incremental publish over a base that carries the boundary unions
    ///   the base's persisted sets with every tag in its novelty window: a tag
    ///   visible at `t` in `(base_t, index_t]` was either visible at `base_t`
    ///   (covered by the base sets) or asserted in the window (covered by the
    ///   walk), so the base's boundary carries forward.
    /// - An incremental publish over a base *without* the boundary can still
    ///   adopt: the base's exact current-state tags cover `t = base_t`, and
    ///   the window walk covers `(base_t, index_t]`, so it claims
    ///   `Some(base_t)`. Anything below that adoption boundary stays
    ///   unknown — permanently for that chain, until a full rebuild resets
    ///   the boundary to genesis.
    pub historical_since_t: Option<i64>,
    /// Live `rdf:reifies` links per inner predicate. `None` when the stats
    /// predate the count, which consumers must read as unknown.
    pub links: Option<Vec<LinkStatEntry>>,
    /// Where the per-graph class tables and their ledger-wide union are kept.
    pub class_placement: ClassPlacement,
}

/// The graph id the ledger-wide class union is kept under where per-graph
/// class tables are (a root's class tail, the statistics store): past every
/// real graph id.
pub const CLASS_UNION_GRAPH: GraphId = GraphId::MAX;

/// Where an index keeps its per-graph class tables and their ledger-wide
/// union ([`IndexStats::classes`]). Small tables stay in the index root;
/// once they outgrow it they move to the index's statistics store, and stay
/// there until a full rebuild decides again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ClassPlacement {
    /// Both here: the per-graph tables in [`IndexStats::graphs`] or
    /// [`IndexStats::graph_classes`], the union in [`IndexStats::classes`].
    #[default]
    Inline,
    /// The per-graph tables are in the statistics store, read per graph on
    /// demand, and not here; the union is here.
    DetailInStore,
    /// The per-graph tables and the union are both in the statistics store.
    /// [`IndexStats::classes`] is filled from it when the index is attached,
    /// and unknown until then.
    AllInStore,
}

impl ClassPlacement {
    /// Whether the per-graph class tables are kept in the statistics store.
    pub fn detail_in_store(self) -> bool {
        self != Self::Inline
    }
}

impl IndexStats {
    /// Set `self.size` to `total_commit_size` and proportionally distribute it
    /// across `self.graphs[*].size` based on each graph's flake count.
    ///
    /// The per-graph allocation is an estimate (not exact storage bytes), but
    /// it avoids reporting 0 and stays consistent across the root_assembly,
    /// incremental, and import code paths. The last graph absorbs the
    /// remainder so the sum equals `total_commit_size` exactly.
    ///
    /// No-op for the per-graph distribution if there are no graphs, no flakes,
    /// or `total_commit_size` is zero; `self.size` is still set in all cases.
    pub fn distribute_total_size_by_flakes(&mut self, total_commit_size: u64) {
        self.size = total_commit_size;
        let Some(graphs) = self.graphs.as_mut() else {
            return;
        };
        let total_flakes: u64 = graphs.iter().map(|g| g.flakes).sum();
        if total_flakes == 0 || total_commit_size == 0 {
            return;
        }
        let n = graphs.len();
        let mut assigned: u64 = 0;
        for (i, g) in graphs.iter_mut().enumerate() {
            if i + 1 == n {
                g.size = total_commit_size.saturating_sub(assigned);
            } else {
                let part = ((total_commit_size as u128) * (g.flakes as u128)
                    / (total_flakes as u128)) as u64;
                g.size = part;
                assigned = assigned.saturating_add(part);
            }
        }
    }

    /// Make these stats what decoding a root's encoding of them gives: every
    /// list in the order the encoding holds it, and historical tags as it
    /// keeps them (sorted and unique, and none without a boundary).
    pub fn canonicalize(&mut self) {
        let kept = self.historical_since_t.is_some();
        let tags = |tags: &mut Vec<u8>| {
            tags.sort_unstable();
            tags.dedup();
            if !kept || tags.len() > usize::from(u8::MAX) {
                tags.clear();
            }
        };
        // What `tags` leaves unchanged.
        let tags_canonical = |tags: &[u8]| {
            tags.is_empty()
                || (kept
                    && tags.len() <= usize::from(u8::MAX)
                    && tags.windows(2).all(|w| w[0] < w[1]))
        };
        for p in self.properties.iter_mut().flatten() {
            tags(&mut p.historical_datatypes);
        }
        // A graph's tables may be shared with other snapshots: change only
        // one that is not already canonical, so the rest stay shared.
        if let Some(graphs) = &mut self.graphs {
            graphs.sort_by_key(|g| g.g_id);
            for graph in graphs {
                if !graph.properties.is_sorted_by_key(|p| p.p_id)
                    || !graph
                        .properties
                        .iter()
                        .all(|p| tags_canonical(&p.historical_datatypes))
                {
                    let properties = graph.properties.make_mut();
                    for p in properties.iter_mut() {
                        tags(&mut p.historical_datatypes);
                    }
                    properties.sort_by_key(|p| p.p_id);
                }
                if let Some(classes) = &mut graph.classes {
                    classes.sort_canonical();
                }
            }
        }
        if let Some(held) = &mut self.graph_classes {
            held.sort_by_key(|(g_id, _)| *g_id);
            for (_, classes) in held {
                classes.sort_canonical();
            }
        }
        if let Some(properties) = &mut self.properties {
            properties.sort_by(|a, b| a.sid.cmp(&b.sid));
        }
        if let Some(classes) = &mut self.classes {
            sort_classes(classes);
        }
        if let Some(links) = &mut self.links {
            links.sort_by(|a, b| a.sid.cmp(&b.sid));
        }
    }

    /// The per-graph statistics of `(g_id, p_id)`, by binary search over the
    /// canonical order ([`Self::canonicalize`]: graphs by `g_id`, properties
    /// by `p_id`). `None` when the graphs are unknown or hold no such entry.
    pub fn graph_property(&self, g_id: GraphId, p_id: u32) -> Option<&GraphPropertyStatEntry> {
        let graphs = self.graphs.as_deref()?;
        let graph = &graphs[graphs.binary_search_by_key(&g_id, |g| g.g_id).ok()?];
        let i = graph
            .properties
            .binary_search_by_key(&p_id, |p| p.p_id)
            .ok()?;
        Some(&graph.properties[i])
    }

    /// Whether the per-graph stats exist but are not here yet: `graphs` is
    /// then unknown, and nothing may be derived from its absence.
    pub fn graphs_unfilled(&self) -> bool {
        self.graph_classes.is_some()
    }

    /// Mark the per-graph stats as held in the statistics store, unfilled.
    pub fn mark_graphs_in_store(&mut self) {
        self.graph_classes.get_or_insert_with(Vec::new);
    }

    /// Fill [`Self::graphs`] with per-graph property stats read from the
    /// statistics store (sorted by `g_id`, properties by `p_id`), moving the
    /// per-graph class tables into them and spreading `size` by flakes as
    /// every build does.
    pub fn fill_graphs(&mut self, mut graphs: Vec<GraphStatsEntry>) {
        if let Some(classes) = self.graph_classes.take() {
            for (g_id, classes) in classes {
                match graphs.binary_search_by_key(&g_id, |g| g.g_id) {
                    Ok(i) => graphs[i].classes = Some(classes),
                    Err(i) => graphs.insert(
                        i,
                        GraphStatsEntry {
                            g_id,
                            flakes: 0,
                            size: 0,
                            properties: SharedList::default(),
                            classes: Some(classes),
                        },
                    ),
                }
            }
        }
        self.graphs = Some(graphs);
        self.distribute_total_size_by_flakes(self.size);
    }

    /// Hold `classes` as graph `g_id`'s class table, read apart from these
    /// stats (from the statistics store's class family): in its graph's
    /// entry once [`Self::graphs`] is filled, else with the tables held for
    /// the fill.
    pub fn put_graph_classes(&mut self, g_id: GraphId, classes: SharedList<ClassStatEntry>) {
        if let Some(held) = self.graph_classes.as_mut() {
            match held.binary_search_by_key(&g_id, |(g, _)| *g) {
                Ok(i) => held[i].1 = classes,
                Err(i) => held.insert(i, (g_id, classes)),
            }
            return;
        }
        let graphs = self.graphs.get_or_insert_with(Vec::new);
        match graphs.binary_search_by_key(&g_id, |g| g.g_id) {
            Ok(i) => graphs[i].classes = Some(classes),
            Err(i) => graphs.insert(
                i,
                GraphStatsEntry {
                    g_id,
                    flakes: 0,
                    size: 0,
                    properties: SharedList::default(),
                    classes: Some(classes),
                },
            ),
        }
    }

    /// The per-graph class tables, wherever they are held: in
    /// [`Self::graphs`] once filled, else in [`Self::graph_classes`].
    pub fn per_graph_classes(&self) -> impl Iterator<Item = (GraphId, &[ClassStatEntry])> {
        let filled = self
            .graphs
            .iter()
            .flatten()
            .filter_map(|g| g.classes.as_deref().map(|c| (g.g_id, c.as_slice())));
        let held = self
            .graph_classes
            .iter()
            .flatten()
            .map(|(g_id, c)| (*g_id, c.as_slice()));
        filled.chain(held)
    }

    /// Key each predicate `keys` names by the Sid it maps to, in the property
    /// table and in every class's property usages, ledger-wide and per graph.
    pub fn rekey_predicates(&mut self, keys: &HashMap<Sid, Sid>) {
        if keys.is_empty() {
            return;
        }
        if let Some(properties) = self.properties.as_mut() {
            for property in properties.iter_mut() {
                if let Some(to) = keys.get(&Sid::new(property.sid.0, &property.sid.1)) {
                    property.sid = (to.namespace_code, to.name.to_string());
                }
            }
            properties.sort_by(|a, b| a.sid.cmp(&b.sid));
        }
        // A shared class table is copied only when it names a key.
        let names_key = |classes: &SharedList<ClassStatEntry>| {
            classes.iter().any(|class| {
                class
                    .properties
                    .iter()
                    .any(|u| keys.contains_key(&u.property_sid))
            })
        };
        let graph_classes = self
            .graphs
            .iter_mut()
            .flatten()
            .filter_map(|g| g.classes.as_mut())
            .chain(self.graph_classes.iter_mut().flatten().map(|(_, c)| c))
            .filter(|classes| names_key(classes))
            .flat_map(|classes| classes.make_mut().iter_mut());
        for class in self.classes.iter_mut().flatten().chain(graph_classes) {
            rekey_class(class, keys);
        }
    }
}

/// Where a snapshot finds a graph's class table when its stats do not hold
/// it: the index's statistics store, through what its store has read.
#[async_trait::async_trait]
pub trait ClassTableSource: Send + Sync {
    /// `g_id`'s table if it has been read under the predicate keys `keys`
    /// (the snapshot's); `None` when unknown here.
    fn class_table(
        &self,
        g_id: GraphId,
        keys: &HashMap<Sid, Sid>,
    ) -> Option<SharedList<ClassStatEntry>>;

    /// Read the tables of `g_ids` from the statistics store under `keys`,
    /// unless already read, for [`Self::class_table`] to answer.
    async fn read(&self, g_ids: &[GraphId], keys: &HashMap<Sid, Sid>) -> std::io::Result<()>;
}

/// Take `tables`' counts out of `union`, which sums them among others: the
/// inverse of [`union_class_stat_slices`] for tables leaving it. A class or
/// property left counting nothing goes. `union` is in canonical order
/// ([`sort_classes`]), and stays so.
///
/// Emptied classes and properties stay in place until every table is taken
/// out, then go in one pass: removing each as it empties would shift the rest
/// every time, quadratic when the tables hold most of the union.
pub fn subtract_class_tables(union: &mut Vec<ClassStatEntry>, tables: &[&[ClassStatEntry]]) {
    fn subtract<K: PartialEq>(into: &mut Vec<(K, u64)>, from: &[(K, u64)]) {
        for (key, count) in from {
            if let Some(i) = into.iter().position(|(k, _)| k == key) {
                into[i].1 = into[i].1.saturating_sub(*count);
                if into[i].1 == 0 {
                    into.remove(i);
                }
            }
        }
    }
    let mut touched = Vec::new();
    for table in tables {
        for entry in *table {
            let Ok(i) = union.binary_search_by(|u| u.class_sid.cmp(&entry.class_sid)) else {
                continue;
            };
            touched.push(i);
            let class = &mut union[i];
            class.count = class.count.saturating_sub(entry.count);
            for usage in &entry.properties {
                let Ok(j) = class
                    .properties
                    .binary_search_by(|p| p.property_sid.cmp(&usage.property_sid))
                else {
                    continue;
                };
                let held = &mut class.properties[j];
                subtract(&mut held.datatypes, &usage.datatypes);
                subtract(&mut held.langs, &usage.langs);
                for target in &usage.ref_classes {
                    if let Some(k) = held
                        .ref_classes
                        .iter()
                        .position(|r| r.class_sid == target.class_sid)
                    {
                        let r = &mut held.ref_classes[k];
                        r.count = r.count.saturating_sub(target.count);
                        if r.count == 0 {
                            held.ref_classes.remove(k);
                        }
                    }
                }
            }
        }
    }
    touched.sort_unstable();
    touched.dedup();
    let mut emptied = false;
    for i in touched {
        let class = &mut union[i];
        class.properties.retain(|held| {
            !(held.datatypes.is_empty() && held.langs.is_empty() && held.ref_classes.is_empty())
        });
        emptied |= class.count == 0 && class.properties.is_empty();
    }
    if emptied {
        union.retain(|class| !(class.count == 0 && class.properties.is_empty()));
    }
}

/// Key each predicate `keys` names by the Sid it maps to in `classes`'
/// property usages: [`IndexStats::rekey_predicates`] for a class table read
/// apart from the rest of the stats.
pub fn rekey_class_predicates(classes: &mut [ClassStatEntry], keys: &HashMap<Sid, Sid>) {
    if keys.is_empty() {
        return;
    }
    for class in classes {
        rekey_class(class, keys);
    }
}

fn rekey_class(class: &mut ClassStatEntry, keys: &HashMap<Sid, Sid>) {
    let mut rekeyed = false;
    for usage in &mut class.properties {
        if let Some(to) = keys.get(&usage.property_sid) {
            usage.property_sid = to.clone();
            rekeyed = true;
        }
    }
    if rekeyed {
        class
            .properties
            .sort_by(|a, b| a.property_sid.cmp(&b.property_sid));
    }
}

// === Class-Property Statistics ===

/// Statistics for a single class (rdf:type target).
///
/// Tracks property usage patterns for instances of this class.
/// Used for query optimization (selectivity estimation) and schema inference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassStatEntry {
    /// The class SID (target of rdf:type assertions).
    pub class_sid: Sid,
    /// Number of instances of this class.
    pub count: u64,
    /// Properties used by instances of this class (sorted by property SID).
    pub properties: Vec<ClassPropertyUsage>,
}

/// Property usage within a class.
///
/// Intentionally avoids duplicating full per-property stats (counts/NDV/datatypes),
/// which are tracked in graph-scoped property stats (`IndexStats.graphs`).
///
/// This structure is meant for:
/// - class-policy indexing (which properties appear on instances of a class)
/// - ontology / schema visualization (class→property edges, ref target classes)
/// - datatype distribution (which datatypes appear for this property on instances of this class)
/// - language tag distribution (which language tags appear for this property on instances of this class)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassPropertyUsage {
    /// The property SID.
    pub property_sid: Sid,
    /// Per-datatype flake counts. `u8` = `ValueTypeTag::as_u8()`.
    /// `JSON_LD_ID` (16) for `@id` references. Sorted by tag.
    pub datatypes: Vec<(u8, u64)>,
    /// Per-language-tag flake counts. Strings stored directly.
    /// Sorted by lang string.
    pub langs: Vec<(String, u64)>,
    /// For reference-valued properties, counts by target class.
    ///
    /// Each entry indicates how many reference assertions of this property (from
    /// instances of the owning class) point to instances of the target class.
    ///
    /// Stored sorted by `class_sid` for determinism.
    pub ref_classes: Vec<ClassRefCount>,
}

/// Reference target class counts for a class-scoped property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassRefCount {
    /// Target class SID (rdf:type of the referenced object).
    pub class_sid: Sid,
    /// Count of reference assertions pointing to this class.
    pub count: u64,
}

// === Graph-Scoped Statistics (ID-Based) ===

/// Per-property stats within a graph, keyed by numeric IDs from GlobalDicts.
///
/// This is the authoritative ID-based stats format. The Sid-keyed
/// `PropertyStatEntry` is a deprecated interim adapter.
#[derive(Debug, Clone)]
pub struct GraphPropertyStatEntry {
    /// Predicate dictionary ID (from GlobalDicts.predicates).
    pub p_id: u32,
    /// Total number of asserted flakes with this property (after dedup; retractions decrement).
    pub count: u64,
    /// Estimated number of distinct object values (via HLL).
    pub ndv_values: u64,
    /// Estimated number of distinct subjects using this property (via HLL).
    pub ndv_subjects: u64,
    /// Most recent transaction time that modified this property.
    pub last_modified_t: i64,
    /// Per-datatype flake counts: (ValueTypeTag.0, count).
    pub datatypes: Vec<(u8, u64)>,
    /// The datatype tags this property carries in this graph in current state
    /// as of this stats snapshot, unioned at query time with the tags novelty
    /// asserted — the graph-scoped twin of
    /// [`PropertyStatEntry::observed_datatypes`], with the same semantics: the
    /// `datatypes` counts are a blind ±1 delta log on the query path and may
    /// drop a tag whose data still exists, so anything reading the breakdown
    /// as a *set* (scan narrowing to an exact datatype) must read this field.
    /// Empty means "unknown": consumers must fail closed.
    pub observed_datatypes: Vec<u8>,
    /// The datatype tags this property has carried in this graph at any `t` in
    /// `[IndexStats::historical_since_t, index_t]` — the graph-scoped twin of
    /// [`PropertyStatEntry::historical_datatypes`], persisted on the stats
    /// wire and monotone across publishes. Empty means "unknown".
    pub historical_datatypes: Vec<u8>,
    /// Exact live integer count and sum, when the index snapshot holds a
    /// complete one for this entry; `None` is unknown. Boxed: most entries
    /// carry none.
    pub integers: Option<Box<IntegerSummary>>,
    /// Exact live value frequencies, when the index snapshot holds a
    /// complete table for this entry; `None` is unknown or past the cap.
    pub values: Option<ValueTable>,
}

/// Stats for a single named graph within a ledger.
///
/// Each entry corresponds to one graph in the binary index, identified
/// by `g_id` from GlobalDicts.graphs (0 = default, 1 = txn-meta).
#[derive(Debug, Clone)]
pub struct GraphStatsEntry {
    /// Graph dictionary ID (0 = default graph).
    pub g_id: GraphId,
    /// Total number of flakes in this graph (after dedup).
    pub flakes: u64,
    /// Estimated byte size of flakes in this graph in the binary index.
    /// Set to 0 in the pre-index manifest (binary index not yet built).
    /// Populated by index build/refresh.
    pub size: u64,
    /// Per-property statistics within this graph (sorted by p_id for determinism).
    pub properties: SharedList<GraphPropertyStatEntry>,
    /// Per-graph class statistics (sorted by class_sid for determinism).
    /// `None` when class tracking was not enabled or no classes exist in this graph.
    pub classes: Option<SharedList<ClassStatEntry>>,
}

// === Helpers ===

/// Derive a ledger-wide class stats list from per-graph `GraphStatsEntry`s.
///
/// Unions class counts (summed), property lists (unioned), and ref-class
/// counts (summed) across all graphs. Returns `None` if no graphs contain
/// class stats.
///
/// Used by both the full-build and incremental paths for backward-compatible
/// root-level `IndexStats.classes`.
pub fn union_per_graph_classes(graphs: &[GraphStatsEntry]) -> Option<Vec<ClassStatEntry>> {
    let slices: Vec<&[ClassStatEntry]> = graphs
        .iter()
        .filter_map(|g| g.classes.as_deref().map(Vec::as_slice))
        .collect();
    union_class_stat_slices(&slices)
}

/// Union multiple class stats slices into a single ledger-wide list.
///
/// Each input slice represents one graph's class stats. The function merges
/// class counts (summed), property lists (unioned), and per-property ref-class
/// counts (summed) across all slices.
///
/// Canonical sort order: entries by `class_sid`, properties by `property_sid`,
/// ref_classes by `class_sid`.
pub fn union_class_stat_slices(slices: &[&[ClassStatEntry]]) -> Option<Vec<ClassStatEntry>> {
    use std::collections::HashMap;

    let mut merged: HashMap<Sid, ClassStatEntry> = HashMap::new();

    for &slice in slices {
        for entry in slice {
            let e = merged
                .entry(entry.class_sid.clone())
                .or_insert_with(|| ClassStatEntry {
                    class_sid: entry.class_sid.clone(),
                    count: 0,
                    properties: Vec::new(),
                });
            e.count += entry.count;

            for prop in &entry.properties {
                if let Some(existing) = e
                    .properties
                    .iter_mut()
                    .find(|p| p.property_sid == prop.property_sid)
                {
                    // Merge datatypes: sum counts per tag.
                    for &(tag, count) in &prop.datatypes {
                        if let Some(edt) = existing.datatypes.iter_mut().find(|d| d.0 == tag) {
                            edt.1 += count;
                        } else {
                            existing.datatypes.push((tag, count));
                        }
                    }
                    // Merge langs: sum counts per lang string.
                    for (lang, count) in &prop.langs {
                        if let Some(el) = existing.langs.iter_mut().find(|l| &l.0 == lang) {
                            el.1 += count;
                        } else {
                            existing.langs.push((lang.clone(), *count));
                        }
                    }
                    // Merge ref_classes: sum counts per target class.
                    for rc in &prop.ref_classes {
                        if let Some(erc) = existing
                            .ref_classes
                            .iter_mut()
                            .find(|r| r.class_sid == rc.class_sid)
                        {
                            erc.count += rc.count;
                        } else {
                            existing.ref_classes.push(rc.clone());
                        }
                    }
                } else {
                    e.properties.push(ClassPropertyUsage {
                        property_sid: prop.property_sid.clone(),
                        datatypes: prop.datatypes.clone(),
                        langs: prop.langs.clone(),
                        ref_classes: prop.ref_classes.clone(),
                    });
                }
            }
        }
    }

    // Canonical sort for determinism.
    for e in merged.values_mut() {
        e.properties
            .sort_by(|a, b| a.property_sid.cmp(&b.property_sid));
        for p in &mut e.properties {
            p.datatypes.sort_by_key(|d| d.0);
            p.langs.sort_by(|a, b| a.0.cmp(&b.0));
            p.ref_classes.sort_by(|a, b| a.class_sid.cmp(&b.class_sid));
        }
    }

    let mut entries: Vec<ClassStatEntry> = merged.into_values().collect();
    entries.sort_by(|a, b| a.class_sid.cmp(&b.class_sid));

    if entries.is_empty() {
        None
    } else {
        Some(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class(i: usize, count: u64, properties: &[(&str, u64)]) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: Sid::new(100, format!("C{i:07}")),
            count,
            properties: properties
                .iter()
                .map(|(p, n)| ClassPropertyUsage {
                    property_sid: Sid::new(100, p),
                    datatypes: vec![(1, *n)],
                    langs: Vec::new(),
                    ref_classes: Vec::new(),
                })
                .collect(),
        }
    }

    /// A table holding most of a 400,000-class union leaves it in one pass:
    /// the even classes go whole, the odd ones lose one instance and one
    /// property. Removing each emptied class as it emptied took over 30 s here,
    /// against under a second.
    #[test]
    fn a_table_holding_most_of_the_union_leaves_it_in_one_pass() {
        const N: usize = 400_000;
        let union_of = |i| class(i, 2, &[("p0", 2), ("p1", 1)]);
        let mut union: Vec<_> = (0..N).map(union_of).collect();
        let table: Vec<_> = (0..N)
            .map(|i| {
                if i % 2 == 0 {
                    union_of(i)
                } else {
                    class(i, 1, &[("p0", 2)])
                }
            })
            .chain(std::iter::once(class(N, 1, &[("p0", 1)])))
            .collect();
        let started = std::time::Instant::now();
        subtract_class_tables(&mut union, &[&table]);
        let elapsed = started.elapsed();
        let want: Vec<_> = (1..N)
            .step_by(2)
            .map(|i| class(i, 1, &[("p1", 1)]))
            .collect();
        assert!(union == want, "the odd classes, less one instance and p0");
        assert!(elapsed.as_secs() < 10, "took {elapsed:?}");
    }
}
