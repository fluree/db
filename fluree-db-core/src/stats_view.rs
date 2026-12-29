//! Pre-built statistics lookup for query optimization.
//!
//! `StatsView` provides O(1) lookups of property and class statistics,
//! built from `IndexStats` at query time.

use crate::db::LedgerSnapshot;
use crate::ids::{GraphId, RuntimePredicateId};
use crate::index_stats::{ClassStatEntry, IndexStats};
use crate::namespace_table::NamespaceTable;
use crate::ns_encoding::NsSplitMode;
use crate::sid::Sid;
use crate::value_id::ValueTypeTag;
use std::collections::HashMap;
use std::sync::Arc;

/// Resolves an IRI to the `Sid` that `IndexStats` is keyed by: the indexer
/// keys the stats with it and the planner reads them with it.
///
/// Must stay equivalent to [`LedgerSnapshot::encode_iri`], including its
/// fallbacks for an IRI whose prefix has no code.
#[derive(Debug, Clone)]
pub struct StatsIriEncoder {
    table: Arc<NamespaceTable>,
    /// Whether an IRI whose prefix has no code encodes under `OVERFLOW`, as
    /// the snapshot's encoder does on a full table. Only a snapshot's encoder
    /// sets it: an index root's predicate table never stores `OVERFLOW`, so
    /// an encoder that keys a root's predicates leaves it `false`.
    overflow_when_full: bool,
}

impl StatsIriEncoder {
    /// Build an encoder from a snapshot's namespace table.
    pub fn from_snapshot(snapshot: &LedgerSnapshot) -> Self {
        Self {
            table: snapshot.shared_namespaces(),
            overflow_when_full: true,
        }
    }

    /// Build an encoder from a namespace table (code -> prefix) and the
    /// ledger's split mode, as the ledger's own table reads the same map
    /// ([`NamespaceTable::from_code_map`]): where two codes share a prefix,
    /// the lowest encodes it.
    pub fn from_namespace_codes<'a>(
        codes: impl IntoIterator<Item = (&'a u16, &'a String)>,
        split_mode: NsSplitMode,
    ) -> Self {
        Self {
            table: Arc::new(NamespaceTable::from_code_map(codes, split_mode)),
            overflow_when_full: false,
        }
    }

    /// [`Self::encode`] as the `(namespace code, name)` pair a root stores.
    pub fn encode_parts(&self, iri: &str) -> (u16, String) {
        let sid = self.encode(iri);
        (sid.namespace_code, sid.name.to_string())
    }

    /// Encode an IRI to the SID the stats tables are keyed by.
    pub fn encode(&self, iri: &str) -> Sid {
        if self.overflow_when_full {
            self.table.encode_iri(iri)
        } else {
            self.table
                .encode_iri_coded(iri)
                .unwrap_or_else(|| Sid::new(fluree_vocab::namespaces::EMPTY, iri))
        }
    }
}

/// Pre-built stats lookup for query optimization.
///
/// Built from `IndexStats` at query time, provides O(1) lookups for
/// property and class statistics used in selectivity estimation.
#[derive(Debug, Default, Clone)]
pub struct StatsView {
    /// Property SID -> (count, ndv_values, ndv_subjects)
    pub properties: HashMap<Sid, PropertyStatData>,
    /// Class SID -> instance count
    pub classes: HashMap<Sid, u64>,
    /// Property IRI -> (count, ndv_values, ndv_subjects)
    ///
    /// This is derived from `properties` using the db's namespace table.
    /// It exists to support planners that keep IRIs unencoded (e.g. cross-ledger-aware planning).
    pub properties_by_iri: HashMap<Arc<str>, PropertyStatData>,
    /// Graph-scoped property stats keyed by runtime predicate IDs.
    ///
    /// Populated from `IndexStats.graphs` when present. Provides per-graph
    /// property lookups with datatype breakdown. The aggregate Sid-keyed
    /// `properties` map remains the primary source for the query planner.
    pub graph_properties: HashMap<GraphId, HashMap<RuntimePredicateId, GraphPropertyStatData>>,
    /// Property SID -> whether every object of this property is a node/IRI ref
    /// (all datatype tags are [`ValueTypeTag::JSON_LD_ID`]). Derived from
    /// [`crate::index_stats::PropertyStatEntry::observed_datatypes`], the tag set that is monotone
    /// under retraction — not from the `datatypes` counts, which novelty merges
    /// as a blind ±1 delta log and can therefore under-report. Used by the
    /// equijoin-filter fold to rewrite `FILTER(?x = ?y)` into a join only when
    /// value-equality coincides with term-equality (true for nodes).
    ///
    /// A `true` here is a soundness licence, so it is only ever allowed to be
    /// conservative: a property that has carried a literal reads `false` until a
    /// reindex genuinely removes the tag from the base index.
    ///
    /// That holds for a current-state read. It does not hold by itself for time
    /// travel: the base index's tag set is current state *as of the publish*,
    /// so a predicate whose literals were legitimately deleted before that
    /// publish carries no literal tag, and a query at an earlier `t` — which
    /// can still see those literals — would read `true`. A builder serving a
    /// read below the published index `t` has to substitute the persisted
    /// `historical_datatypes` set (sound for every `t` at or above
    /// `IndexStats::historical_since_t`) for `observed_datatypes` first — or,
    /// below that boundary, clear it so the flag falls back to "unknown";
    /// `fluree-db-query`'s `cached_stats_view_for_db` is the one that does.
    pub property_ref_only: HashMap<Sid, bool>,
    /// Property IRI -> ref-only flag (see [`Self::property_ref_only`]).
    pub property_ref_only_by_iri: HashMap<Arc<str>, bool>,
    /// The `IndexStats` this view was derived from. Per-class property usage
    /// is read from here on demand rather than copied into the view, since it
    /// grows with the number of distinct classes.
    pub source: Option<Arc<IndexStats>>,
    /// IRI -> SID resolution for the by-IRI accessors. `None` for views built
    /// without a namespace table, where those accessors report "unknown".
    pub iri_encoder: Option<StatsIriEncoder>,
    /// True only when the class/property counts reflect exact current state with
    /// no overlay gap — novelty empty and no policy visibility layer. Set by the
    /// query stats-cache builder; defaults `false` so any caller that does not
    /// explicitly vouch for current-state exactness never triggers elision.
    pub class_coverage_trustworthy: bool,
    /// Inner predicate SID -> live `rdf:reifies` links whose triple term has
    /// it. `None` when the stats carry no link counts.
    pub links: Option<HashMap<Sid, u64>>,
    /// Predicate SID -> live rows per object value, ledger-wide, for the
    /// predicates every graph of which holds a value table. Estimates only:
    /// the tables are the published index's, and novelty is not netted
    /// against them. Values that decode equal (`"1"^^xsd:int` and
    /// `"1"^^xsd:integer`) share one count.
    pub value_counts: Option<Arc<ValueCountsByPredicate>>,
    /// Property SID -> the `rdf:type` facts per fact of the property
    /// ([`TypesPerSubjectEdge`]). Empty unless the builder attaches the class
    /// tables it is derived from; derived on first read.
    pub types_per_subject_edge: TypesPerSubjectEdge,
    /// The statistics of each graph a `GRAPH` block can read, for a dataset
    /// whose graphs come from more than one ledger. The rest of this view
    /// then describes the dataset's default graph only. `None` everywhere
    /// else: a single ledger's view describes every graph a query can name.
    pub graph_scopes: Option<Arc<GraphScopeStats>>,
}

/// The statistics a dataset's `GRAPH` blocks are estimated from
/// ([`StatsView::graph_scopes`]). Every view here is keyed in the encoding of
/// the view that carries it, so a pattern lowered against the dataset's
/// primary ledger reads them as it reads that ledger's own, and serves
/// estimates only: none carries a soundness licence.
#[derive(Debug, Default)]
pub struct GraphScopeStats {
    /// The primary ledger's own view: what a group of patterns whose answer
    /// depends on the order they run in is ordered from.
    pub primary: Arc<StatsView>,
    /// Each named member's statistics, under every name `GRAPH <name>` reaches
    /// it by: those of the ledger it is a graph of, which bound the graph's
    /// own (a predicate the ledger lacks, the graph lacks too).
    pub named: HashMap<Arc<str>, Arc<StatsView>>,
    /// The named members' statistics merged, for `GRAPH ?g`. `None` when some
    /// member has none that can speak for it, such as a graph source.
    pub any_named: Option<Arc<StatsView>>,
}

/// See [`StatsView::value_counts`].
pub type ValueCountsByPredicate = HashMap<Sid, HashMap<crate::value::FlakeValue, u64>>;

/// Per-property statistics within a graph, keyed by numeric IDs.
#[derive(Debug, Clone)]
pub struct GraphPropertyStatData {
    /// Total number of flakes with this property in this graph
    pub count: u64,
    /// Estimated number of distinct object values (from HLL)
    pub ndv_values: u64,
    /// Estimated number of distinct subjects using this property (from HLL)
    pub ndv_subjects: u64,
    /// Per-datatype flake counts. Estimates: on the query path these are
    /// novelty-merged as a blind ±1 delta log, so a spurious retraction can
    /// drop a tag whose data still exists. Sum them; never read them as a set.
    pub datatypes: Vec<(ValueTypeTag, u64)>,
    /// The datatype tags this property carries in this graph — the set
    /// consumers must read instead of `datatypes` when the answer gates a
    /// rewrite (scan narrowing to an exact datatype). Sourced from
    /// [`crate::index_stats::GraphPropertyStatEntry::observed_datatypes`],
    /// which is monotone under retraction within the novelty window and
    /// substituted with the historical set (or cleared) for reads below the
    /// published index `t`. Empty means "unknown": fail closed.
    pub observed_datatypes: Vec<ValueTypeTag>,
}

/// Statistics for a single property.
#[derive(Debug, Clone, Copy)]
pub struct PropertyStatData {
    /// Total number of flakes with this property
    pub count: u64,
    /// Estimated number of distinct object values (from HLL)
    pub ndv_values: u64,
    /// Estimated number of distinct subjects using this property (from HLL)
    pub ndv_subjects: u64,
}

/// A property's `rdf:type` facts per fact: its flakes counted once for each
/// class their subject is an instance of, over its flakes. The average number
/// of types of a subject reached through one of its edges, untyped subjects
/// counting zero ([`derive_types_per_subject_edge`]). Read through whatever
/// source the view's builder attaches; empty when none is.
#[derive(Clone, Default)]
pub struct TypesPerSubjectEdge(Option<Arc<dyn TypesPerSubjectEdgeSource>>);

/// Where a [`TypesPerSubjectEdge`] reads its ratios: the live index root's,
/// derived once there, or ratios already known.
pub trait TypesPerSubjectEdgeSource: Send + Sync {
    /// `property`'s ratio; `None` where it is unknown.
    fn ratio(&self, property: &Sid) -> Option<f64>;
}

impl TypesPerSubjectEdgeSource for HashMap<Sid, f64> {
    fn ratio(&self, property: &Sid) -> Option<f64> {
        self.get(property).copied()
    }
}

impl TypesPerSubjectEdge {
    /// Ratios read from `source`.
    pub fn from_source(source: Arc<dyn TypesPerSubjectEdgeSource>) -> Self {
        Self(Some(source))
    }

    /// Ratios already known.
    pub fn from_ratios(ratios: HashMap<Sid, f64>) -> Self {
        Self(Some(Arc::new(ratios)))
    }

    /// `property`'s ratio; `None` where it is unknown.
    pub fn get(&self, property: &Sid) -> Option<f64> {
        self.0.as_deref()?.ratio(property)
    }
}

impl std::fmt::Debug for TypesPerSubjectEdge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TypesPerSubjectEdge")
            .field(&self.0.as_ref().map(|_| "attached"))
            .finish()
    }
}

/// [`TypesPerSubjectEdge`]'s ratios for `stats`, with `predicate_sids` naming
/// each predicate id. A property with facts in a graph without a class table
/// (class tracking off there, or a system graph whose classes a build leaves
/// out) has no ratio: its subjects' types there are unknown. A graph without
/// facts of the property changes nothing.
///
/// Read from the published ledger-wide tables, the union of every graph's
/// class table over the property totals, so only graphs without a class table
/// are visited; [`derive_types_per_subject_edge_by_graph`] when those tables
/// are missing.
pub fn derive_types_per_subject_edge(
    stats: &IndexStats,
    predicate_sids: &[Sid],
) -> HashMap<Sid, f64> {
    let (Some(classes), Some(properties), Some(graphs)) = (
        stats.classes.as_deref(),
        stats.properties.as_deref(),
        stats.graphs.as_deref(),
    ) else {
        return derive_types_per_subject_edge_by_graph(stats, predicate_sids);
    };
    let untabled = if stats.class_placement.detail_in_store() {
        // The statistics store holds a table for every graph but the system
        // graphs, empty or not, and none of them is here.
        properties_in(
            graphs
                .iter()
                .filter(|g| !crate::graph_registry::drop_may_take(g.g_id)),
            predicate_sids,
        )
    } else {
        untabled_properties(graphs, predicate_sids)
    };
    let mut typed: HashMap<&Sid, u64> = HashMap::new();
    for usage in classes.iter().flat_map(|c| &c.properties) {
        *typed.entry(&usage.property_sid).or_insert(0) +=
            usage.datatypes.iter().map(|&(_, n)| n).sum::<u64>();
    }
    properties
        .iter()
        .filter(|p| p.count > 0)
        .map(|p| (Sid::new(p.sid.0, &p.sid.1), p.count))
        .filter(|(sid, _)| !untabled.contains(sid))
        .map(|(sid, count)| {
            let typed = typed.get(&sid).copied().unwrap_or(0);
            (sid, typed as f64 / count as f64)
        })
        .collect()
}

/// [`derive_types_per_subject_edge`] graph by graph: each graph's class table
/// against that graph's own count of the property, then pooled.
pub fn derive_types_per_subject_edge_by_graph(
    stats: &IndexStats,
    predicate_sids: &[Sid],
) -> HashMap<Sid, f64> {
    types_per_subject_edge(stats, predicate_sids)
}

/// The properties with facts in a graph that has no class table.
fn untabled_properties<'a>(
    graphs: &[crate::index_stats::GraphStatsEntry],
    predicate_sids: &'a [Sid],
) -> std::collections::HashSet<&'a Sid> {
    properties_in(
        graphs.iter().filter(|g| g.classes.is_none()),
        predicate_sids,
    )
}

/// The properties with facts in `graphs`.
fn properties_in<'a, 'g>(
    graphs: impl Iterator<Item = &'g crate::index_stats::GraphStatsEntry>,
    predicate_sids: &'a [Sid],
) -> std::collections::HashSet<&'a Sid> {
    graphs
        .flat_map(|g| g.properties.iter())
        .filter(|p| p.count > 0)
        .filter_map(|p| predicate_sids.get(p.p_id as usize))
        .collect()
}

/// See [`derive_types_per_subject_edge_by_graph`].
fn types_per_subject_edge(stats: &IndexStats, predicate_sids: &[Sid]) -> HashMap<Sid, f64> {
    let mut typed: HashMap<&Sid, u64> = HashMap::new();
    let mut facts: HashMap<&Sid, u64> = HashMap::new();
    let graphs = stats.graphs.as_deref().unwrap_or_default();
    // Per-graph tables in the statistics store, none here: the union, which
    // forgetting a graph takes its table out of, over the graphs left.
    if let Some(union) = stats
        .classes
        .as_deref()
        .filter(|_| stats.class_placement.detail_in_store())
    {
        let untabled = properties_in(
            graphs
                .iter()
                .filter(|g| !crate::graph_registry::drop_may_take(g.g_id)),
            predicate_sids,
        );
        for p in graphs
            .iter()
            .flat_map(|g| g.properties.iter())
            .filter(|p| p.count > 0)
        {
            if let Some(sid) = predicate_sids.get(p.p_id as usize) {
                *facts.entry(sid).or_insert(0) += p.count;
            }
        }
        for usage in union.iter().flat_map(|c| &c.properties) {
            *typed.entry(&usage.property_sid).or_insert(0) +=
                usage.datatypes.iter().map(|&(_, n)| n).sum::<u64>();
        }
        return facts
            .into_iter()
            .filter(|(sid, _)| !untabled.contains(sid))
            .map(|(sid, count)| {
                let typed = typed.get(sid).copied().unwrap_or(0);
                (sid.clone(), typed as f64 / count as f64)
            })
            .collect();
    }
    let untabled = untabled_properties(graphs, predicate_sids);
    for graph in graphs {
        let Some(classes) = graph.classes.as_deref() else {
            continue;
        };
        for p in graph.properties.iter().filter(|p| p.count > 0) {
            if let Some(sid) = predicate_sids.get(p.p_id as usize) {
                *facts.entry(sid).or_insert(0) += p.count;
            }
        }
        for usage in classes.iter().flat_map(|c| &c.properties) {
            *typed.entry(&usage.property_sid).or_insert(0) +=
                usage.datatypes.iter().map(|&(_, n)| n).sum::<u64>();
        }
    }
    facts
        .into_iter()
        .filter(|(sid, _)| !untabled.contains(sid))
        .map(|(sid, count)| {
            let typed = typed.get(sid).copied().unwrap_or(0);
            (sid.clone(), typed as f64 / count as f64)
        })
        .collect()
}

impl StatsView {
    /// This view with every soundness licence withdrawn, so it serves only as
    /// an estimate: the ref-only flags and the per-graph observed datatype
    /// sets read "unknown" (their consumers decline the rewrite), and the
    /// class counts are not vouched for. For planning a state the view
    /// doesn't describe exactly, such as the next operation of a sequential
    /// write planned from the stats of the state the request began on.
    pub fn estimates_only(mut self) -> Self {
        self.property_ref_only.clear();
        self.property_ref_only_by_iri.clear();
        for graph in self.graph_properties.values_mut() {
            for property in graph.values_mut() {
                property.observed_datatypes.clear();
            }
        }
        self.class_coverage_trustworthy = false;
        self.source = None;
        self
    }

    /// Approximate byte size for cache weighing.
    pub fn byte_size(&self) -> usize {
        use std::mem::size_of;

        let properties = self
            .properties
            .keys()
            .map(|sid| size_of::<u16>() + sid.name.len() + size_of::<PropertyStatData>())
            .sum::<usize>();
        let classes = self
            .classes
            .keys()
            .map(|sid| size_of::<u16>() + sid.name.len() + size_of::<u64>())
            .sum::<usize>();
        let properties_by_iri = self
            .properties_by_iri
            .keys()
            .map(|iri| iri.len() + size_of::<PropertyStatData>())
            .sum::<usize>();
        let graph_properties = self
            .graph_properties
            .values()
            .map(|props| {
                props
                    .values()
                    .map(|data| {
                        size_of::<RuntimePredicateId>()
                            + size_of::<GraphPropertyStatData>()
                            + data.datatypes.len() * size_of::<(ValueTypeTag, u64)>()
                            + data.observed_datatypes.len() * size_of::<ValueTypeTag>()
                    })
                    .sum::<usize>()
            })
            .sum::<usize>();

        // `source` is not counted: the planner's builder keeps it only when it
        // is the snapshot's own stats, which evicting the view would not free.
        size_of::<Self>() + properties + classes + properties_by_iri + graph_properties
    }

    /// Build from IndexStats.
    ///
    /// Note: `PropertyStatEntry.sid` is already `(i32, String)` matching `Sid::new` shape,
    /// so no namespace_codes lookup is needed.
    pub fn from_db_stats(stats: &IndexStats) -> Self {
        let mut view = StatsView::default();

        if let Some(ref props) = stats.properties {
            for entry in props {
                // entry.sid is (namespace_code, name) - directly usable
                let sid = Sid::new(entry.sid.0, &entry.sid.1);
                view.properties.insert(
                    sid.clone(),
                    PropertyStatData {
                        count: entry.count,
                        ndv_values: entry.ndv_values,
                        ndv_subjects: entry.ndv_subjects,
                    },
                );
                // Ref-only iff every observed object datatype is a node/IRI ref.
                // Read the *observed tag set*, never the `datatypes` counts: the
                // counts are novelty-merged as a blind ±1 delta log, so a
                // retraction of a fact that was never asserted can zero out a
                // literal tag and make a mixed property read as all-ref. The tag
                // set is monotone under retraction, so it cannot. Empty
                // (unknown) => not provably ref-only.
                let ref_only = !entry.observed_datatypes.is_empty()
                    && entry
                        .observed_datatypes
                        .iter()
                        .all(|&dt| dt == ValueTypeTag::JSON_LD_ID.as_u8());
                view.property_ref_only.insert(sid, ref_only);
            }
        }

        if let Some(ref classes) = stats.classes {
            for entry in classes {
                view.classes.insert(entry.class_sid.clone(), entry.count);
            }
        }

        view.links = stats.links.as_ref().map(|links| {
            links
                .iter()
                .map(|l| (Sid::new(l.sid.0, &l.sid.1), l.count))
                .collect()
        });

        if let Some(ref graphs) = stats.graphs {
            for g_entry in graphs {
                let mut prop_map = HashMap::new();
                for p_entry in &g_entry.properties {
                    prop_map.insert(
                        RuntimePredicateId::from_u32(p_entry.p_id),
                        GraphPropertyStatData {
                            count: p_entry.count,
                            ndv_values: p_entry.ndv_values,
                            ndv_subjects: p_entry.ndv_subjects,
                            datatypes: p_entry
                                .datatypes
                                .iter()
                                .map(|&(dt, c)| (ValueTypeTag::from_u8(dt), c))
                                .collect(),
                            observed_datatypes: p_entry
                                .observed_datatypes
                                .iter()
                                .map(|&dt| ValueTypeTag::from_u8(dt))
                                .collect(),
                        },
                    );
                }
                view.graph_properties.insert(g_entry.g_id, prop_map);
            }
        }

        view
    }

    /// Build from `stats` (which may be a novelty-merged copy) using
    /// `snapshot`'s namespace table.
    ///
    /// Only predicate lookups are materialized under IRI keys, because those
    /// are bounded by the schema. Class lookups by IRI encode the IRI per call
    /// instead, because classes can number in the millions.
    pub fn from_db_stats_with_namespaces(
        stats: &Arc<IndexStats>,
        snapshot: &LedgerSnapshot,
    ) -> Self {
        let mut view = StatsView::from_db_stats(stats);

        // Derive IRI-keyed property stats and ref-only flags, skipping a SID
        // whose namespace code is unknown.
        for (sid, data) in &view.properties {
            if let Some(iri) = snapshot.decode_sid(sid) {
                view.properties_by_iri.insert(Arc::from(iri), *data);
            }
        }
        for (sid, ref_only) in &view.property_ref_only {
            if let Some(iri) = snapshot.decode_sid(sid) {
                view.property_ref_only_by_iri
                    .insert(Arc::from(iri), *ref_only);
            }
        }

        #[cfg(debug_assertions)]
        if let Some(classes) = stats.classes.as_deref() {
            debug_assert!(
                classes.windows(2).all(|w| w[0].class_sid < w[1].class_sid),
                "IndexStats.classes must be strictly sorted by class_sid"
            );
        }

        view.source = Some(Arc::clone(stats));
        view.iri_encoder = Some(StatsIriEncoder::from_snapshot(snapshot));
        view
    }

    /// Live rows of `p` whose object is `value`, when `p` has value tables
    /// ([`Self::value_counts_of`]): zero for a value they do not hold. `None`
    /// when `p` has none.
    pub fn value_count(&self, p: &Sid, value: &crate::value::FlakeValue) -> Option<u64> {
        let counts = self.value_counts_of(p)?;
        Some(counts.get(value).copied().unwrap_or(0))
    }

    /// `p`'s value tables, unless novelty has grown `p` well past the rows
    /// they count. The tables are the published index's, so a value written
    /// in bulk since would read as no rows: past a quarter more rows than
    /// they count, `p` is estimated without them.
    pub fn value_counts_of(&self, p: &Sid) -> Option<&HashMap<crate::value::FlakeValue, u64>> {
        let counts = self.value_counts.as_deref()?.get(p)?;
        if let Some(property) = self.get_property(p) {
            let tabled: u64 = counts.values().sum();
            if property.count > tabled.saturating_add(tabled / 4) {
                return None;
            }
        }
        Some(counts)
    }

    /// Live `rdf:reifies` links whose triple term has inner predicate `p`;
    /// `None` when the stats carry no link counts.
    pub fn link_count(&self, p: &Sid) -> Option<u64> {
        self.links
            .as_ref()
            .map(|links| links.get(p).copied().unwrap_or(0))
    }

    /// The per-class stats entry for `class_sid`, by binary search over the
    /// class table, which every producer sorts by `class_sid`. A miss reads as
    /// "no proof" to every caller, so an unsorted table declines rewrites
    /// rather than licensing wrong ones.
    fn class_entry(&self, class_sid: &Sid) -> Option<&ClassStatEntry> {
        let classes = self.source.as_deref()?.classes.as_deref()?;
        let idx = classes
            .binary_search_by(|entry| entry.class_sid.cmp(class_sid))
            .ok()?;
        Some(&classes[idx])
    }

    /// Flakes of `property_sid` whose subject is an instance of `class_sid`,
    /// summed across graphs. Zero when either is unknown to stats.
    fn class_property_flakes(&self, class_sid: &Sid, property_sid: &Sid) -> u64 {
        self.class_entry(class_sid)
            .and_then(|entry| {
                entry
                    .properties
                    .iter()
                    .find(|usage| &usage.property_sid == property_sid)
            })
            .map_or(0, |usage| usage.datatypes.iter().map(|&(_, c)| c).sum())
    }

    /// Whether stats prove that **every** subject of `pred_iri` is an instance of
    /// `class_iri` at exact current state — i.e. the count of `pred_iri` flakes
    /// contributed by `class_iri` instances equals `pred_iri`'s total flake count
    /// (both non-zero). When true, a `?s rdf:type <class_iri>` filter on a subject
    /// already bound by `pred_iri` is provably redundant and safe to elide.
    ///
    /// Returns `false` unless [`Self::class_coverage_trustworthy`] is set, so a
    /// stale/overlay/policy-affected view never licenses elision.
    pub fn predicate_subjects_all_in_class_by_iri(&self, pred_iri: &str, class_iri: &str) -> bool {
        if !self.class_coverage_trustworthy {
            return false;
        }
        let Some(total) = self.get_property_by_iri(pred_iri).map(|p| p.count) else {
            return false;
        };
        if total == 0 {
            return false;
        }
        let Some(encoder) = self.iri_encoder.as_ref() else {
            return false;
        };
        let covered =
            self.class_property_flakes(&encoder.encode(class_iri), &encoder.encode(pred_iri));
        covered == total
    }

    /// Whether every object of this property (by SID) is a node/IRI ref —
    /// i.e. value-equality coincides with term-equality. `None` when the
    /// property is unknown to stats. See [`Self::property_ref_only`].
    pub fn is_property_ref_only(&self, sid: &Sid) -> Option<bool> {
        self.property_ref_only.get(sid).copied()
    }

    /// Whether every object of this property (by IRI) is a node/IRI ref.
    pub fn is_property_ref_only_by_iri(&self, iri: &str) -> Option<bool> {
        self.property_ref_only_by_iri.get(iri).copied()
    }

    /// Get property statistics by SID.
    pub fn get_property(&self, sid: &Sid) -> Option<&PropertyStatData> {
        self.properties.get(sid)
    }

    /// Get property statistics by IRI.
    pub fn get_property_by_iri(&self, iri: &str) -> Option<&PropertyStatData> {
        self.properties_by_iri.get(iri)
    }

    /// Get class instance count by SID.
    pub fn get_class_count(&self, sid: &Sid) -> Option<u64> {
        self.classes.get(sid).copied()
    }

    /// Get class instance count by IRI. `None` when the view has no namespace
    /// table to resolve the IRI with, or the class is unknown to stats.
    pub fn get_class_count_by_iri(&self, iri: &str) -> Option<u64> {
        let sid = self.iri_encoder.as_ref()?.encode(iri);
        self.get_class_count(&sid)
    }

    /// Check if any property statistics are available.
    pub fn has_property_stats(&self) -> bool {
        !self.properties.is_empty()
    }

    /// Sum of per-property flake counts — an upper-bound estimate of the
    /// ledger's total triple count. Used to bound plans that consider a
    /// one-pass full sweep (e.g. the annotation hash probe's base-edge
    /// collection) against per-row probing.
    pub fn total_property_flakes(&self) -> u64 {
        self.properties.values().map(|p| p.count).sum()
    }

    /// Check if any class statistics are available.
    pub fn has_class_stats(&self) -> bool {
        !self.classes.is_empty()
    }

    /// Get property stats within a specific graph by numeric IDs.
    pub fn get_graph_property(
        &self,
        g_id: GraphId,
        p_id: RuntimePredicateId,
    ) -> Option<&GraphPropertyStatData> {
        self.graph_properties.get(&g_id)?.get(&p_id)
    }

    /// Get all property stats for a specific graph.
    pub fn get_graph_properties(
        &self,
        g_id: GraphId,
    ) -> Option<&HashMap<RuntimePredicateId, GraphPropertyStatData>> {
        self.graph_properties.get(&g_id)
    }

    /// Return the set of graph IDs that have stats.
    pub fn graph_ids(&self) -> impl Iterator<Item = GraphId> + '_ {
        self.graph_properties.keys().copied()
    }

    /// Check if any graph-scoped statistics are available.
    pub fn has_graph_stats(&self) -> bool {
        !self.graph_properties.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index_stats::{ClassStatEntry, PropertyStatEntry};

    /// A code map naming one prefix under two codes keys statistics under
    /// the lowest, the code the ledger's table encodes the prefix to,
    /// whichever the map yields first.
    #[test]
    fn an_encoder_from_a_code_map_encodes_a_shared_prefix_under_its_lowest_code() {
        let prefix = "http://example.org/".to_string();
        let (low, high) = (20u16, 31u16);
        let iri = "http://example.org/name";
        for order in [[&low, &high], [&high, &low]] {
            let codes = order.map(|code| (code, &prefix));
            let encoder = StatsIriEncoder::from_namespace_codes(codes, NsSplitMode::default());
            assert_eq!(encoder.encode(iri), Sid::new(low, "name"));
            assert_eq!(
                encoder.encode(iri),
                NamespaceTable::from_code_map(codes, NsSplitMode::default()).encode_iri(iri)
            );
        }
    }

    fn entry_with(datatypes: Vec<(u8, u64)>, observed_datatypes: Vec<u8>) -> IndexStats {
        IndexStats {
            graph_classes: None,
            flakes: 1,
            size: 10,
            properties: Some(vec![PropertyStatEntry {
                sid: (1, "p".to_string()),
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
                last_modified_t: 1,
                datatypes,
                observed_datatypes,
                historical_datatypes: vec![],
            }]),
            classes: None,
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        }
    }

    /// A property's flakes count once per class of their subject, graph by
    /// graph against that graph's own count, an untyped subject's facts in the
    /// denominator only. A graph without a class table leaves a property with
    /// facts there unknown, and every other property as it was.
    #[test]
    fn types_per_subject_edge_reads_each_graphs_class_table() {
        use crate::index_stats::{ClassPropertyUsage, GraphPropertyStatEntry, GraphStatsEntry};
        let (p, q) = (Sid::new(1, "p"), Sid::new(1, "q"));
        let usage = |property: &Sid, flakes: u64| ClassPropertyUsage {
            property_sid: property.clone(),
            datatypes: vec![(ValueTypeTag::JSON_LD_ID.as_u8(), flakes)],
            langs: vec![],
            ref_classes: vec![],
        };
        let class = |name: &str, usages: Vec<ClassPropertyUsage>| ClassStatEntry {
            class_sid: Sid::new(1, name),
            count: 1,
            properties: usages,
        };
        let held = |p_id: u32, count: u64| GraphPropertyStatEntry {
            p_id,
            count,
            ndv_values: 1,
            ndv_subjects: 1,
            last_modified_t: 1,
            datatypes: vec![],
            observed_datatypes: vec![],
            historical_datatypes: vec![],
            integers: None,
            values: None,
        };
        let graph =
            |g_id, props: Vec<GraphPropertyStatEntry>, classes: Option<Vec<ClassStatEntry>>| {
                GraphStatsEntry {
                    g_id,
                    flakes: 1,
                    size: 0,
                    properties: props.into(),
                    classes: classes.map(Into::into),
                }
            };
        let sids: Arc<[Sid]> = Arc::from(vec![p.clone(), q.clone(), Sid::new(1, "r")]);
        // Both derivations, the ledger-wide tables built as an index build
        // does: the union of the class tables, the property counts summed.
        let ratios = |graphs: Vec<GraphStatsEntry>| {
            let mut totals: HashMap<u32, u64> = HashMap::new();
            for prop in graphs.iter().flat_map(|g| g.properties.iter()) {
                *totals.entry(prop.p_id).or_insert(0) += prop.count;
            }
            let mut stats = entry_with(vec![], vec![]);
            stats.properties = Some(
                totals
                    .into_iter()
                    .map(|(p_id, count)| {
                        let sid = &sids[p_id as usize];
                        PropertyStatEntry {
                            sid: (sid.namespace_code, sid.name.to_string()),
                            count,
                            ndv_values: 1,
                            ndv_subjects: 1,
                            last_modified_t: 1,
                            datatypes: vec![],
                            observed_datatypes: vec![],
                            historical_datatypes: vec![],
                        }
                    })
                    .collect(),
            );
            stats.classes = crate::index_stats::union_per_graph_classes(&graphs);
            stats.graphs = Some(graphs);
            let wide = derive_types_per_subject_edge(&stats, &sids);
            let by_graph = derive_types_per_subject_edge_by_graph(&stats, &sids);
            assert_eq!(wide, by_graph, "the two derivations agree");
            (wide.get(&p).copied(), wide.get(&q).copied())
        };
        // Graph 0: three `p` facts on a subject of A and B, one untyped, and
        // one `q` fact on a B; graph 1: one `p` fact on an A.
        let tabled = || {
            vec![
                graph(
                    0,
                    vec![held(0, 4), held(1, 1)],
                    Some(vec![
                        class("A", vec![usage(&p, 3)]),
                        class("B", vec![usage(&p, 3), usage(&q, 1)]),
                    ]),
                ),
                graph(
                    1,
                    vec![held(0, 1)],
                    Some(vec![class("A", vec![usage(&p, 1)])]),
                ),
            ]
        };
        assert_eq!(ratios(tabled()), (Some(7.0 / 5.0), Some(1.0)));
        let mut untabled_p = tabled();
        untabled_p.push(graph(2, vec![held(0, 1)], None));
        assert_eq!(
            ratios(untabled_p),
            (None, Some(1.0)),
            "p has facts in an untabled graph"
        );
        let mut untabled_other = tabled();
        untabled_other.push(graph(2, vec![held(2, 5)], None));
        assert_eq!(
            ratios(untabled_other),
            (Some(7.0 / 5.0), Some(1.0)),
            "only r has facts there"
        );
        assert_eq!(
            TypesPerSubjectEdge::default().get(&p),
            None,
            "nothing attached"
        );

        // Per-graph tables in the statistics store, none here: the union
        // stands for every graph but the system graphs, which have none.
        let stored = |graphs: Vec<GraphStatsEntry>| {
            let mut totals: HashMap<u32, u64> = HashMap::new();
            for prop in graphs.iter().flat_map(|g| g.properties.iter()) {
                *totals.entry(prop.p_id).or_insert(0) += prop.count;
            }
            let mut stats = entry_with(vec![], vec![]);
            stats.properties = Some(
                totals
                    .into_iter()
                    .map(|(p_id, count)| {
                        let sid = &sids[p_id as usize];
                        PropertyStatEntry {
                            sid: (sid.namespace_code, sid.name.to_string()),
                            count,
                            ndv_values: 1,
                            ndv_subjects: 1,
                            last_modified_t: 1,
                            datatypes: vec![],
                            observed_datatypes: vec![],
                            historical_datatypes: vec![],
                        }
                    })
                    .collect(),
            );
            stats.classes = crate::index_stats::union_per_graph_classes(&graphs);
            stats.graphs = Some(
                graphs
                    .into_iter()
                    .map(|mut g| {
                        g.classes = None;
                        g
                    })
                    .collect(),
            );
            stats.class_placement = crate::index_stats::ClassPlacement::DetailInStore;
            let wide = derive_types_per_subject_edge(&stats, &sids);
            let by_graph = derive_types_per_subject_edge_by_graph(&stats, &sids);
            assert_eq!(wide, by_graph, "the two derivations agree");
            (wide.get(&p).copied(), wide.get(&q).copied())
        };
        let user_graphs = || {
            let mut graphs = tabled();
            graphs[1].g_id = crate::graph_registry::FIRST_USER_GRAPH_ID;
            graphs
        };
        assert_eq!(ratios(user_graphs()), (Some(7.0 / 5.0), Some(1.0)));
        assert_eq!(stored(user_graphs()), (Some(7.0 / 5.0), Some(1.0)));
        let mut in_txn_meta = user_graphs();
        in_txn_meta.push(graph(
            crate::graph_registry::TXN_META_GRAPH_ID,
            vec![held(0, 1)],
            None,
        ));
        assert_eq!(
            stored(in_txn_meta),
            (None, Some(1.0)),
            "p has facts in a system graph, which has no table"
        );
    }

    /// The ref-only flag is a soundness licence for the equijoin-filter fold, so
    /// it reads the observed-tag set — monotone under retraction — and not the
    /// `datatypes` counts, which the novelty merge can drive to zero for a tag
    /// whose data is still there.
    #[test]
    fn ref_only_reads_the_observed_tag_set_not_the_counts() {
        let ref_tag = ValueTypeTag::JSON_LD_ID.as_u8();
        let int_tag = ValueTypeTag::INTEGER.as_u8();
        let p = Sid::new(1, "p");

        // Counts say all-ref; the tag set remembers a literal. Not ref-only.
        let stats = entry_with(vec![(ref_tag, 5)], vec![int_tag, ref_tag]);
        assert_eq!(
            StatsView::from_db_stats(&stats).is_property_ref_only(&p),
            Some(false)
        );

        // Both agree it is all-ref.
        let stats = entry_with(vec![(ref_tag, 5)], vec![ref_tag]);
        assert_eq!(
            StatsView::from_db_stats(&stats).is_property_ref_only(&p),
            Some(true)
        );

        // No observed tags at all is "unknown", which must fail closed even
        // when the counts would have said all-ref.
        let stats = entry_with(vec![(ref_tag, 5)], vec![]);
        assert_eq!(
            StatsView::from_db_stats(&stats).is_property_ref_only(&p),
            Some(false)
        );
    }

    #[test]
    fn test_empty_stats() {
        let stats = IndexStats {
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
        let view = StatsView::from_db_stats(&stats);
        assert!(!view.has_property_stats());
        assert!(!view.has_class_stats());
    }

    #[test]
    fn test_property_lookup() {
        let stats = IndexStats {
            graph_classes: None,
            flakes: 100,
            size: 1000,
            properties: Some(vec![PropertyStatEntry {
                sid: (1, "name".to_string()),
                count: 50,
                ndv_values: 40,
                ndv_subjects: 45,
                last_modified_t: 10,
                datatypes: vec![],
                observed_datatypes: vec![],
                historical_datatypes: vec![],
            }]),
            classes: None,
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        let view = StatsView::from_db_stats(&stats);
        assert!(view.has_property_stats());

        let sid = Sid::new(1, "name");
        let prop = view.get_property(&sid).unwrap();
        assert_eq!(prop.count, 50);
        assert_eq!(prop.ndv_values, 40);
        assert_eq!(prop.ndv_subjects, 45);
    }

    #[test]
    fn test_class_lookup() {
        let class_sid = Sid::new(2, "Person");
        let stats = IndexStats {
            graph_classes: None,
            flakes: 100,
            size: 1000,
            properties: None,
            classes: Some(vec![ClassStatEntry {
                class_sid: class_sid.clone(),
                count: 25,
                properties: vec![],
            }]),
            graphs: None,
            historical_since_t: None,
            links: None,
            class_placement: Default::default(),
        };
        let view = StatsView::from_db_stats(&stats);
        assert!(view.has_class_stats());

        let count = view.get_class_count(&class_sid).unwrap();
        assert_eq!(count, 25);
    }

    const EX: &str = "http://example.org/";

    fn ex_snapshot() -> LedgerSnapshot {
        let mut snapshot = LedgerSnapshot::genesis("stats-view:main");
        snapshot
            .insert_namespace_code(100, EX.to_string())
            .expect("register ex namespace");
        snapshot
    }

    fn usage(property: &str, flakes: u64) -> crate::index_stats::ClassPropertyUsage {
        crate::index_stats::ClassPropertyUsage {
            property_sid: Sid::new(100, property),
            datatypes: vec![(ValueTypeTag::JSON_LD_ID.as_u8(), flakes)],
            langs: vec![],
            ref_classes: vec![],
        }
    }

    fn ex_property(name: &str, count: u64) -> PropertyStatEntry {
        PropertyStatEntry {
            sid: (100, name.to_string()),
            count,
            ndv_values: 0,
            ndv_subjects: 0,
            last_modified_t: 1,
            datatypes: vec![],
            observed_datatypes: vec![],
            historical_datatypes: vec![],
        }
    }

    /// Class lookups by IRI resolve through the snapshot's namespace table, the
    /// same way `LedgerSnapshot::encode_iri` does — including the bare-name
    /// EMPTY-namespace fallback — rather than through a prebuilt IRI map.
    #[test]
    fn class_count_by_iri_resolves_through_namespace_table() {
        let snapshot = ex_snapshot();
        let stats = Arc::new(IndexStats {
            classes: Some(vec![
                ClassStatEntry {
                    class_sid: Sid::new(fluree_vocab::namespaces::EMPTY, "Bare"),
                    count: 3,
                    properties: vec![],
                },
                ClassStatEntry {
                    class_sid: Sid::new(100, "Person"),
                    count: 25,
                    properties: vec![],
                },
            ]),
            ..Default::default()
        });
        let view = StatsView::from_db_stats_with_namespaces(&stats, &snapshot);

        assert_eq!(
            view.get_class_count_by_iri(&format!("{EX}Person")),
            Some(25)
        );
        assert_eq!(view.get_class_count_by_iri("Bare"), Some(3));
        assert_eq!(view.get_class_count_by_iri(&format!("{EX}Nobody")), None);
        assert_eq!(
            view.get_class_count_by_iri("http://unregistered.example/Person"),
            None,
            "an IRI in an unregistered namespace must not alias a registered class"
        );

        // A view built without a namespace table cannot resolve IRIs at all.
        assert_eq!(
            StatsView::from_db_stats(&stats).get_class_count_by_iri(&format!("{EX}Person")),
            None
        );
    }

    /// The coverage proof behind `rdf:type` elision reads the per-class
    /// property usage from the shared source stats. It must hold exactly when
    /// the class accounts for every flake of the predicate, and fail closed on
    /// anything it cannot prove.
    #[test]
    fn predicate_coverage_reads_class_usage_from_source() {
        let snapshot = ex_snapshot();
        let stats = Arc::new(IndexStats {
            properties: Some(vec![ex_property("knows", 10), ex_property("name", 10)]),
            classes: Some(vec![
                ClassStatEntry {
                    class_sid: Sid::new(100, "Org"),
                    count: 1,
                    properties: vec![usage("name", 4)],
                },
                ClassStatEntry {
                    class_sid: Sid::new(100, "Person"),
                    count: 10,
                    properties: vec![usage("knows", 10), usage("name", 6)],
                },
            ]),
            ..Default::default()
        });
        let mut view = StatsView::from_db_stats_with_namespaces(&stats, &snapshot);
        let knows = format!("{EX}knows");
        let name = format!("{EX}name");
        let person = format!("{EX}Person");
        let org = format!("{EX}Org");

        assert!(
            !view.predicate_subjects_all_in_class_by_iri(&knows, &person),
            "never licensed without the current-state vouch"
        );

        view.class_coverage_trustworthy = true;
        assert!(view.predicate_subjects_all_in_class_by_iri(&knows, &person));
        assert!(
            !view.predicate_subjects_all_in_class_by_iri(&name, &person),
            "Person contributes 6 of 10 name flakes"
        );
        assert!(!view.predicate_subjects_all_in_class_by_iri(&knows, &org));
        assert!(!view.predicate_subjects_all_in_class_by_iri(&knows, &format!("{EX}Nobody")));
        assert!(!view.predicate_subjects_all_in_class_by_iri(&format!("{EX}unknown"), &person));
    }
}
