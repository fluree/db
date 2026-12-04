//! Planner statistics for a dataset whose graphs come from more than one
//! ledger.
//!
//! One ledger's statistics describe every graph a query over that ledger can
//! name, so such a query plans from them alone
//! ([`crate::stats_cache::cached_stats_view_for_db`]). A dataset that spans
//! ledgers cannot: the primary ledger's statistics say nothing about another
//! ledger's graphs, and a predicate absent from the primary reads as absent
//! everywhere. A `GRAPH ?g` block over another ledger's predicate was then
//! estimated empty, ranked first and ran unseeded over the whole named graph.
//!
//! [`dataset_stats_view`] gives such a dataset statistics per scope:
//!
//! - the default graph: the primary's view, as before, with its estimates
//!   merged with the other default members' when the default graph is a union
//!   of several ledgers;
//! - `GRAPH <name>`: the statistics of the ledger the member is a graph of;
//! - `GRAPH ?g`: every named member's, merged.
//!
//! Every view is keyed in the primary's encoding, which the query was lowered
//! against. Only estimates move: the soundness licences the planner reads
//! (ref-only flags, observed datatypes, class coverage) stay the primary's,
//! and the scope views carry none. A member whose statistics cannot speak for
//! it (a graph source, or a ledger with no statistics) leaves its scope
//! undecided: the planner estimates `GRAPH <iri>` over it as it did before,
//! and `GRAPH ?g` as `GRAPH <iri>`, an "empty" verdict demoted to unknown.

use crate::dataset::{DataSet, GraphRef, MemberKind};
use crate::stats_cache::cached_stats_view_for_db;
use fluree_db_core::{
    FlakeValue, GraphDbRef, GraphScopeStats, LedgerSnapshot, PropertyStatData, Sid,
    StatsIriEncoder, StatsView,
};
use std::collections::HashMap;
use std::sync::Arc;

/// One member's statistics: those of the ledger it is a graph of, and the
/// snapshot whose encoding keys them.
struct Member<'s> {
    view: Arc<StatsView>,
    snapshot: &'s LedgerSnapshot,
}

/// The statistics to plan a query over `dataset` from, a dataset that spans
/// ledgers, given `primary`, the view of its primary graph `db`. See the
/// [module docs](self).
pub(crate) fn dataset_stats_view<'d>(
    db: GraphDbRef<'_>,
    primary: Option<Arc<StatsView>>,
    dataset: &DataSet<'d>,
) -> Option<Arc<StatsView>> {
    let primary = primary?;
    let member = |graph: &GraphRef<'d>| member_stats(db, &primary, graph);
    let default: Vec<Option<Member<'d>>> = dataset.default_graphs().iter().map(member).collect();
    // Held in maps, so ordered here: by name, the named graphs first.
    let by_name = |graphs: Vec<(Arc<str>, Option<Member<'d>>)>| {
        let mut graphs = graphs;
        graphs.sort_by(|(a, _), (b, _)| a.cmp(b));
        graphs
    };
    let mut named = by_name(
        dataset
            .named_graphs_iter()
            .map(|(name, graph)| (Arc::clone(name), member(graph)))
            .collect(),
    );
    let enumerated = named.len();
    named.extend(by_name(
        dataset
            .named_graph_aliases_iter()
            .map(|(name, graph)| (Arc::clone(name), member(graph)))
            .collect(),
    ));

    static CACHE: DatasetStatsCache = DatasetStatsCache::new();
    let key = CacheKey {
        primary: Arc::clone(&primary),
        default: default
            .iter()
            .map(|m| m.as_ref().map(|m| Arc::clone(&m.view)))
            .collect(),
        named: named
            .iter()
            .map(|(name, m)| (Arc::clone(name), m.as_ref().map(|m| Arc::clone(&m.view))))
            .collect(),
        enumerated,
    };
    Some(CACHE.get_or_build(key, || {
        Arc::new(build(db.snapshot, &primary, &default, &named, enumerated))
    }))
}

/// `graph`'s statistics, or `None` when none can speak for it.
fn member_stats<'g>(
    db: GraphDbRef<'_>,
    primary: &Arc<StatsView>,
    graph: &GraphRef<'g>,
) -> Option<Member<'g>> {
    if graph.kind == MemberKind::GraphSource {
        return None;
    }
    // A member read at the primary's snapshot and time is described by the
    // primary's own view: a ledger's view covers all of its graphs.
    let view = if std::ptr::eq(graph.snapshot, db.snapshot) && graph.to_t == db.t {
        Arc::clone(primary)
    } else {
        let store = crate::context::ExecutionContext::extract_binary_store(graph.snapshot);
        cached_stats_view_for_db(
            GraphDbRef::new(graph.snapshot, graph.g_id, graph.overlay, graph.to_t),
            store.as_ref(),
            false,
        )?
    };
    // No statistics at all says nothing about what the member holds.
    view.has_property_stats().then_some(Member {
        view,
        snapshot: graph.snapshot,
    })
}

fn build(
    to: &LedgerSnapshot,
    primary: &Arc<StatsView>,
    default: &[Option<Member<'_>>],
    named: &[(Arc<str>, Option<Member<'_>>)],
    enumerated: usize,
) -> StatsView {
    // Each distinct member view is re-keyed once, however many members share
    // it (several graphs of one ledger share that ledger's view).
    let mut rekeyed: Vec<(Arc<StatsView>, Arc<StatsView>)> = Vec::new();
    let mut in_primary_keys = |m: &Member<'_>| -> Arc<StatsView> {
        if Arc::ptr_eq(&m.view, primary) {
            return Arc::clone(primary);
        }
        if let Some((_, done)) = rekeyed.iter().find(|(raw, _)| Arc::ptr_eq(raw, &m.view)) {
            return Arc::clone(done);
        }
        let done = Arc::new(rekey_estimates(&m.view, m.snapshot, to));
        rekeyed.push((Arc::clone(&m.view), Arc::clone(&done)));
        done
    };

    // The default graph: a union of several ledgers' graphs is estimated from
    // all of them, unless one cannot speak for itself.
    let mut view = (**primary).clone();
    if let Some(members) = default
        .iter()
        .map(Option::as_ref)
        .collect::<Option<Vec<_>>>()
    {
        let views = distinct(members.into_iter().map(&mut in_primary_keys).collect());
        if views.len() > 1 {
            let merged = merged_estimates(&views, to);
            view.properties = merged.properties;
            view.properties_by_iri = merged.properties_by_iri;
            view.classes = merged.classes;
            view.links = merged.links;
            view.value_counts = merged.value_counts;
        }
    }

    let mut scopes = GraphScopeStats {
        primary: Arc::clone(primary),
        ..GraphScopeStats::default()
    };
    let mut every_named: Option<Vec<Arc<StatsView>>> = Some(Vec::new());
    for (i, (name, member)) in named.iter().enumerate() {
        let scope = member.as_ref().map(&mut in_primary_keys);
        if i < enumerated {
            match (&scope, every_named.as_mut()) {
                (Some(scope), Some(all)) => all.push(Arc::clone(scope)),
                _ => every_named = None,
            }
        }
        if let Some(scope) = scope {
            scopes.named.entry(Arc::clone(name)).or_insert(scope);
        }
    }
    scopes.any_named =
        every_named
            .filter(|all| !all.is_empty())
            .map(|all| match distinct(all).as_slice() {
                [one] => Arc::clone(one),
                several => Arc::new(merged_estimates(several, to)),
            });
    view.graph_scopes = Some(Arc::new(scopes));
    view
}

/// `views` with repeats of one view removed, in first-seen order.
fn distinct(views: Vec<Arc<StatsView>>) -> Vec<Arc<StatsView>> {
    let mut out: Vec<Arc<StatsView>> = Vec::with_capacity(views.len());
    for view in views {
        if !out.iter().any(|seen| Arc::ptr_eq(seen, &view)) {
            out.push(view);
        }
    }
    out
}

/// The estimates of `view`, a view keyed in `from`'s encoding, keyed in
/// `to`'s: each key decoded to its IRI and encoded again. A key `from`
/// cannot decode is dropped, which reads as unknown, never as absent, since a
/// view with any property statistics says so only of what it holds.
fn rekey_estimates(view: &StatsView, from: &LedgerSnapshot, to: &LedgerSnapshot) -> StatsView {
    let key = |sid: &Sid| from.decode_sid(sid).and_then(|iri| to.encode_iri(&iri));
    let mut out = StatsView {
        properties_by_iri: view.properties_by_iri.clone(),
        iri_encoder: Some(StatsIriEncoder::from_snapshot(to)),
        ..StatsView::default()
    };
    for (sid, data) in &view.properties {
        if let Some(k) = key(sid) {
            add_property(&mut out.properties, k, *data);
        }
    }
    for (sid, count) in &view.classes {
        if let Some(k) = key(sid) {
            *out.classes.entry(k).or_default() += count;
        }
    }
    out.links = view.links.as_ref().map(|links| {
        let mut out: HashMap<Sid, u64> = HashMap::with_capacity(links.len());
        for (sid, count) in links {
            if let Some(k) = key(sid) {
                *out.entry(k).or_default() += count;
            }
        }
        out
    });
    out.value_counts = view.value_counts.as_ref().map(|tables| {
        let mut out: fluree_db_core::stats_view::ValueCountsByPredicate =
            HashMap::with_capacity(tables.len());
        for (p, values) in tables.iter() {
            let Some(p) = key(p) else { continue };
            let table = out.entry(p).or_default();
            for (value, count) in values {
                let value = match value {
                    FlakeValue::Ref(sid) => match key(sid) {
                        Some(k) => FlakeValue::Ref(k),
                        None => continue,
                    },
                    other => other.clone(),
                };
                *table.entry(value).or_default() += count;
            }
        }
        Arc::new(out)
    });
    out
}

/// The estimates of `views`, all keyed in `to`'s encoding, for the union of
/// what they describe: counts add, and so do distinct counts, which bounds
/// the union's from above. A predicate keeps value tables only when every
/// view holding it has one, so a value no table counts is never read as
/// absent.
fn merged_estimates(views: &[Arc<StatsView>], to: &LedgerSnapshot) -> StatsView {
    let mut out = StatsView {
        iri_encoder: Some(StatsIriEncoder::from_snapshot(to)),
        ..StatsView::default()
    };
    for view in views {
        for (sid, data) in &view.properties {
            add_property(&mut out.properties, sid.clone(), *data);
        }
        for (iri, data) in &view.properties_by_iri {
            add_property(&mut out.properties_by_iri, Arc::clone(iri), *data);
        }
        for (sid, count) in &view.classes {
            *out.classes.entry(sid.clone()).or_default() += count;
        }
    }
    out.links = views
        .iter()
        .map(|view| view.links.as_ref())
        .collect::<Option<Vec<_>>>()
        .map(|all| {
            let mut out: HashMap<Sid, u64> = HashMap::new();
            for links in all {
                for (sid, count) in links {
                    *out.entry(sid.clone()).or_default() += count;
                }
            }
            out
        });
    let mut tables: fluree_db_core::stats_view::ValueCountsByPredicate = HashMap::new();
    'predicates: for p in out.properties.keys() {
        let mut table: HashMap<FlakeValue, u64> = HashMap::new();
        for view in views {
            if view.get_property(p).is_none() {
                continue;
            }
            let Some(own) = view.value_counts.as_deref().and_then(|t| t.get(p)) else {
                continue 'predicates;
            };
            for (value, count) in own {
                *table.entry(value.clone()).or_default() += count;
            }
        }
        tables.insert(p.clone(), table);
    }
    out.value_counts = (!tables.is_empty()).then(|| Arc::new(tables));
    out
}

fn add_property<K: std::hash::Hash + Eq>(
    into: &mut HashMap<K, PropertyStatData>,
    key: K,
    data: PropertyStatData,
) {
    into.entry(key)
        .and_modify(|sum| {
            sum.count = sum.count.saturating_add(data.count);
            sum.ndv_values = sum.ndv_values.saturating_add(data.ndv_values);
            sum.ndv_subjects = sum.ndv_subjects.saturating_add(data.ndv_subjects);
        })
        .or_insert(data);
}

/// What a dataset's statistics were built from: the member views by
/// identity, held so that no address is reused while the entry lives.
struct CacheKey {
    primary: Arc<StatsView>,
    default: Vec<Option<Arc<StatsView>>>,
    named: Vec<(Arc<str>, Option<Arc<StatsView>>)>,
    enumerated: usize,
}

impl CacheKey {
    fn same(&self, other: &Self) -> bool {
        let same_view = |a: &Option<Arc<StatsView>>, b: &Option<Arc<StatsView>>| match (a, b) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        Arc::ptr_eq(&self.primary, &other.primary)
            && self.enumerated == other.enumerated
            && self.default.len() == other.default.len()
            && self
                .default
                .iter()
                .zip(&other.default)
                .all(|(a, b)| same_view(a, b))
            && self.named.len() == other.named.len()
            && self
                .named
                .iter()
                .zip(&other.named)
                .all(|((na, a), (nb, b))| na == nb && same_view(a, b))
    }
}

/// The last few datasets' statistics, most recent last. Member views are
/// rebuilt when their ledger changes, so an entry is reused exactly while
/// every member is unchanged; re-keying a ledger's view on every query would
/// cost the size of its class table. Held by what the views weigh, counting
/// the member views an entry keeps alive: a composite over
/// [`DatasetStatsCache::MAX_BYTES`] is built per query instead.
struct DatasetStatsCache {
    slots: parking_lot::Mutex<Vec<CacheSlot>>,
    capacity: usize,
    max_bytes: usize,
}

struct CacheSlot {
    key: CacheKey,
    view: Arc<StatsView>,
    bytes: usize,
}

impl DatasetStatsCache {
    const CAPACITY: usize = 64;
    /// Beyond this an entry isn't kept, and together they stay within it.
    const MAX_BYTES: usize = 64 << 20;

    const fn new() -> Self {
        Self {
            slots: parking_lot::Mutex::new(Vec::new()),
            capacity: Self::CAPACITY,
            max_bytes: Self::MAX_BYTES,
        }
    }

    fn get_or_build(
        &self,
        key: CacheKey,
        build: impl FnOnce() -> Arc<StatsView>,
    ) -> Arc<StatsView> {
        {
            let mut slots = self.slots.lock();
            if let Some(pos) = slots.iter().position(|slot| slot.key.same(&key)) {
                let hit = slots.remove(pos);
                let view = Arc::clone(&hit.view);
                slots.push(hit);
                return view;
            }
        }
        let view = build();
        let bytes = key.bytes() + composite_bytes(&view);
        if bytes > self.max_bytes {
            return view;
        }
        let mut slots = self.slots.lock();
        let mut held: usize = slots.iter().map(|slot| slot.bytes).sum();
        while slots.len() >= self.capacity || held + bytes > self.max_bytes {
            held -= slots.remove(0).bytes;
        }
        slots.push(CacheSlot {
            key,
            view: Arc::clone(&view),
            bytes,
        });
        view
    }
}

/// A composite view's own weight: its default-graph maps and its scopes'.
fn composite_bytes(view: &StatsView) -> usize {
    let scopes = view.graph_scopes.as_deref().map_or(0, |scopes| {
        scopes
            .named
            .values()
            .chain(scopes.any_named.iter())
            .map(|scope| scope.byte_size())
            .sum()
    });
    view.byte_size() + scopes
}

impl CacheKey {
    /// The weight of the member views an entry keeps alive.
    fn bytes(&self) -> usize {
        let members = self
            .default
            .iter()
            .flatten()
            .chain(self.named.iter().filter_map(|(_, view)| view.as_ref()));
        std::iter::once(&self.primary)
            .chain(members)
            .map(|view| view.byte_size())
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NS: &str = "http://example.org/ns/";
    const OTHER: &str = "http://other.example/";

    fn snapshot(id: &str, codes: &[(u16, &str)]) -> LedgerSnapshot {
        let mut snapshot = LedgerSnapshot::genesis(id);
        for (code, prefix) in codes {
            snapshot
                .insert_namespace_code(*code, (*prefix).to_string())
                .expect("a fresh code");
        }
        snapshot
    }

    fn property(count: u64) -> PropertyStatData {
        PropertyStatData {
            count,
            ndv_values: count,
            ndv_subjects: count,
        }
    }

    fn key(primary: &Arc<StatsView>, named: &[(&str, &Arc<StatsView>)]) -> CacheKey {
        CacheKey {
            primary: Arc::clone(primary),
            default: Vec::new(),
            named: named
                .iter()
                .map(|(name, view)| (Arc::from(*name), Some(Arc::clone(view))))
                .collect(),
            enumerated: named.len(),
        }
    }

    fn cache(capacity: usize, max_bytes: usize) -> DatasetStatsCache {
        DatasetStatsCache {
            slots: parking_lot::Mutex::new(Vec::new()),
            capacity,
            max_bytes,
        }
    }

    /// The composite is rebuilt exactly when some member's view is a
    /// different one, and one too heavy to keep is built every time.
    #[test]
    fn a_composite_is_kept_while_its_members_stand() {
        let built = std::cell::Cell::new(0);
        let build = || {
            built.set(built.get() + 1);
            Arc::new(StatsView::default())
        };
        let primary = Arc::new(StatsView::default());
        let (labels, other) = (
            Arc::new(StatsView::default()),
            Arc::new(StatsView::default()),
        );

        let kept = cache(2, usize::MAX);
        let first = kept.get_or_build(key(&primary, &[("labels", &labels)]), build);
        let again = kept.get_or_build(key(&primary, &[("labels", &labels)]), build);
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(built.get(), 1);
        kept.get_or_build(key(&primary, &[("labels", &other)]), build);
        kept.get_or_build(key(&primary, &[("other", &labels)]), build);
        assert_eq!(built.get(), 3, "another view, or name, is another dataset");
        assert_eq!(kept.slots.lock().len(), 2, "the oldest entry makes room");

        let bare = cache(2, 0);
        bare.get_or_build(key(&primary, &[]), build);
        bare.get_or_build(key(&primary, &[]), build);
        assert_eq!(built.get(), 5);
        assert!(bare.slots.lock().is_empty());
    }

    /// Another ledger codes the same namespace differently, and holds one the
    /// primary has no code for. Its statistics are read under the keys the
    /// primary's encoding gives each IRI, which is how a query lowered
    /// against the primary names them.
    #[test]
    fn another_ledgers_statistics_are_keyed_in_the_primary_encoding() {
        let primary = snapshot("primary:main", &[(500, NS)]);
        let other = snapshot("other:main", &[(700, NS), (701, OTHER)]);
        let mut view = StatsView::default();
        view.properties.insert(Sid::new(700, "label"), property(40));
        view.properties.insert(Sid::new(701, "note"), property(3));
        view.classes.insert(Sid::new(700, "Label"), 40);
        view.value_counts = Some(Arc::new(HashMap::from([(
            Sid::new(700, "kind"),
            HashMap::from([
                (FlakeValue::Ref(Sid::new(700, "Gold")), 2),
                (FlakeValue::Long(7), 5),
            ]),
        )])));

        let rekeyed = rekey_estimates(&view, &other, &primary);
        assert_eq!(
            rekeyed.get_property(&Sid::new(500, "label")).unwrap().count,
            40
        );
        let note = primary.encode_iri(&format!("{OTHER}note")).unwrap();
        assert_eq!(rekeyed.get_property(&note).unwrap().count, 3);
        assert!(rekeyed.get_property(&Sid::new(700, "label")).is_none());
        assert_eq!(rekeyed.get_class_count(&Sid::new(500, "Label")), Some(40));
        let kind = Sid::new(500, "kind");
        assert_eq!(
            rekeyed.value_count(&kind, &FlakeValue::Ref(Sid::new(500, "Gold"))),
            Some(2)
        );
        assert_eq!(rekeyed.value_count(&kind, &FlakeValue::Long(7)), Some(5));
        // The by-IRI accessors resolve through the primary's encoding too.
        assert_eq!(
            rekeyed.get_class_count_by_iri(&format!("{NS}Label")),
            Some(40)
        );
    }

    /// A union is estimated from every member: counts add. A predicate
    /// keeps value tables only when each member holding it has one, so a
    /// value counted nowhere is never read as no rows.
    #[test]
    fn a_union_adds_its_members_estimates() {
        let primary = snapshot("primary:main", &[(500, NS)]);
        let label = Sid::new(500, "label");
        let kind = Sid::new(500, "kind");
        let mut a = StatsView::default();
        a.properties.insert(label.clone(), property(10));
        a.properties.insert(kind.clone(), property(4));
        a.value_counts = Some(Arc::new(HashMap::from([(
            kind.clone(),
            HashMap::from([(FlakeValue::Long(7), 4)]),
        )])));
        let mut b = StatsView::default();
        b.properties.insert(label.clone(), property(5));
        b.properties.insert(kind.clone(), property(6));

        let merged = merged_estimates(&[Arc::new(a.clone()), Arc::new(b)], &primary);
        assert_eq!(merged.get_property(&label).unwrap().count, 15);
        assert_eq!(merged.get_property(&kind).unwrap().ndv_subjects, 10);
        assert_eq!(merged.value_count(&kind, &FlakeValue::Long(7)), None);

        let mut c = StatsView::default();
        c.properties.insert(label.clone(), property(1));
        let merged = merged_estimates(&[Arc::new(a), Arc::new(c)], &primary);
        assert_eq!(merged.value_count(&kind, &FlakeValue::Long(7)), Some(4));
    }
}
