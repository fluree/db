//! Dataset types for multi-graph query execution
//!
//! This module provides the runtime dataset types used by the query executor
//! when querying across multiple graphs (SPARQL datasets).
//!
//! Key types:
//! - [`GraphRef`]: A borrowed reference to a single graph (db + overlay + time bounds)
//! - [`PolicySource`]: The graph a view policy was built for
//! - [`MemberKind`]: Whether a graph reads a ledger's index or a graph source
//! - [`DataSet`]: An immutable collection of default and named graphs
//! - [`ActiveGraph`]: Enum indicating which graph(s) are currently active for scanning
//!
//! # Architecture
//!
//! `DataSet` is **immutable** - active graph state is stored in `ExecutionContext`,
//! not here. This avoids borrow/clone issues when switching graphs during GRAPH
//! pattern evaluation.
//!
//! Graph names are stored as `Arc<str>` (IRI strings), not `Sid`, because graph
//! identifiers may not be encodable via any single DB's namespace table.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use fluree_db_core::ids::GraphId;
use fluree_db_core::{LedgerId, LedgerSnapshot, OverlayProvider, DEFAULT_GRAPH_ID};

use crate::policy::QueryPolicyEnforcer;

/// What a graph the caller loaded reads: a ledger's own index, or a graph
/// source whose rows come from a provider.
///
/// The executor asks the R2RML provider whether a graph is a mapped graph
/// source only when its kind leaves that open. A [`Native`](Self::Native)
/// graph is never looked up, so a query over ledgers does not depend on the
/// graph-source registry being reachable, and a lookup that does run and fails
/// fails the query instead of reading a graph source as an empty graph.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemberKind {
    /// The caller did not say. The executor asks the provider, as it does for
    /// a graph source.
    #[default]
    Unclassified,
    /// A ledger graph, read from its snapshot and novelty. Never looked up as
    /// a graph source.
    Native,
    /// A graph source's own data. The executor asks the provider whether it is
    /// mapped.
    GraphSource,
    /// A system graph a graph source keeps beside its data. It is read from
    /// the source's own snapshot, never through the provider, and shares the
    /// source's id without being the source.
    SourceSystemGraph,
}

impl MemberKind {
    /// Whether a graph of this kind may be read through the R2RML provider,
    /// so the provider is asked whether it is mapped.
    pub fn may_be_mapped(self) -> bool {
        match self {
            Self::Unclassified | Self::GraphSource => true,
            Self::Native | Self::SourceSystemGraph => false,
        }
    }
}

/// The graph source a graph name spells the address of, as the source's id,
/// and whether the name pins a time. `None` for a name that is no ledger
/// address (an `http` IRI), or that selects a graph other than a ledger's
/// default one. One parse for every reader that turns a written graph name
/// into a source id, so each spelling of a source's address (`gs`, `gs:main`,
/// `urn:fluree:gs:main`, `gs@snapshot:…`) names the same source.
pub fn addressed_source(name: &str) -> Option<(LedgerId, bool)> {
    let address = fluree_db_core::LedgerRef::parse(name).ok()?;
    if !address.graph().is_default() {
        return None;
    }
    let pinned = address.at().is_some();
    Some((address.into_id(), pinned))
}

/// The graph a view policy was built for, named by what that graph reads.
///
/// An id alone does not say it: a graph source and the system graphs beside it
/// share one. So the name is made from a graph's kind and id together
/// ([`GraphRef::policy_source`], and the view's own for the query it runs), and
/// a reader of a graph source asks [`Self::is_graph_source`] whether the policy
/// in force is that source's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicySource {
    kind: MemberKind,
    id: Arc<str>,
}

impl PolicySource {
    /// The policy of the graph of kind `kind` whose id is `id`.
    pub fn new(kind: MemberKind, id: Arc<str>) -> Self {
        Self { kind, id }
    }

    /// Whether this is the policy of graph source `id`'s own data. `id` may
    /// be spelled as a query spells it: the provider reads `gs` and `gs:main`
    /// as one source.
    pub fn is_graph_source(&self, id: &str) -> bool {
        self.kind.may_be_mapped()
            && (self.id.as_ref() == id
                || LedgerId::parse(id).is_ok_and(|id| id.as_str() == self.id.as_ref()))
    }
}

/// The view policy a dataset member is read under.
///
/// Each state has one meaning, which the execution context resolves the same
/// way at any `GRAPH` scope depth (`ExecutionContext::member_policy`), so no
/// reader decides for itself what a member without an enforcer reads under.
#[derive(Clone, Default)]
pub enum MemberPolicy {
    /// The query's own policy: the one the query was built with, never an
    /// enclosing `GRAPH` scope's. What a member a caller adds without deciding
    /// its policy reads under ([`GraphRef::new`]).
    #[default]
    Inherit,
    /// This enforcer, built for the member.
    Own(Arc<QueryPolicyEnforcer>),
    /// No view policy governs the member: it is read unfiltered, whatever
    /// policy the query or an enclosing scope runs under. For a builder that
    /// applied the member's governance and found no policy.
    Unrestricted,
}

impl MemberPolicy {
    /// A member whose governance its builder applied: its enforcer, or
    /// [`Unrestricted`](Self::Unrestricted) when that found none.
    pub fn governed(enforcer: Option<Arc<QueryPolicyEnforcer>>) -> Self {
        enforcer.map_or(Self::Unrestricted, Self::Own)
    }

    /// The member's own enforcer, if it has one.
    pub fn own(&self) -> Option<&Arc<QueryPolicyEnforcer>> {
        match self {
            Self::Own(enforcer) => Some(enforcer),
            Self::Inherit | Self::Unrestricted => None,
        }
    }
}

impl fmt::Debug for MemberPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inherit => f.write_str("Inherit"),
            Self::Own(enforcer) => write!(f, "Own(root: {})", enforcer.is_root()),
            Self::Unrestricted => f.write_str("Unrestricted"),
        }
    }
}

/// Reference to a single graph view (borrowed, for execution)
///
/// Contains all the information needed to scan a single graph:
/// - The database (index storage)
/// - The overlay provider (novelty layer)
/// - Time bounds for the query
/// - Ledger ID for provenance tracking in multi-ledger joins
/// - Optional policy enforcer for per-graph policy enforcement
///
/// # Per-Graph Policy
///
/// Each graph in a dataset can have its own policy enforcer, supporting
/// the "wrap-first, then compose" model where individual views are
/// policy-wrapped before being assembled into a dataset.
pub struct GraphRef<'a> {
    /// The database snapshot for this graph
    pub snapshot: &'a LedgerSnapshot,
    /// Graph ID to query within the snapshot
    ///
    /// - 0: default graph
    /// - 1: txn-meta graph
    /// - 2+: user-defined named graphs
    pub g_id: GraphId,
    /// Overlay provider (novelty) - NOT optional, LedgerState always has novelty
    pub overlay: &'a dyn OverlayProvider,
    /// Target transaction time for this graph
    pub to_t: i64,
    /// Ledger ID for provenance tracking (e.g., "orders:main", "customers:main")
    ///
    /// Used when creating `Binding::IriMatch` in multi-ledger mode to track
    /// which ledger a SID came from. This enables correct re-encoding when
    /// joining across ledgers with different namespace tables.
    pub ledger_id: Arc<str>,
    /// The view policy this graph is read under ([`MemberPolicy`]), so the
    /// members of one dataset can each carry their own.
    pub policy: MemberPolicy,
    /// What this graph reads, when the caller that loaded it knows.
    pub kind: MemberKind,
}

impl<'a> GraphRef<'a> {
    /// Create a new graph reference
    ///
    /// # Arguments
    ///
    /// * `snapshot` - The database snapshot for this graph
    /// * `overlay` - Overlay provider (novelty layer)
    /// * `to_t` - Target transaction time
    /// * `ledger_id` - Ledger ID for provenance tracking (e.g., "orders:main")
    pub fn new(
        snapshot: &'a LedgerSnapshot,
        g_id: GraphId,
        overlay: &'a dyn OverlayProvider,
        to_t: i64,
        ledger_id: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            snapshot,
            g_id,
            overlay,
            to_t,
            ledger_id: ledger_id.into(),
            policy: MemberPolicy::Inherit,
            kind: MemberKind::Unclassified,
        }
    }

    /// Create a new graph reference with a policy enforcer
    ///
    /// # Arguments
    ///
    /// * `snapshot` - The database snapshot for this graph
    /// * `overlay` - Overlay provider (novelty layer)
    /// * `to_t` - Target transaction time
    /// * `ledger_id` - Ledger ID for provenance tracking
    /// * `policy_enforcer` - Policy enforcer for this graph
    pub fn with_policy(
        snapshot: &'a LedgerSnapshot,
        g_id: GraphId,
        overlay: &'a dyn OverlayProvider,
        to_t: i64,
        ledger_id: impl Into<Arc<str>>,
        policy_enforcer: Arc<QueryPolicyEnforcer>,
    ) -> Self {
        Self {
            snapshot,
            g_id,
            overlay,
            to_t,
            ledger_id: ledger_id.into(),
            policy: MemberPolicy::Own(policy_enforcer),
            kind: MemberKind::Unclassified,
        }
    }

    /// Create a graph reference using the db's address as the ledger ID
    ///
    /// Convenience method when the db's address is the appropriate identifier.
    pub fn from_db(
        snapshot: &'a LedgerSnapshot,
        overlay: &'a dyn OverlayProvider,
        to_t: i64,
    ) -> Self {
        Self {
            snapshot,
            g_id: 0,
            overlay,
            to_t,
            ledger_id: Arc::from(snapshot.ledger_id.as_str()),
            policy: MemberPolicy::Inherit,
            kind: MemberKind::Unclassified,
        }
    }

    /// Record what this graph reads (see [`MemberKind`]).
    pub fn with_kind(mut self, kind: MemberKind) -> Self {
        self.kind = kind;
        self
    }

    /// Record the view policy this graph is read under (see [`MemberPolicy`]).
    pub fn with_member_policy(mut self, policy: MemberPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// The graph a policy built for this graph governs (see [`PolicySource`]).
    pub fn policy_source(&self) -> PolicySource {
        // Only a source's default graph is its data, whatever kind the caller
        // gave another of its graphs.
        let kind = if self.may_be_mapped() || !self.kind.may_be_mapped() {
            self.kind
        } else {
            MemberKind::SourceSystemGraph
        };
        PolicySource::new(kind, Arc::clone(&self.ledger_id))
    }

    /// Whether this graph may be read through the R2RML provider: a graph of
    /// a kind that may be mapped, and the default one, which is the only graph
    /// a mapping fills.
    pub fn may_be_mapped(&self) -> bool {
        self.kind.may_be_mapped() && self.g_id == DEFAULT_GRAPH_ID
    }

    /// Whether this graph carries a non-root view policy of its own. A member
    /// that inherits the query's policy answers no: the query's own enforcer
    /// reports that one.
    pub fn has_policy(&self) -> bool {
        self.policy.own().is_some_and(|e| !e.is_root())
    }
}

impl fmt::Debug for GraphRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphRef")
            .field("db", &"<LedgerSnapshot>")
            .field("overlay", &"<dyn OverlayProvider>")
            .field("to_t", &self.to_t)
            .field("ledger_id", &self.ledger_id)
            .field("policy", &self.policy)
            .field("kind", &self.kind)
            .finish()
    }
}

/// Runtime dataset for query execution (borrowed references)
///
/// `fluree-db-query` receives this from `fluree-db-api` after ledger resolution.
///
/// # Important
///
/// `DataSet` is **immutable**. Active graph state (`ActiveGraph::Default` or
/// `ActiveGraph::Named(iri)`) is stored in `ExecutionContext`, not here.
/// This avoids borrow/clone issues and makes `with_active_graph()` trivial.
///
/// Construct via `DataSet::new()` and add graphs with `with_default_graph` and `with_named_graph`.
#[derive(Debug)]
pub struct DataSet<'a> {
    /// Default graphs - unioned for non-GRAPH patterns
    default_graphs: Vec<GraphRef<'a>>,
    /// Named graphs keyed by IRI string (not Sid)
    named_graphs: HashMap<Arc<str>, GraphRef<'a>>,
    /// Further names for graphs, addressable by `GRAPH <name>` but not
    /// enumerated by `GRAPH ?g`, so one graph never binds `?g` twice.
    named_graph_aliases: HashMap<Arc<str>, GraphRef<'a>>,
    /// Whether the query named this dataset (`FROM` / `FROM NAMED`). A
    /// ledger's union default graph is not named by the query; see
    /// [`Self::implicit`].
    explicit: bool,
    /// Reads any other name as one of the above
    /// ([`DataSet::with_name_resolver`]).
    name_resolver: Option<GraphNameResolver<'a>>,
    /// The ledgers of the graphs above, kept as they are added: a `BIND` asks
    /// [`Self::spans_multiple_ledgers`] per row.
    ledgers: LedgerOrder,
}

/// A ledger of a dataset, as its place in the dataset's [`LedgerOrder`]: a
/// binding carries it for the price of an integer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HomeLedger(u16);

/// The distinct ledgers of a dataset in id order, which is the same whatever
/// order its graphs were added in: the executor writes a [`HomeLedger`] by it
/// and the formatter reads one back.
#[derive(Debug, Clone, Default)]
pub struct LedgerOrder(Vec<Arc<str>>);

impl LedgerOrder {
    /// Add `ledger_id`, if it is not here yet.
    pub fn add(&mut self, ledger_id: &Arc<str>) {
        if let Err(at) = self.0.binary_search(ledger_id) {
            self.0.insert(at, Arc::clone(ledger_id));
        }
    }

    /// `ledger_id`'s place, or `None` for a ledger the dataset does not hold.
    pub fn home(&self, ledger_id: &str) -> Option<HomeLedger> {
        let at = self
            .0
            .binary_search_by(|l| l.as_ref().cmp(ledger_id))
            .ok()?;
        u16::try_from(at).ok().map(HomeLedger)
    }

    /// The ledger at `home`.
    pub fn ledger(&self, home: HomeLedger) -> Option<&Arc<str>> {
        self.0.get(usize::from(home.0))
    }
}

/// Reads a `GRAPH` name no member is keyed by as the key of the member it
/// names. An update's WHERE reads `GRAPH <iri>` through the ledger's
/// graph-position table this way, and a query's dataset reads another
/// spelling of a member's name (`L:main@t:2` for `L@t:2`), so every spelling of
/// a graph's name reaches it without a key per spelling.
#[derive(Clone)]
pub struct GraphNameResolver<'a>(Arc<ResolveGraphName<'a>>);

/// The function a [`GraphNameResolver`] wraps: a `GRAPH` name to the key of
/// the member it names.
type ResolveGraphName<'a> = dyn Fn(&str) -> Option<Arc<str>> + Send + Sync + 'a;

impl std::fmt::Debug for GraphNameResolver<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GraphNameResolver")
    }
}

impl<'a> DataSet<'a> {
    /// Create a new empty dataset
    pub fn new() -> Self {
        Self {
            default_graphs: Vec::new(),
            named_graphs: HashMap::new(),
            named_graph_aliases: HashMap::new(),
            explicit: true,
            name_resolver: None,
            ledgers: LedgerOrder::default(),
        }
    }

    /// The ledgers this dataset's graphs belong to.
    pub fn ledgers(&self) -> &LedgerOrder {
        &self.ledgers
    }

    /// Mark this dataset as one the query did not name: a ledger's union
    /// default graph, whose members are that ledger's graphs. Only
    /// default-graph patterns read it as a dataset. `GRAPH` resolution, graph
    /// sources, and as-of time behave as they do with no dataset at all, so
    /// switching the union on changes nothing but what the default graph
    /// holds.
    pub fn implicit(mut self) -> Self {
        self.explicit = false;
        self
    }

    /// Whether the query named this dataset; see [`Self::implicit`].
    pub fn is_explicit(&self) -> bool {
        self.explicit
    }

    /// Read a `GRAPH` name that no member is keyed by through `resolve`,
    /// which returns the key of the member the name denotes (or `None`). The
    /// resolved name is addressable, not enumerated: `GRAPH ?g` still binds
    /// only the members' own names.
    pub fn with_name_resolver(
        mut self,
        resolve: impl Fn(&str) -> Option<Arc<str>> + Send + Sync + 'a,
    ) -> Self {
        self.name_resolver = Some(GraphNameResolver(Arc::new(resolve)));
        self
    }

    /// Add a default graph
    pub fn with_default_graph(mut self, graph: GraphRef<'a>) -> Self {
        self.ledgers.add(&graph.ledger_id);
        self.default_graphs.push(graph);
        self
    }

    /// Add a named graph
    pub fn with_named_graph(mut self, iri: impl Into<Arc<str>>, graph: GraphRef<'a>) -> Self {
        self.ledgers.add(&graph.ledger_id);
        self.named_graphs.insert(iri.into(), graph);
        self
    }

    /// Add a name that resolves to `graph` for `GRAPH <name>` without being
    /// enumerated by `GRAPH ?g`. A name already present as a named graph
    /// keeps that entry.
    pub fn with_named_graph_alias(
        mut self,
        name: impl Into<Arc<str>>,
        graph: GraphRef<'a>,
    ) -> Self {
        self.named_graph_aliases.insert(name.into(), graph);
        self
    }

    /// Get default graph references
    pub fn default_graphs(&self) -> &[GraphRef<'a>] {
        &self.default_graphs
    }

    /// Get a named graph by IRI (None if not found)
    pub fn named_graph(&self, iri: &str) -> Option<&GraphRef<'a>> {
        self.keyed_graph(iri).or_else(|| {
            let key = (self.name_resolver.as_ref()?.0)(iri)?;
            self.keyed_graph(&key)
        })
    }

    fn keyed_graph(&self, name: &str) -> Option<&GraphRef<'a>> {
        self.named_graphs
            .get(name)
            .or_else(|| self.named_graph_aliases.get(name))
    }

    /// The key [`Self::named_graph`] finds `name`'s graph under: `name`
    /// itself when a member or an alias is keyed by it, else the key the name
    /// resolver reads it as. A caller that reads the graph again and again
    /// (the scans inside a `GRAPH ?g` whose `?g` a row binds) reads it by this
    /// key, so the resolver runs once per name rather than once per read.
    pub fn member_name(&self, name: &str) -> Option<Arc<str>> {
        if let Some((key, _)) = self
            .named_graphs
            .get_key_value(name)
            .or_else(|| self.named_graph_aliases.get_key_value(name))
        {
            return Some(Arc::clone(key));
        }
        let key = (self.name_resolver.as_ref()?.0)(name)?;
        self.keyed_graph(&key).is_some().then_some(key)
    }

    /// Get all named graph IRIs (for GRAPH ?g iteration)
    pub fn named_graph_iris(&self) -> Vec<Arc<str>> {
        self.named_graphs.keys().cloned().collect()
    }

    /// How many named graphs the dataset has (aliases not counted).
    pub fn named_graph_count(&self) -> usize {
        self.named_graphs.len()
    }

    /// Check if a named graph exists
    pub fn has_named_graph(&self, iri: &str) -> bool {
        self.named_graph(iri).is_some()
    }

    /// Copy of this dataset where every graph matching the primary
    /// execution view — same ledger, graph id, and `to_t` — reads through
    /// `overlay` instead of its original overlay reference.
    ///
    /// Used by the executor to splice the reasoning derived-facts overlay
    /// into dataset execution: dataset scans go through per-graph
    /// [`GraphRef`]s, not the top-level context overlay, so without this
    /// datalog / OWL2-RL derived facts (computed against the primary view)
    /// are invisible to dataset queries.
    pub fn with_overlay_for_graph<'b>(
        &self,
        ledger_id: &str,
        g_id: GraphId,
        to_t: i64,
        overlay: &'b dyn OverlayProvider,
    ) -> DataSet<'b>
    where
        'a: 'b,
    {
        self.with_overlay_for_graphs(ledger_id, &[g_id], to_t, overlay)
    }

    /// [`with_overlay_for_graph`](Self::with_overlay_for_graph) for every
    /// graph in `g_ids` of the same ledger and `to_t`.
    pub fn with_overlay_for_graphs<'b>(
        &self,
        ledger_id: &str,
        g_ids: &[GraphId],
        to_t: i64,
        overlay: &'b dyn OverlayProvider,
    ) -> DataSet<'b>
    where
        'a: 'b,
    {
        let patch = |graph: &GraphRef<'a>| -> GraphRef<'b> {
            let matches = graph.ledger_id.as_ref() == ledger_id
                && g_ids.contains(&graph.g_id)
                && graph.to_t == to_t;
            // A graph that reads derived facts judges class policies by
            // its subjects' reasoned classes.
            let policy = match &graph.policy {
                MemberPolicy::Own(enforcer) if matches => {
                    MemberPolicy::Own(Arc::new(enforcer.for_reasoned_view()))
                }
                other => other.clone(),
            };
            GraphRef {
                snapshot: graph.snapshot,
                g_id: graph.g_id,
                overlay: if matches { overlay } else { graph.overlay },
                to_t: graph.to_t,
                ledger_id: Arc::clone(&graph.ledger_id),
                policy,
                kind: graph.kind,
            }
        };
        DataSet {
            default_graphs: self.default_graphs.iter().map(&patch).collect(),
            named_graphs: self
                .named_graphs
                .iter()
                .map(|(iri, g)| (Arc::clone(iri), patch(g)))
                .collect(),
            named_graph_aliases: self
                .named_graph_aliases
                .iter()
                .map(|(iri, g)| (Arc::clone(iri), patch(g)))
                .collect(),
            explicit: self.explicit,
            ledgers: self.ledgers.clone(),
            name_resolver: self.name_resolver.as_ref().map(|resolver| {
                let resolve: Arc<ResolveGraphName<'b>> = resolver.0.clone();
                GraphNameResolver(resolve)
            }),
        }
    }

    /// True when any constituent graph (default or named) enforces a non-root
    /// view policy.
    ///
    /// In dataset mode the policy enforcer lives on each [`GraphRef`], not the
    /// top-level [`ExecutionContext`](crate::context::ExecutionContext). This
    /// lets `ExecutionContext::has_policy` report policy correctly for a dataset
    /// query even when the top-level enforcer is absent.
    pub fn has_any_policy(&self) -> bool {
        self.default_graphs.iter().any(GraphRef::has_policy)
            || self.named_graphs.values().any(GraphRef::has_policy)
    }

    /// Check if the dataset is empty (no graphs)
    pub fn is_empty(&self) -> bool {
        self.default_graphs.is_empty() && self.named_graphs.is_empty()
    }

    /// Get the number of default graphs
    pub fn num_default_graphs(&self) -> usize {
        self.default_graphs.len()
    }

    /// Get the number of named graphs
    pub fn num_named_graphs(&self) -> usize {
        self.named_graphs.len()
    }

    /// Iterate over all named graphs (IRI, GraphRef pairs)
    ///
    /// Used when searching for a graph by ledger_id rather than by IRI.
    pub fn named_graphs_iter(&self) -> impl Iterator<Item = (&Arc<str>, &GraphRef<'a>)> {
        self.named_graphs.iter()
    }

    /// The further names `GRAPH <name>` reaches a named graph by
    /// ([`Self::with_named_graph_alias`]).
    pub fn named_graph_aliases_iter(&self) -> impl Iterator<Item = (&Arc<str>, &GraphRef<'a>)> {
        self.named_graph_aliases.iter()
    }

    /// True when the dataset's graphs (default + named) span more than one
    /// distinct ledger ID.
    ///
    /// Used to decide whether GRAPH-pattern results need cross-ledger
    /// provenance stamping: inside a `GRAPH <iri> { .. }` scope only one
    /// graph is active, so the per-scan multi-ledger check (which compares
    /// the *active* graphs) is always false even when the surrounding
    /// dataset is multi-ledger. This dataset-wide check lets `GraphOperator`
    /// stamp inner results with their home ledger so the formatter decodes
    /// SIDs against the correct namespace table.
    pub fn spans_multiple_ledgers(&self) -> bool {
        self.ledgers.0.len() > 1
    }

    /// The member a SERVICE naming `ledger_id` reads, chosen the same way on
    /// every run: the ledger's first default graph, else its named member
    /// first in name order (named members are held in a map, whose order is
    /// not). When the dataset holds the ledger at more than one time the
    /// endpoint does not say which to read: `Err` carries two of the times.
    pub fn service_member(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<Option<&GraphRef<'a>>, (i64, i64)> {
        let of_ledger = |graph: &&GraphRef<'a>| graph.ledger_id.as_ref() == ledger_id;
        let mut times: Option<(i64, i64)> = None;
        for graph in self
            .default_graphs
            .iter()
            .chain(self.named_graphs.values())
            .filter(of_ledger)
        {
            let (low, high) = times.get_or_insert((graph.to_t, graph.to_t));
            *low = (*low).min(graph.to_t);
            *high = (*high).max(graph.to_t);
        }
        if let Some((low, high)) = times.filter(|(low, high)| low != high) {
            return Err((low, high));
        }
        Ok(self.default_graphs.iter().find(of_ledger).or_else(|| {
            self.named_graphs
                .iter()
                .filter(|(_, graph)| of_ledger(graph))
                .min_by(|a, b| a.0.cmp(b.0))
                .map(|(_, graph)| graph)
        }))
    }

    /// Find a graph by ledger ID (searching both default and named graphs)
    ///
    /// Returns the first graph whose `ledger_id` matches the given address.
    /// This is used for cross-ledger SID encoding/decoding where we need to
    /// find the db associated with a specific ledger ID.
    ///
    /// # Invariant
    ///
    /// A dataset can hold one ledger several times: several of its graphs,
    /// or the ledger at several times. Any of them answers for its encoding,
    /// provided they share one namespace table, as the members of a
    /// `DataSetDb` (fluree-db-api) do.
    /// The entry returned says nothing about which `t` to read: a SERVICE
    /// reads [`DataSet::service_member`] instead.
    pub fn find_by_ledger_id(&self, ledger_id: &str) -> Option<&GraphRef<'a>> {
        // Check default graphs first
        self.default_graphs
            .iter()
            .find(|graph| graph.ledger_id.as_ref() == ledger_id)
            .or_else(|| {
                // Check named graphs
                self.named_graphs
                    .values()
                    .find(|graph| graph.ledger_id.as_ref() == ledger_id)
            })
    }
}

impl Default for DataSet<'_> {
    fn default() -> Self {
        Self::new()
    }
}

/// Currently active graph for scanning
///
/// Stored in `ExecutionContext`, not `DataSet`. This enum indicates
/// which graph(s) should be used when `DatasetOperator` fetches data.
///
/// - `Default`: Use all default graphs (union their results)
/// - `Named(iri)`: Use only the specified named graph
#[derive(Debug, Clone, PartialEq, Default)]
pub enum ActiveGraph {
    /// Query default graph(s) - results are unioned if multiple
    #[default]
    Default,
    /// Query a specific named graph by IRI
    Named(Arc<str>),
}

impl ActiveGraph {
    /// Create an active graph for a named graph
    pub fn named(iri: impl Into<Arc<str>>) -> Self {
        Self::Named(iri.into())
    }

    /// Check if this is the default graph
    pub fn is_default(&self) -> bool {
        matches!(self, Self::Default)
    }

    /// Check if this is a named graph
    pub fn is_named(&self) -> bool {
        matches!(self, Self::Named(_))
    }

    /// Get the named graph IRI if this is a named graph
    pub fn as_named(&self) -> Option<&str> {
        match self {
            Self::Named(iri) => Some(iri),
            Self::Default => None,
        }
    }
}

/// Active graphs for scanning - avoids "empty vec means single" footgun
///
/// This enum explicitly distinguishes between:
/// - Single-db mode (no dataset) where callers should use `ctx.active_snapshot`
/// - Dataset mode where callers should use the provided `GraphRef`s
///
/// NOTE: `Many(Vec<...>)` allocates on each call. Future optimization:
/// return slices where possible (`&[GraphRef]` for defaults, `Option<&GraphRef>` for named).
/// Fine for MVP.
#[derive(Debug)]
pub enum ActiveGraphs<'a, 'b> {
    /// Single-db mode (no dataset) - use `ctx.active_snapshot`/`ctx.overlay()`/`ctx.to_t`
    Single,
    /// Multiple graphs from dataset
    Many(Vec<&'b GraphRef<'a>>),
}

impl<'a, 'b> ActiveGraphs<'a, 'b> {
    /// Check if this is single-db mode
    pub fn is_single(&self) -> bool {
        matches!(self, Self::Single)
    }

    /// Check if this is dataset mode (one or more graphs)
    pub fn is_many(&self) -> bool {
        matches!(self, Self::Many(_))
    }

    /// Get the graphs if in dataset mode
    pub fn as_many(&self) -> Option<&[&'b GraphRef<'a>]> {
        match self {
            Self::Many(graphs) => Some(graphs),
            Self::Single => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_active_graph_default() {
        let ag = ActiveGraph::default();
        assert!(ag.is_default());
        assert!(!ag.is_named());
        assert_eq!(ag.as_named(), None);
    }

    #[test]
    fn test_active_graph_named() {
        let ag = ActiveGraph::named("http://example.org/graph1");
        assert!(!ag.is_default());
        assert!(ag.is_named());
        assert_eq!(ag.as_named(), Some("http://example.org/graph1"));
    }
}
