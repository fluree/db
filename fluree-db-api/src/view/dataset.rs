//! Dataset view for multi-ledger queries
//!
//! Provides `DataSetDb`, a collection of `GraphDb`s representing
//! a SPARQL-style dataset with default and named graphs.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;

use fluree_db_core::{DatasetRef, GraphPosition, LedgerRef, TargetLedger, DEFAULT_GRAPH_ID};

use crate::view::GraphDb;
use crate::OverlayProvider;

/// How a `GRAPH` name that is neither a member's name nor an alias reaches a
/// member: as another spelling of a member's name ([`DataSetDb::member_name`]).
#[derive(Clone, Default)]
enum Spellings {
    /// Only names and aliases reach members (a dataset assembled by hand).
    #[default]
    None,
    /// Members named by ledger addresses (a connection dataset): a name
    /// reaches the member whose own name spells the same address, unless
    /// several members claim it.
    Addresses(Arc<HashMap<LedgerRef, Claim>>),
    /// Members that are graphs of one ledger (a within-ledger dataset): a name
    /// reaches the member holding the graph that name reads in a graph
    /// position of the ledger ([`TargetLedger::graph_position`]).
    LedgerGraphs,
}

/// The members that claim one address in a dataset's address index
/// ([`DataSetDb::named_by_address`]).
#[derive(Clone, Debug)]
enum Claim {
    /// One member: every spelling of the address reaches it.
    Member(Arc<str>),
    /// Two or more members, in dataset order: no spelling of the address
    /// reaches any of them, and a `GRAPH` constant spelling it is refused
    /// ([`DataSetDb::rename_graphs`]) rather than read as empty.
    Ambiguous(Vec<Arc<str>>),
}

impl Claim {
    fn add(&mut self, name: &str) {
        match self {
            Self::Member(member) if member.as_ref() == name => {}
            Self::Member(member) => *self = Self::Ambiguous(vec![member.clone(), name.into()]),
            Self::Ambiguous(members) => {
                if !members.iter().any(|m| m.as_ref() == name) {
                    members.push(name.into());
                }
            }
        }
    }
}

/// How a name that is neither a member's name nor an alias resolves.
enum Spelled<'d> {
    /// It reaches no member.
    Nothing,
    /// It is another spelling of this member's name.
    Member(Arc<str>),
    /// It spells an address these members' names all claim.
    Ambiguous(&'d [Arc<str>]),
}

/// The 400 for a `GRAPH <name>` that could mean several members.
fn ambiguous_graph_name(name: &str, members: &[Arc<str>]) -> crate::ApiError {
    let mut listed = String::new();
    for (i, member) in members.iter().enumerate() {
        if i > 0 {
            listed.push_str(if i + 1 == members.len() { " or " } else { ", " });
        }
        listed.push('<');
        listed.push_str(member);
        listed.push('>');
    }
    crate::ApiError::invalid_query(format!(
        "GRAPH <{name}> could mean {listed}; name one as the dataset clause wrote it"
    ))
}

/// The 400 for a dataset member named by graph source `id`'s address that
/// does not read that source's data.
pub(crate) fn misnamed_source(name: &str, id: &str) -> crate::ApiError {
    crate::ApiError::invalid_query(format!(
        "graph '{name}' names graph source '{id}', but does not read that source's \
         data: name it by the address of what it reads, or name the source itself"
    ))
}

/// A dataset view composed of multiple `GraphDb`s.
///
/// This mirrors SPARQL dataset semantics:
/// - `default`: graphs merged for the default graph (FROM clauses)
/// - `named`: graphs available as named graphs (FROM NAMED clauses)
///
/// # Usage
///
/// ```ignore
/// // Build dataset from multiple views
/// let view1 = fluree.db("ledger1:main").await?;
/// let view2 = fluree.db("ledger2:main").await?;
///
/// let dataset = DataSetDb::new()
///     .with_default(view1)
///     .with_named("http://example.org/graph2", view2);
///
/// // Query across the dataset
/// let result = fluree.query_dataset(&dataset, sparql_query).await?;
/// ```
#[derive(Clone)]
pub struct DataSetDb {
    /// Default graph views (merged for queries without GRAPH clause)
    pub default: Vec<GraphDb>,
    /// Named graph views (accessed via GRAPH clause)
    pub named: HashMap<Arc<str>, GraphDb>,
    /// Deterministic named graph insertion order (for primary selection).
    ///
    /// We keep this because `HashMap` does not preserve insertion order, but
    /// connection queries need stable "primary" selection for parsing/formatting.
    pub named_order: Vec<Arc<str>>,
    /// Further names for named graphs: `GRAPH <alias>` resolves to the member
    /// the alias maps to, but `GRAPH ?g` does not enumerate it, so one graph
    /// never binds `?g` twice. Keys are aliases, values member names.
    pub named_aliases: HashMap<Arc<str>, Arc<str>>,
    /// Which other spellings of a member's name reach it.
    spellings: Spellings,
    /// The named graphs [`Self::with_default`] registered for a graph source in
    /// the default graph, which do not make the dataset more than its one view
    /// ([`Self::is_single_ledger`]).
    default_sources_named: Vec<Arc<str>>,
    /// Optional history range (from_t, to_t) for history/changes queries.
    ///
    /// When set, query execution runs in history mode (`@op` support) and applies
    /// the time range bounds. This is a Fluree extension detected from dataset
    /// specs like: `from: ["ledger@t:1", "ledger@t:latest"]`.
    pub history_range: Option<(i64, i64)>,
}

impl DataSetDb {
    /// Create an empty dataset view.
    pub fn new() -> Self {
        Self {
            default: Vec::new(),
            named: HashMap::new(),
            named_order: Vec::new(),
            named_aliases: HashMap::new(),
            spellings: Spellings::None,
            default_sources_named: Vec::new(),
            history_range: None,
        }
    }

    /// Create a dataset view with a single default graph.
    pub fn single(view: GraphDb) -> Self {
        Self::new().with_default(view)
    }

    /// Add a view to the default graph: the one place a dataset, whoever
    /// builds it (a connection query's `from`, a view's within-ledger `FROM`,
    /// an embedder), takes a default member.
    ///
    /// A graph source is read by its own scan, which a query reaches through
    /// `GRAPH <id>` (a query over a graph source is scoped so), so a graph
    /// source in the default graph is also the named graph its id names, unless
    /// a member is already named so. That scan does not union in other
    /// members, so a graph source shares the default graph with nothing else:
    /// a query over such a dataset is refused
    /// ([`Self::refuse_shared_default_graph`]).
    pub fn with_default(mut self, mut view: GraphDb) -> Self {
        self.share_namespaces(&mut view);
        if let Some(gs_id) = view.graph_source_id.clone() {
            if !self.named.contains_key(&gs_id) {
                self = self.with_named(Arc::clone(&gs_id), view.clone());
                self.default_sources_named.push(gs_id);
            }
        }
        self.default.push(view);
        self
    }

    /// Spell `view` and the members of its ledger through one namespace table,
    /// the one with the most codes.
    ///
    /// A query is lowered, joined and formatted through its primary member's
    /// table, so a member at a later `t` could bind terms in a namespace that
    /// table lacks. A ledger only ever adds codes, so the latest member's
    /// table spells the terms of every other.
    fn share_namespaces(&mut self, view: &mut GraphDb) {
        let ledger_id = &view.snapshot.ledger_id;
        let is_of_ledger = |member: &&GraphDb| member.snapshot.ledger_id == *ledger_id;
        // The members of a ledger already share theirs.
        let Some(held) = self
            .default
            .iter()
            .chain(self.named.values())
            .find(is_of_ledger)
            .map(|member| member.snapshot.shared_namespaces())
        else {
            return;
        };
        let own = view.snapshot.shared_namespaces();
        if own.len() < held.len() {
            Arc::make_mut(&mut view.snapshot).share_namespaces(&held);
        } else if own.len() > held.len() {
            for member in self.default.iter_mut().chain(self.named.values_mut()) {
                if member.snapshot.ledger_id == view.snapshot.ledger_id {
                    Arc::make_mut(&mut member.snapshot).share_namespaces(&own);
                }
            }
        }
    }

    /// Refuse a dataset whose default graph holds a graph source beside any
    /// other member. A graph source is read by its own scan, which does not
    /// union in the default graph's other members, so the query would answer
    /// from only some of them. Every dataset query is checked here, however its
    /// dataset was built.
    pub(crate) fn refuse_shared_default_graph(&self) -> crate::Result<()> {
        let Some(gs_id) = self.default_graph_sources().next() else {
            return Ok(());
        };
        if self
            .default
            .iter()
            .any(|m| m.graph_source_id.as_deref() != Some(gs_id.as_ref()))
        {
            return Err(crate::ApiError::invalid_query(format!(
                "graph source {gs_id} cannot share the default graph with other \
                 sources; name it with FROM NAMED and read it inside \
                 GRAPH <{gs_id}> {{ ... }} (JSON-LD: \"fromNamed\" and \
                 [\"graph\", \"{gs_id}\", ...])"
            )));
        }
        Ok(())
    }

    /// The ids of the graph sources in the default graph, in member order.
    pub(crate) fn default_graph_sources(&self) -> impl Iterator<Item = &Arc<str>> {
        self.default
            .iter()
            .filter_map(|member| member.graph_source_id.as_ref())
    }

    /// The named graphs whose name and data may disagree about a graph source.
    ///
    /// A dataset names a graph source's data by the source's address, so a
    /// member that reads a source's data is named by that address, with no
    /// graph selected and no other time than the one it reads (`gs`, `gs:main`,
    /// `urn:fluree:gs:main`, its own pin; not `gs#default`, an alias, or
    /// another pin); and a member named by a source's address reads that
    /// source's data. A member that breaks either rule is refused here, with a
    /// 400 saying how to name it, where the members alone decide it.
    ///
    /// What the members cannot decide is whether a name spelling another
    /// ledger's address names a graph source: those names are returned, with
    /// the address's id, for the caller to look up
    /// ([`crate::Fluree::refuse_misnamed_graph_sources`]). Only a name that
    /// spells an address other than its member's own is returned, so a
    /// dataset of ledgers named by their own addresses looks nothing up.
    pub(crate) fn misnamed_graph_sources(
        &self,
    ) -> crate::Result<Vec<(Arc<str>, fluree_db_core::LedgerId)>> {
        let names = self.named.iter().chain(
            self.named_aliases
                .iter()
                .filter_map(|(alias, member)| Some((alias, self.named.get(member)?))),
        );
        let mut elsewhere = Vec::new();
        for (name, view) in names {
            let address = LedgerRef::parse(name).ok();
            if let Some(gs_id) = view.graph_source_id.as_deref() {
                let Some(address) =
                    address.filter(|a| !name.contains('#') && a.id().as_str() == gs_id)
                else {
                    return Err(crate::ApiError::invalid_query(format!(
                        "graph '{name}' reads graph source '{gs_id}', which a dataset \
                         names by the source's own address, with no graph selected: \
                         name it '{gs_id}' (SPARQL: FROM NAMED <{gs_id}> and GRAPH \
                         <{gs_id}>)"
                    )));
                };
                if let Some(at) = address.at() {
                    if crate::graph_source::source_time_for(at)? != view.graph_source_time {
                        return Err(crate::ApiError::invalid_query(format!(
                            "graph '{name}' names graph source '{gs_id}' at another state \
                             than the one it reads: name it by the address it was loaded \
                             from"
                        )));
                    }
                }
                continue;
            }
            let Some(address) = address.filter(|a| a.graph().is_default()) else {
                continue;
            };
            if address.id().as_str() == view.ledger_id.as_ref() {
                // Its own ledger's address: a source only for a graph of that
                // source that is not its data.
                if view.over_graph_source {
                    return Err(misnamed_source(name, &view.ledger_id));
                }
            } else {
                elsewhere.push((Arc::clone(name), address.into_id()));
            }
        }
        Ok(elsewhere)
    }

    /// Add a view as a named graph.
    pub fn with_named(mut self, name: impl Into<Arc<str>>, mut view: GraphDb) -> Self {
        self.share_namespaces(&mut view);
        let key: Arc<str> = name.into();
        self.default_sources_named.retain(|named| *named != key);
        if !self.named.contains_key(&key) {
            self.named_order.push(Arc::clone(&key));
        }
        self.named.insert(key, view);
        self
    }

    /// Let `GRAPH <alias>` address the named graph `member` without `GRAPH ?g`
    /// enumerating it. Ignored when `member` is not a named graph here.
    pub fn with_named_alias(
        mut self,
        alias: impl Into<Arc<str>>,
        member: impl Into<Arc<str>>,
    ) -> Self {
        let member = member.into();
        if self.named.contains_key(&member) {
            self.named_aliases.insert(alias.into(), member);
        }
        self
    }

    /// Let each member also answer to every other spelling of the address its
    /// name spells: `members` pairs each member's name with that address
    /// ([`crate::dataset::GraphSource::name_address`]); a member listed under
    /// two names (two spellings of one member, merged when the dataset was
    /// built) is listed once per name. A member whose address names a time
    /// (`L@t:2`) also answers to the address without it (`L`, `L:main`) when
    /// no member's name spells that address outright.
    ///
    /// When two or more members claim one address (their names spell it with
    /// different per-source options, or two pins claim it with no time), each
    /// keeps its own name, a `GRAPH` constant spelling it any other way is
    /// refused, and a `?g` a row binds to such a spelling reads nothing.
    pub(crate) fn named_by_address<'n>(
        mut self,
        members: impl IntoIterator<Item = (LedgerRef, &'n str)>,
    ) -> Self {
        fn claim(index: &mut HashMap<LedgerRef, Claim>, address: LedgerRef, name: &str) {
            match index.entry(address) {
                Entry::Vacant(slot) => {
                    slot.insert(Claim::Member(name.into()));
                }
                Entry::Occupied(mut slot) => slot.get_mut().add(name),
            }
        }
        let mut index = HashMap::new();
        let mut unpinned = HashMap::new();
        for (address, name) in members {
            if address.at().is_some() {
                claim(&mut unpinned, address.clone().without_at(), name);
            }
            claim(&mut index, address, name);
        }
        for (address, claim) in unpinned {
            index.entry(address).or_insert(claim);
        }
        self.spellings = Spellings::Addresses(Arc::new(index));
        self
    }

    /// Let each member, a graph of the one ledger every member reads, also
    /// answer to every other name of its graph in a graph position of that
    /// ledger ([`TargetLedger::graph_position`]): `L#<g>` for `<g>`, the
    /// ledger's own address in any spelling for its default graph.
    pub(crate) fn named_in_ledger(mut self) -> Self {
        self.spellings = Spellings::LedgerGraphs;
        self
    }

    /// The name of the member `name` reaches: a member's own name, an alias,
    /// or another spelling of a member's name (see [`Self::named_by_address`]
    /// and [`Self::named_in_ledger`]). An exact name or alias always wins; a
    /// spelling several members claim reaches none.
    pub(crate) fn member_name(&self, name: &str) -> Option<Arc<str>> {
        if let Some((key, _)) = self.named.get_key_value(name) {
            return Some(Arc::clone(key));
        }
        if let Some(member) = self.named_aliases.get(name) {
            return Some(Arc::clone(member));
        }
        self.spelled_member(name)
    }

    /// The member another spelling of its name, `name`, reaches.
    fn spelled_member(&self, name: &str) -> Option<Arc<str>> {
        match self.spelled(name) {
            Spelled::Member(member) => Some(member),
            Spelled::Nothing | Spelled::Ambiguous(_) => None,
        }
    }

    /// Refuse a `fromNamed` alias that spells, in any spelling, an address
    /// another member answers to through the address index: its own address
    /// (`"urn:fluree:L:main"` beside `L`), a pinned member's address without
    /// the pin (`"L"` beside `L@t:5`), or a default-graph graph source's id.
    /// `GRAPH <alias>` would read the aliased member while every other
    /// spelling of that address reads the other one. An aliased member, or a
    /// `from` member that is not a graph source, answers to no other spelling,
    /// so an alias may spell its address.
    pub(crate) fn refuse_aliases_spelling_members<'a>(
        &self,
        aliases: impl IntoIterator<Item = &'a str>,
    ) -> crate::Result<()> {
        if !matches!(self.spellings, Spellings::Addresses(_)) {
            return Ok(());
        }
        for alias in aliases {
            let member = match self.spelled(alias) {
                Spelled::Nothing => continue,
                Spelled::Member(member) => member,
                Spelled::Ambiguous(members) => Arc::clone(&members[0]),
            };
            return Err(crate::ApiError::invalid_query(format!(
                "alias '{alias}' spells an address member '{member}' answers to; \
                 choose an alias that spells no member's address"
            )));
        }
        Ok(())
    }

    /// What `name`, read as another spelling of a member's name, reaches.
    fn spelled(&self, name: &str) -> Spelled<'_> {
        match &self.spellings {
            Spellings::None => Spelled::Nothing,
            Spellings::Addresses(index) => {
                let Ok(reference) = DatasetRef::parse(name) else {
                    return Spelled::Nothing;
                };
                match reference.address().and_then(|a| index.get(a)) {
                    None => Spelled::Nothing,
                    Some(Claim::Member(member)) => Spelled::Member(Arc::clone(member)),
                    Some(Claim::Ambiguous(members)) => Spelled::Ambiguous(members),
                }
            }
            Spellings::LedgerGraphs => {
                let Some(view) = self.primary() else {
                    return Spelled::Nothing;
                };
                let names = fluree_db_binary_index::HeadGraphNames::new(
                    &view.snapshot.graph_registry,
                    view.binary_store.as_deref(),
                );
                let g_id = match TargetLedger::new(&view.snapshot.ledger_id, &names)
                    .graph_position(name)
                {
                    GraphPosition::Default => DEFAULT_GRAPH_ID,
                    GraphPosition::Registered { g_id, .. } => g_id,
                    GraphPosition::New(_)
                    | GraphPosition::NotAGraph
                    | GraphPosition::OtherLedgersSystemGraph(_) => return Spelled::Nothing,
                };
                // One member per graph: the builder merges two names of one
                // graph into the first.
                self.named_order
                    .iter()
                    .find(|member| self.named.get(*member).is_some_and(|v| v.graph_id == g_id))
                    .map_or(Spelled::Nothing, |member| {
                        Spelled::Member(Arc::clone(member))
                    })
            }
        }
    }

    /// Rename each `GRAPH <name>` of `query` that names a member by another
    /// spelling to that member's own name, once, before the query is planned:
    /// every reader of the plan then finds the member by its key, and a name
    /// is parsed once per query rather than once per lookup.
    ///
    /// A `GRAPH <name>` that several members claim (see
    /// [`Self::named_by_address`]) is refused with a 400 naming them, rather
    /// than read as an empty graph: the caller meant one of them. A name that
    /// reaches no member stays as written, and reads nothing.
    pub(crate) fn rename_graphs(
        &self,
        query: &mut fluree_db_query::ir::Query,
    ) -> crate::Result<()> {
        if matches!(self.spellings, Spellings::None) && self.named_aliases.is_empty() {
            return Ok(());
        }
        let mut refused = None;
        fluree_db_query::ir::rename_graphs(query, &mut |name| {
            if self.named.contains_key(name) {
                return None;
            }
            if let Some(member) = self.named_aliases.get(name) {
                return Some(Arc::clone(member));
            }
            match self.spelled(name) {
                Spelled::Member(member) => Some(member),
                Spelled::Nothing => None,
                Spelled::Ambiguous(members) => {
                    refused.get_or_insert_with(|| ambiguous_graph_name(name, members));
                    None
                }
            }
        });
        refused.map_or(Ok(()), Err)
    }

    /// Attach a history time range (from_t, to_t) for history/changes queries.
    pub fn with_history_range(mut self, from_t: i64, to_t: i64) -> Self {
        self.history_range = Some((from_t, to_t));
        self
    }

    /// Returns true if this dataset represents a history/changes query.
    pub fn is_history_mode(&self) -> bool {
        self.history_range.is_some()
    }

    /// Get the history time range, if present.
    pub fn history_time_range(&self) -> Option<(i64, i64)> {
        self.history_range
    }

    /// Add multiple views to the default graph.
    pub fn with_defaults(self, views: impl IntoIterator<Item = GraphDb>) -> Self {
        views.into_iter().fold(self, Self::with_default)
    }

    /// Have every member read each model ledger at its head in `heads`, also
    /// where the query itself is the first to read it: query preparation reads
    /// the primary member's heads.
    pub(crate) fn with_model_heads(mut self, heads: &Arc<crate::cross_ledger::ModelHeads>) -> Self {
        for view in self.default.iter_mut().chain(self.named.values_mut()) {
            view.cross_ledger_resolved_heads = Arc::clone(heads);
        }
        self
    }

    /// Check if the dataset has any graphs.
    pub fn is_empty(&self) -> bool {
        self.default.is_empty() && self.named.is_empty()
    }

    /// True if any graph view (default or named) carries a non-root view
    /// policy. Used to gate admin-only behavior (e.g. query-time datalog rule
    /// injection) across every source of a dataset query.
    pub fn any_non_root_policy(&self) -> bool {
        self.default
            .iter()
            .chain(self.named.values())
            .any(|g| !g.is_root())
    }

    /// The policy-enforcement state a request against this dataset executes
    /// under, aggregated over every graph it can read.
    ///
    /// `enforced` if any graph carries a non-root policy; `denies_all_data`
    /// only if *every* graph does and none of them grants a view, since one
    /// readable graph is enough to return data. `None` when no graph is
    /// enforced. See [`GraphDb::policy_enforcement`] for why this discloses
    /// nothing about the data.
    pub fn policy_enforcement(&self) -> Option<fluree_db_core::PolicyEnforcement> {
        aggregate_policy_enforcement(
            self.default
                .iter()
                .chain(self.named.values())
                .map(GraphDb::policy_enforcement),
        )
    }

    /// Get a "primary" graph view for parsing/formatting.
    ///
    /// Primary selection behavior:
    /// - first default if present
    /// - else first named (in insertion order)
    /// - else None
    pub fn primary(&self) -> Option<&GraphDb> {
        if let Some(v) = self.default.first() {
            return Some(v);
        }
        let iri = self.named_order.first()?;
        self.named.get(iri)
    }

    /// Get the "primary" graph view, mutably.
    /// Every graph view in the dataset: default graphs first, then named
    /// graphs in registration order.
    pub fn graphs(&self) -> impl Iterator<Item = &GraphDb> {
        self.default
            .iter()
            .chain(self.named_order.iter().filter_map(|n| self.named.get(n)))
    }

    pub fn primary_mut(&mut self) -> Option<&mut GraphDb> {
        if let Some(v) = self.default.first_mut() {
            return Some(v);
        }
        let iri = self.named_order.first()?.clone();
        self.named.get_mut(&iri)
    }

    /// Get a named graph by name, alias, or another spelling of its name (see
    /// [`Self::member_name`]).
    pub fn get_named(&self, name: &str) -> Option<&GraphDb> {
        self.named.get(name).or_else(|| {
            self.member_name(name)
                .and_then(|member| self.named.get(&member))
        })
    }

    /// Every view in the dataset, default graphs first.
    pub fn views(&self) -> impl Iterator<Item = &GraphDb> {
        self.default.iter().chain(self.named.values())
    }

    /// Get the maximum `t` across all views in the dataset.
    ///
    /// This is only a safe upper bound for internal operations that need a bound
    /// across overlays. It is NOT meaningful user-facing result metadata for
    /// multi-ledger datasets because `t` values are ledger-local.
    pub fn max_t(&self) -> i64 {
        let default_max = self.default.iter().map(|v| v.t).max().unwrap_or(0);
        let named_max = self.named.values().map(|v| v.t).max().unwrap_or(0);
        default_max.max(named_max)
    }

    /// Get a meaningful result `t` if the dataset is effectively one ledger/time.
    ///
    /// Returns `Some(t)` only when every view in the dataset points at the same
    /// ledger and the same transaction boundary. Returns `None` for multi-ledger
    /// or mixed-time datasets.
    pub fn result_t(&self) -> Option<i64> {
        let mut views = self.default.iter().chain(self.named.values());
        let first = views.next()?;
        let ledger_id = first.ledger_id.as_ref();
        let t = first.t;

        views
            .all(|view| view.ledger_id.as_ref() == ledger_id && view.t == t)
            .then_some(t)
    }

    /// Build a runtime `fluree-db-query` dataset from this view.
    ///
    /// This is the internal bridge to the query engine. Each graph keeps its own
    /// `t` (per-view), and policy enforcement is carried via `GraphRef::policy_enforcer`.
    pub(crate) fn as_runtime_dataset(&self) -> fluree_db_query::DataSet<'_> {
        let mut ds = fluree_db_query::DataSet::new();
        // A history range's views are loaded at the ledger head; its `to`
        // bounds what the scans may read.
        let graph_t = |view: &GraphDb| match self.history_range {
            Some((_, to_t)) => view.t.min(to_t),
            None => view.t,
        };

        fn graph_ref(view: &GraphDb, t: i64) -> fluree_db_query::GraphRef<'_> {
            let mut graph = fluree_db_query::GraphRef::new(
                view.snapshot.as_ref(),
                view.graph_id,
                view.overlay.as_ref(),
                t,
                Arc::clone(&view.ledger_id),
            );
            graph.policy = view.member_policy();
            graph.kind = view.member_kind();
            graph
        }
        for view in &self.default {
            ds = ds.with_default_graph(graph_ref(view, graph_t(view)));
        }
        for iri in &self.named_order {
            let view = self
                .named
                .get(iri)
                .expect("named_order key must exist in named map");
            ds = ds.with_named_graph(Arc::clone(iri), graph_ref(view, graph_t(view)));
        }
        for (alias, member) in &self.named_aliases {
            if let Some(view) = self.named.get(member) {
                ds = ds.with_named_graph_alias(Arc::clone(alias), graph_ref(view, graph_t(view)));
            }
        }
        // A `GRAPH <name>` the query spells is renamed to its member before
        // planning (`rename_graphs`); this reads a name a row binds at run
        // time (`VALUES ?g { … } GRAPH ?g`) the same way.
        if !matches!(self.spellings, Spellings::None) {
            ds = ds.with_name_resolver(|name: &str| self.spelled_member(name));
        }

        ds
    }

    /// The advisories for a query over this dataset whose lowered patterns are
    /// `patterns` ([`crate::QueryAdvisory`]).
    pub(crate) fn advisories(
        &self,
        patterns: &[fluree_db_query::ir::Pattern],
    ) -> Vec<crate::QueryAdvisory> {
        let mut out = Vec::new();
        if self.default.is_empty()
            && !self.named.is_empty()
            && crate::advisory::reads_default_graph(patterns)
        {
            out.push(crate::QueryAdvisory::EmptyDefaultGraph);
        }
        out
    }

    /// Build a composite overlay across all graphs (for hydration formatting).
    pub(crate) fn composite_overlay(&self) -> Option<Arc<dyn OverlayProvider>> {
        let mut overlays: Vec<Arc<dyn OverlayProvider>> = Vec::new();

        for v in &self.default {
            overlays.push(Arc::clone(&v.overlay));
        }
        for iri in &self.named_order {
            if let Some(v) = self.named.get(iri) {
                overlays.push(Arc::clone(&v.overlay));
            }
        }

        if overlays.is_empty() {
            return None;
        }

        let composite = crate::overlay::CompositeOverlay::new(overlays);
        Some(Arc::new(composite))
    }

    /// Get the number of views in the dataset.
    pub fn len(&self) -> usize {
        self.default.len() + self.named.len()
    }

    /// Check if this is a single-ledger dataset.
    ///
    /// Returns `true` if there's exactly one default graph and no named graphs.
    pub fn is_single_ledger(&self) -> bool {
        self.default.len() == 1
            && self
                .named
                .keys()
                .all(|name| self.default_sources_named.contains(name))
            && self.history_range.is_none()
    }

    /// Unwrap a single-ledger dataset into its view.
    ///
    /// Returns `None` if this is a multi-ledger dataset.
    pub fn into_single(mut self) -> Option<GraphDb> {
        if self.is_single_ledger() {
            self.default.pop()
        } else {
            None
        }
    }
}

impl Default for DataSetDb {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for DataSetDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataSetDb")
            .field("default_count", &self.default.len())
            .field("named_graphs", &self.named_order)
            .finish()
    }
}

/// Fold per-graph enforcement states into the dataset-level state, where
/// `None` means that graph was unenforced.
///
/// `enforced` if *any* graph is enforced; `denies_all_data` only if *every*
/// graph is enforced and denies, since a single readable graph is enough for
/// the request to return data. Order-independent by construction: `any` is an
/// OR and `all` an AND over the same pass.
pub(crate) fn aggregate_policy_enforcement(
    states: impl IntoIterator<Item = Option<fluree_db_core::PolicyEnforcement>>,
) -> Option<fluree_db_core::PolicyEnforcement> {
    let (any_enforced, all_deny) = states.into_iter().fold(
        (false, true),
        |(any_enforced, all_deny), state| match state {
            Some(state) => (true, all_deny && state.denies_all_data),
            None => (any_enforced, false),
        },
    );

    any_enforced.then_some(fluree_db_core::PolicyEnforcement {
        enforced: true,
        denies_all_data: all_deny,
        unevaluable_policies: Vec::new(),
        undecidable_class_maps: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlureeBuilder;
    use fluree_db_core::PolicyEnforcement;

    fn enforced(denies_all_data: bool) -> Option<PolicyEnforcement> {
        Some(PolicyEnforcement {
            enforced: true,
            denies_all_data,
            unevaluable_policies: Vec::new(),
            undecidable_class_maps: Vec::new(),
        })
    }

    /// The dataset aggregation is where the ordering subtlety lives: an
    /// unenforced graph must clear the whole-dataset deny bit without clearing
    /// `enforced`, whichever side of an enforced graph it falls on.
    #[test]
    fn dataset_enforcement_aggregates_independently_of_order() {
        // No graphs, and all-unenforced: nothing to claim.
        assert_eq!(aggregate_policy_enforcement([]), None);
        assert_eq!(aggregate_policy_enforcement([None, None]), None);

        // A single enforced graph passes its own state through.
        assert_eq!(
            aggregate_policy_enforcement([enforced(true)]),
            enforced(true)
        );
        assert_eq!(
            aggregate_policy_enforcement([enforced(false)]),
            enforced(false)
        );

        // One unenforced graph means data could have come back, in either
        // order — this is the case worth pinning.
        assert_eq!(
            aggregate_policy_enforcement([None, enforced(true)]),
            enforced(false)
        );
        assert_eq!(
            aggregate_policy_enforcement([enforced(true), None]),
            enforced(false)
        );

        // Every graph denies → the whole request denies.
        assert_eq!(
            aggregate_policy_enforcement([enforced(true), enforced(true)]),
            enforced(true)
        );

        // A granting graph alongside a denying one does not deny, either way.
        assert_eq!(
            aggregate_policy_enforcement([enforced(false), enforced(true)]),
            enforced(false)
        );
        assert_eq!(
            aggregate_policy_enforcement([enforced(true), enforced(false)]),
            enforced(false)
        );
    }

    #[tokio::test]
    async fn test_dataset_view_single() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        let view = fluree.db("testdb:main").await.unwrap();
        let dataset = DataSetDb::single(view);

        assert!(dataset.is_single_ledger());
        assert_eq!(dataset.len(), 1);
        assert!(dataset.primary().is_some());
    }

    #[tokio::test]
    async fn test_dataset_view_builder() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger1 = fluree.create_ledger("db1").await.unwrap();
        let _ledger2 = fluree.create_ledger("db2").await.unwrap();

        let view1 = fluree.db("db1:main").await.unwrap();
        let view2 = fluree.db("db2:main").await.unwrap();

        let dataset = DataSetDb::new()
            .with_default(view1)
            .with_named("http://example.org/graph2", view2);

        assert!(!dataset.is_single_ledger());
        assert_eq!(dataset.len(), 2);
        assert!(dataset.get_named("http://example.org/graph2").is_some());
    }

    #[tokio::test]
    async fn test_dataset_view_into_single() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        let view = fluree.db("testdb:main").await.unwrap();
        let expected_ledger_id = view.ledger_id.clone();
        let dataset = DataSetDb::single(view);

        let unwrapped = dataset.into_single();
        assert!(unwrapped.is_some());
        assert_eq!(unwrapped.unwrap().ledger_id, expected_ledger_id);
    }

    #[tokio::test]
    async fn test_dataset_view_max_t() {
        use serde_json::json;

        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("dataset_max_t_test").await.unwrap();

        // Transact to get t=1 (use same pattern as working test)
        let txn = json!({ "@context": {"ex": "http://example.org/"}, "insert": [{"@id": "ex:a", "ex:name": "Alice"}] });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        // Use explicit t values to test max_t logic
        // (view_at_t uses historical loading which correctly sets t)
        let view_t1 = fluree.db_at_t("dataset_max_t_test:main", 1).await.unwrap();
        let view_t0 = fluree.db_at_t("dataset_max_t_test:main", 0).await.unwrap();

        assert_eq!(view_t1.t, 1);
        assert_eq!(view_t0.t, 0);

        let dataset = DataSetDb::new()
            .with_default(view_t1)
            .with_named("http://example.org/old", view_t0);

        assert_eq!(dataset.max_t(), 1);
        assert_eq!(dataset.result_t(), None);
    }

    #[tokio::test]
    async fn test_dataset_view_result_t_single_ledger_same_time() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("dataset_result_t_test").await.unwrap();

        let view1 = fluree.db("dataset_result_t_test:main").await.unwrap();
        let view2 = fluree.db("dataset_result_t_test:main").await.unwrap();

        let dataset = DataSetDb::new()
            .with_default(view1.clone())
            .with_named("http://example.org/same-ledger", view2);

        assert_eq!(dataset.result_t(), Some(view1.t));
    }
}
