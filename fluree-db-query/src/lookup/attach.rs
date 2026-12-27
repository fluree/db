//! API sources attached to a graph.
//!
//! What an attached source supplies is *live*: a pattern that reads it is written
//! as for any property of the graph, with no `GRAPH` block, and is answered by the
//! API. A property of a *record*, a node that the source is asked about, is live for
//! the records of one class, so two classes can share a property that is live for one
//! of them. The values the graph itself stores for it are hidden by the view's policy
//! ([`HiddenValues`](fluree_db_policy::HiddenValues)), wherever they are read.
//!
//! A node nested in the answer about a record is live where a query comes to it from
//! that record, over a live link. Where the link may not hold on every row, each row is
//! looked at for whether it does. On its own such a node is like any other, which other
//! data can hold too: it shows what the graph stores.
//!
//! [`Attachments::rewrite`] turns each pattern that may read a live property into a
//! [`Pattern::Lookup`]. Its operator looks up the classes of each row's subject. It
//! asks the source about those that are live, and matches the graph's own triples
//! for the rest.
//!
//! Patterns are grouped where that changes no answer. Those on one subject go
//! together, since either all of them are live for it or none is. So do those on
//! a node that comes with the subject's answer (`?payee ex:method ?m . ?m ex:limit
//! ?l`): asking about the payee answers both.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use fluree_db_core::{GraphId, LedgerSnapshot, OverlayProvider, Sid, FIRST_USER_GRAPH_ID};
use fluree_db_policy::{PolicyContext, PolicyWrapper, RulesGraph};
use fluree_db_r2rml::mapping::NodeKind;
use fluree_vocab::rdf;

use super::reach::{Asking, Reads};
use super::{iri_of, Asked, LookupBlock, LookupDescription, LookupSource};
use crate::context::{single_ledger_graph, SingleLedgerGraph};
use crate::dataset::{DataSet, GraphRef, MemberPolicy};
use crate::error::{QueryError, Result};
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{Expression, GraphName, Grouping, Pattern, Query, ServiceEndpoint};
use crate::policy::{GraphPolicies, QueryPolicyEnforcer};
use crate::r2rml::R2rmlProvider;
use crate::service::ServiceOperator;
use crate::var_registry::VarId;

/// The sources attached to a graph, for whoever reads it under one policy. Carried
/// by the enforcer of that policy, which reaches every reader of the graph.
pub struct Attached {
    pub ledger_id: Arc<str>,
    /// The state the graph is read at.
    pub snapshot: Arc<LedgerSnapshot>,
    pub overlay: Arc<dyn OverlayProvider>,
    pub t: i64,
    /// The rules of the graph, without what is hidden for these sources: what
    /// they supply is shown under it. `None` when the graph has none.
    pub policy: Option<Arc<PolicyContext>>,
    pub sources: Vec<AttachedSource>,
    /// Who reads the graph, for the provider that asks the sources. `None` where none
    /// of them is to be asked.
    pub reader: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

/// What is attached to each graph of a ledger that has something attached.
pub type LiveGraphs = HashMap<GraphId, Arc<Attached>>;

/// What an update is told that reads a live property.
pub const OF_AN_UPDATE: &str =
    "An update reads only what the graph stores. It can match a stored value with a variable \
     that it uses only to delete that value, and so replace it, but not compare or copy it. To \
     use the stored value, list the property in f:keepStored.";

/// One attached source.
#[derive(Debug, Clone)]
pub struct AttachedSource {
    pub graph_source_id: Arc<str>,
    /// The kinds of node its answers hold, without the properties whose stored
    /// values are kept.
    pub kinds: Vec<NodeKind>,
    /// Those of them that are records, which it is asked about, by place, each with
    /// the classes that the graph stores for its members.
    pub records: Vec<(usize, Vec<String>)>,
    /// Why it is not to be asked, which refuses a read of a live property of a live
    /// subject. The WHERE of an update, which reads what the graph stores, asks none.
    pub refuses: Option<Arc<str>>,
}

impl std::fmt::Debug for Attached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attached")
            .field("ledger_id", &self.ledger_id)
            .field("t", &self.t)
            .field("sources", &self.sources)
            .finish_non_exhaustive()
    }
}

impl AttachedSource {
    /// The properties it supplies, of records and of the nodes in them.
    pub fn supplies(&self) -> impl Iterator<Item = &str> {
        let predicates = self.kinds.iter().flat_map(|kind| &kind.predicates);
        predicates.map(String::as_str).filter(|p| *p != rdf::TYPE)
    }

    /// The properties of records it supplies: those that are live wherever they are
    /// read.
    pub fn live(&self) -> impl Iterator<Item = &str> {
        let records = self.records.iter();
        let predicates = records.flat_map(|(place, _)| &self.kinds[*place].predicates);
        predicates.map(String::as_str).filter(|p| *p != rdf::TYPE)
    }

    /// The classes whose members have `predicate` from it.
    pub fn classes_with<'s>(&'s self, predicate: &'s str) -> BTreeSet<&'s str> {
        let records = self.records.iter().filter(|(place, _)| {
            let predicates = &self.kinds[*place].predicates;
            predicates.iter().any(|p| p == predicate)
        });
        let classes = records.flat_map(|(_, classes)| classes);
        classes.map(String::as_str).collect()
    }

    /// Whether `predicate` leads from a node to one that comes with the same answer.
    pub fn leads(&self, predicate: &str) -> bool {
        let mut edges = self.kinds.iter().flat_map(|kind| &kind.edges);
        edges.any(|(p, to)| p == predicate && !to.within().is_empty())
    }

    fn is_record(&self, place: usize) -> bool {
        self.records.iter().any(|(record, _)| *record == place)
    }
}

/// How a [`LookupSource`] that is attached is read.
#[derive(Debug, Clone)]
pub struct AttachedTo {
    /// The graph it is attached to. The classes of a subject are those it holds.
    pub graph: Arc<RulesGraph>,
    pub ledger_id: Arc<str>,
    /// What its values are shown under: the rules of the graph.
    pub policy: Arc<QueryPolicyEnforcer>,
    /// What to match against its answers.
    pub patterns: Vec<Pattern>,
    /// The classes of the records to ask it about, any of which makes a subject one.
    pub live: Vec<Sid>,
    /// How many of `patterns` are the links that lead from the record to the node read.
    pub links: usize,
    /// Whether they hold on every row. One in an `OPTIONAL` or in one branch of a
    /// `UNION` may not, and of several graphs another may be the one to hold it.
    pub is_certain: bool,
    /// Whether what is read is of a node nested in a record: what the graph stores of
    /// such a node is not hidden by its policy.
    pub nested: bool,
    /// The live property read, for messages.
    pub reads: Arc<str>,
    /// Why it is not to be asked, if it is not.
    pub refuses: Option<String>,
}

impl AttachedTo {
    /// The links, where a row has to be looked at for whether they hold.
    pub fn uncertain_links(&self) -> &[Pattern] {
        match self.is_certain {
            true => &[],
            false => &self.patterns[..self.links],
        }
    }
}

/// What a [`LookupBlock`] over attached sources matches in the graph itself.
#[derive(Debug, Clone)]
pub struct Stored {
    pub patterns: Vec<Pattern>,
    /// Whether the rows whose subject is live are matched too, and what both give
    /// counts once: several graphs are read as one, and another of them can hold
    /// the same triple.
    pub always: bool,
}

/// The policies a query on one view of a ledger reads under, which carry what is
/// attached. A query that names a dataset has them on its members.
#[derive(Clone, Copy, Default)]
pub struct ViewReads<'a> {
    pub policy: Option<&'a Arc<QueryPolicyEnforcer>>,
    pub graphs: Option<&'a GraphPolicies>,
    /// The graphs its default graph is the union of, if it is one.
    pub union: Option<&'a DataSet<'a>>,
}

/// One source attached to one of the graphs that a scope reads.
#[derive(Clone)]
struct Host {
    attached: Arc<Attached>,
    g_id: GraphId,
    source: usize,
}

impl Host {
    fn source(&self) -> &AttachedSource {
        &self.attached.sources[self.source]
    }

    fn kinds(&self) -> &[NodeKind] {
        &self.source().kinds
    }
}

/// A triple around a pattern that can lead to its subject.
#[derive(Clone)]
struct Link {
    triple: TriplePattern,
    /// Whether it holds on every row.
    is_certain: bool,
}

impl Link {
    fn certain(triple: TriplePattern) -> Self {
        Self {
            triple,
            is_certain: true,
        }
    }

    fn uncertain(self) -> Self {
        Self {
            is_certain: false,
            ..self
        }
    }
}

/// What the patterns of one scope read.
#[derive(Clone, Default)]
struct Scope {
    hosts: Vec<Host>,
    /// Whether it reads one graph and no more.
    is_one_graph: bool,
}

/// How links lead from a record to a node.
#[derive(Clone)]
struct Way {
    /// In order. None, for the record itself.
    links: Vec<TriplePattern>,
    is_certain: bool,
}

impl Default for Way {
    fn default() -> Self {
        Self {
            links: Vec::new(),
            is_certain: true,
        }
    }
}

/// What is attached to the graphs a query reads.
pub(super) struct Attachments<'a> {
    snapshot: &'a LedgerSnapshot,
    t: i64,
    g_id: GraphId,
    dataset: Option<&'a DataSet<'a>>,
    view: ViewReads<'a>,
    /// What the provider says of each source, once it is known to be read. Nothing, of
    /// one that is not to be asked.
    described: HashMap<Arc<str>, Arc<LookupDescription>>,
    /// The variables that an update binds to a stored value only to delete it.
    replaced: HashSet<VarId>,
    /// Those bound by more than the graphs that `GRAPH` with a variable goes over.
    bound: HashSet<VarId>,
}

/// A pattern of a group, by its place there.
struct Placed {
    at: usize,
    /// As written, which reads the graph's lists too.
    pattern: Pattern,
    triple: TriplePattern,
}

/// Patterns that one block answers.
struct Component {
    /// Which of the scope's hosts supplies them, and the places of the kinds that
    /// do. More than one host where several classes share the properties.
    hosts: Vec<(usize, Vec<usize>)>,
    subject: Asked,
    /// Those on the subject.
    star: Vec<Placed>,
    /// Those on nodes that come with its answer.
    rest: Vec<Placed>,
}

impl Component {
    fn at(&self) -> usize {
        let placed = self.star.iter().chain(&self.rest);
        placed.map(|placed| placed.at).min().unwrap_or_default()
    }

    fn triples(&self) -> impl Iterator<Item = &TriplePattern> {
        self.star.iter().chain(&self.rest).map(|p| &p.triple)
    }
}

impl<'a> Attachments<'a> {
    pub(super) fn new(
        snapshot: &'a LedgerSnapshot,
        t: i64,
        g_id: GraphId,
        dataset: Option<&'a DataSet<'a>>,
        view: ViewReads<'a>,
    ) -> Self {
        Self {
            snapshot,
            t,
            g_id,
            dataset,
            view,
            described: HashMap::new(),
            replaced: HashSet::new(),
            bound: HashSet::new(),
        }
    }

    /// These, for an update that only replaces what `replaced` are bound to.
    pub(super) fn replacing(mut self, replaced: HashSet<VarId>) -> Self {
        self.replaced = replaced;
        self
    }

    fn is_replaced(&self, triple: &TriplePattern) -> bool {
        matches!(&triple.o, Term::Var(var) if self.replaced.contains(var))
    }

    /// The enforcers of the graphs the query can read.
    fn enforcers(&self) -> Vec<&Arc<QueryPolicyEnforcer>> {
        let mut enforcers: Vec<_> = self.view.policy.into_iter().collect();
        if let Some(graphs) = self.view.graphs {
            enforcers.extend(graphs.own().flatten());
        }
        for dataset in self.dataset.iter().chain(&self.view.union) {
            let named = dataset.named_graphs_iter().map(|(_, graph)| graph);
            let members = dataset.default_graphs().iter().chain(named);
            enforcers.extend(members.filter_map(|graph| graph.policy.own()));
        }
        enforcers
    }

    /// Whether anything is attached to a graph the query can read.
    pub(super) fn is_any(&self) -> bool {
        let of = |enforcer: &Arc<QueryPolicyEnforcer>| enforcer.attached().is_some();
        if self.view.policy.is_some_and(of) {
            return true;
        }
        let mut graphs = self.view.graphs.iter();
        if graphs.any(|graphs| graphs.own().flatten().any(of)) {
            return true;
        }
        let mut datasets = self.dataset.iter().chain(&self.view.union);
        datasets.any(|dataset| {
            let named = dataset.named_graphs_iter().map(|(_, graph)| graph);
            let mut members = dataset.default_graphs().iter().chain(named);
            members.any(|graph| graph.policy.own().is_some_and(of))
        })
    }

    /// Rewrite the patterns of `query` that may read a live property. Whether any
    /// was.
    pub(super) async fn rewrite(
        mut self,
        query: &mut Query,
        provider: Option<&dyn R2rmlProvider>,
    ) -> Result<bool> {
        let mut read: BTreeMap<Arc<str>, bool> = BTreeMap::new();
        {
            let attached = self.enforcers().into_iter();
            let attached = attached.filter_map(|enforcer| enforcer.attached());
            let sources: Vec<&AttachedSource> =
                attached.flat_map(|attached| &attached.sources).collect();
            if sources.is_empty() {
                return Ok(false);
            }
            let named = self.predicates_of(query);
            for source in sources {
                if source.supplies().any(|p| named.contains(p)) {
                    let id = Arc::clone(&source.graph_source_id);
                    // One graph of several can be the one it is asked for.
                    *read.entry(id).or_default() |= source.refuses.is_none();
                }
            }
        }
        if read.is_empty() {
            return Ok(false);
        }
        for (source, is_asked) in read {
            if !is_asked {
                self.described.insert(source, Arc::default());
                continue;
            }
            let described = match provider {
                Some(provider) => provider.lookup_source(&source).await?,
                None => None,
            };
            let described = described.ok_or_else(|| {
                QueryError::InvalidQuery(format!(
                    "the graph source '{source}' supplies live values of a graph this query \
                     reads, and cannot be asked for them here"
                ))
            })?;
            self.described.insert(source, described);
        }
        self.bound = bound_beside_graphs(query);
        let default = self.default_scope();
        self.refuse_in_modifiers(query.grouping.as_ref(), &query.order_binds, &default)?;
        if let Some(post) = &query.post_values {
            for (_, expr) in &post.then {
                self.refuse_in_expression(expr, &default)?;
            }
        }
        let patterns = std::mem::take(&mut query.patterns);
        query.patterns = self.group(patterns, &default, &[])?.0;
        Ok(true)
    }

    /// The IRIs of the predicates that `query` names.
    fn predicates_of(&self, query: &Query) -> HashSet<String> {
        let mut named = HashSet::new();
        crate::ir::walk::for_each_pattern(query, &mut |pattern| {
            named.extend(self.named_in(pattern));
        });
        named
    }

    /// The predicates that `pattern` names itself, not those nested in it. A
    /// `SERVICE` names those of its body, which no walk enters.
    fn named_in(&self, pattern: &Pattern) -> Vec<String> {
        let iri = |p: &Ref| iri_of(p, self.snapshot).map(|p| p.to_string());
        match pattern {
            Pattern::Triple(tp) if self.is_replaced(tp) => Vec::new(),
            Pattern::Triple(tp) | Pattern::EdgeAnnotation { edge: tp, .. } => {
                iri(&tp.p).into_iter().collect()
            }
            Pattern::ListView(list) => iri(&list.triple.p).into_iter().collect(),
            Pattern::PropertyPath(path) => {
                let steps = path.sequence_steps.iter().flat_map(|step| &step.predicates);
                let sids = path.predicates.iter().chain(steps);
                sids.filter_map(|sid| self.snapshot.decode_sid(sid))
                    .collect()
            }
            Pattern::ShortestPath(path) => {
                let sids = path.predicate.iter();
                sids.filter_map(|sid| self.snapshot.decode_sid(sid))
                    .collect()
            }
            Pattern::Service(service) => {
                let mut named = Vec::new();
                crate::ir::walk::for_each_pattern_in(&service.patterns, &mut |inner| {
                    if !matches!(inner, Pattern::Service(_)) {
                        named.extend(self.named_in(inner));
                    }
                });
                named
            }
            _ => Vec::new(),
        }
    }

    fn hosts_of(&self, enforcer: Option<&Arc<QueryPolicyEnforcer>>, g_id: GraphId) -> Vec<Host> {
        let attached = enforcer.and_then(|enforcer| enforcer.attached());
        let hosts = attached.into_iter().flat_map(|attached| {
            (0..attached.sources.len()).map(|source| Host {
                attached: Arc::clone(attached),
                g_id,
                source,
            })
        });
        // Those the query names a property of.
        hosts
            .filter(|host| self.described.contains_key(&host.source().graph_source_id))
            .collect()
    }

    fn hosts_of_member(&self, graph: &GraphRef<'_>) -> Vec<Host> {
        let enforcer = match &graph.policy {
            MemberPolicy::Own(enforcer) => Some(enforcer),
            MemberPolicy::Inherit => self.view.policy,
            MemberPolicy::Unrestricted => None,
        };
        self.hosts_of(enforcer, graph.g_id)
    }

    fn default_scope(&self) -> Scope {
        match self.dataset.or(self.view.union) {
            Some(dataset) => {
                let members = dataset.default_graphs();
                Scope {
                    hosts: members
                        .iter()
                        .flat_map(|g| self.hosts_of_member(g))
                        .collect(),
                    is_one_graph: members.len() == 1,
                }
            }
            None => Scope {
                hosts: self.hosts_of(self.view.policy, self.g_id),
                is_one_graph: true,
            },
        }
    }

    fn named_scope(&self, name: &GraphName) -> Scope {
        let hosts = match (name, self.dataset) {
            (GraphName::Iri(iri), Some(dataset)) => {
                let member = dataset.named_graph(iri);
                member.map_or_else(Vec::new, |graph| self.hosts_of_member(graph))
            }
            (GraphName::Iri(iri), None) => match single_ledger_graph(self.snapshot, self.t, iri) {
                SingleLedgerGraph::User(g_id) => self.hosts_of_graph(g_id),
                // The graph that the view is of.
                SingleLedgerGraph::Default => self.hosts_of(self.view.policy, self.g_id),
                _ => Vec::new(),
            },
            // It goes over the named graphs. One that is bound to the ledger's own name
            // reads the default graph, or in a view of one graph, that graph.
            (GraphName::Var(var), Some(dataset)) => {
                let aliases = dataset.named_graph_aliases_iter();
                let aliases = aliases.filter(|_| self.bound.contains(var));
                let graphs = dataset.named_graphs_iter().chain(aliases);
                graphs
                    .flat_map(|(_, graph)| self.hosts_of_member(graph))
                    .collect()
            }
            (GraphName::Var(var), None) => {
                let graphs = self.snapshot.graph_registry.iter_visible_entries(self.t);
                let graphs = graphs.map(|(g_id, _)| g_id);
                let mut hosts: Vec<Host> = graphs
                    .filter(|g_id| *g_id >= FIRST_USER_GRAPH_ID)
                    .flat_map(|g_id| self.hosts_of_graph(g_id))
                    .collect();
                if self.bound.contains(var) {
                    hosts.extend(self.hosts_of(self.view.policy, self.g_id));
                }
                hosts
            }
        };
        Scope {
            hosts,
            is_one_graph: matches!(name, GraphName::Iri(_)),
        }
    }

    fn hosts_of_graph(&self, g_id: GraphId) -> Vec<Host> {
        let enforcer = match self.view.graphs {
            Some(graphs) => graphs.of(g_id),
            None => self.view.policy,
        };
        self.hosts_of(enforcer, g_id)
    }

    /// Refuse `pattern`, which reads as `how` says, if it names a live property: one of
    /// a record, or if `nested`, also one of a node in a record.
    fn refuse(&self, pattern: &Pattern, scope: &Scope, how: &str, nested: bool) -> Result<()> {
        for predicate in self.named_in(pattern) {
            let live = |host: &&Host| match nested {
                true => host.source().supplies().any(|p| p == predicate),
                false => host.source().live().any(|p| p == predicate),
            };
            if let Some(host) = scope.hosts.iter().find(live) {
                return Err(QueryError::InvalidQuery(format!(
                    "{} It cannot be read by {how}.",
                    is_live(&predicate, host.source())
                )));
            }
        }
        Ok(())
    }

    fn refuse_in(
        &self,
        patterns: &[Pattern],
        scope: &Scope,
        how: &str,
        nested: bool,
    ) -> Result<()> {
        let mut result = Ok(());
        crate::ir::walk::for_each_pattern_in(patterns, &mut |pattern| {
            if result.is_ok() {
                result = self.refuse(pattern, scope, how, nested);
            }
        });
        result
    }

    /// The rows of a `HAVING`, `SELECT` or `ORDER BY` are groups, and nothing
    /// gathers them for one request.
    fn refuse_in_modifiers(
        &self,
        grouping: Option<&Grouping>,
        order_binds: &[(VarId, Expression)],
        scope: &Scope,
    ) -> Result<()> {
        if let Some(
            Grouping::Implicit { having, binds, .. } | Grouping::Explicit { having, binds, .. },
        ) = grouping
        {
            for expr in having.iter().chain(binds.iter().map(|(_, expr)| expr)) {
                self.refuse_in_expression(expr, scope)?;
            }
        }
        order_binds
            .iter()
            .try_for_each(|(_, expr)| self.refuse_in_expression(expr, scope))
    }

    fn refuse_in_expression(&self, expr: &Expression, scope: &Scope) -> Result<()> {
        let mut result = Ok(());
        expr.for_each_embedded_patterns(&mut |patterns| {
            if result.is_ok() {
                let how = "an EXISTS in HAVING, ORDER BY or a SELECT expression; use it in the \
                           WHERE clause";
                // Whether a link of the WHERE leads there is not looked at.
                result = self.refuse_in(patterns, scope, how, true);
            }
        });
        result
    }

    /// Rewrite the patterns of one group. `around` are the triples that hold on the
    /// rows it runs on. Beside the patterns, the links in them that lead on from here.
    fn group(
        &self,
        patterns: Vec<Pattern>,
        scope: &Scope,
        around: &[Link],
    ) -> Result<(Vec<Pattern>, Vec<Link>)> {
        let mut out: Vec<(usize, Pattern)> = Vec::with_capacity(patterns.len());
        // The triples up to here.
        let mut links = around.to_vec();
        // Triples are taken together only between left joins, which a pattern may
        // not move across.
        let mut run: Vec<Placed> = Vec::new();
        // What is read once the group has all its rows, wherever it is written.
        let mut last: Vec<(usize, Pattern)> = Vec::new();
        for (at, pattern) in patterns.into_iter().enumerate() {
            if let Some(triple) = triple_of(&pattern).cloned() {
                links.push(Link::certain(triple.clone()));
                run.push(Placed {
                    at,
                    pattern,
                    triple,
                });
                continue;
            }
            if pattern.order_role().is_positional() {
                self.triples(std::mem::take(&mut run), scope, &links, &mut out)?;
            }
            if matches!(
                pattern,
                Pattern::Filter(_)
                    | Pattern::Exists(_)
                    | Pattern::NotExists(_)
                    | Pattern::PropertyPath(_)
                    | Pattern::ShortestPath(_)
                    | Pattern::EdgeAnnotation { .. }
            ) {
                last.push((at, pattern));
                continue;
            }
            let (pattern, inside) = self.pattern(pattern, scope, &links)?;
            out.push((at, pattern));
            links.extend(inside);
        }
        self.triples(run, scope, &links, &mut out)?;
        for (at, pattern) in last {
            out.push((at, self.pattern(pattern, scope, &links)?.0));
        }
        out.sort_by_key(|(at, _)| *at);
        let patterns = out.into_iter().map(|(_, pattern)| pattern).collect();
        Ok((patterns, links.split_off(around.len())))
    }

    /// Rewrite a pattern that is no triple. `links` are those that hold where it is
    /// read. Beside it, those in it that what follows can be led by.
    fn pattern(
        &self,
        pattern: Pattern,
        scope: &Scope,
        links: &[Link],
    ) -> Result<(Pattern, Vec<Link>)> {
        let mut failed = None;
        let mut inside = Vec::new();
        let mut nested = |inner: Vec<Pattern>, scope: &Scope, around: &[Link]| {
            let (patterns, links) = self.group(inner, scope, around).unwrap_or_else(|e| {
                failed.get_or_insert(e);
                Default::default()
            });
            inside.extend(links);
            patterns
        };
        // Which of `inside` lead on, by whether they hold on the rows this makes.
        enum Leads {
            Certain,
            Uncertain,
            Never,
        }
        let mut leads = Leads::Never;
        let mut selected: Option<Vec<VarId>> = None;
        let rewritten = match pattern {
            Pattern::Graph { name, patterns } => {
                let inner = self.named_scope(&name);
                if matches!(name, GraphName::Var(_)) {
                    let how = "GRAPH with a variable; name the graph";
                    self.refuse_in(&patterns, &inner, how, false)?;
                    Pattern::Graph { name, patterns }
                } else {
                    let patterns = nested(patterns, &inner, &[]);
                    Pattern::Graph { name, patterns }
                }
            }
            Pattern::Service(ref service) => {
                let inner = self.service_scope(&service.endpoint);
                self.refuse(&pattern, &inner, "SERVICE", false)?;
                pattern
            }
            // Written by the reader of `GRAPH` blocks over sources.
            Pattern::Lookup(_) => pattern,
            Pattern::Filter(mut expr) => {
                expr.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, links);
                });
                Pattern::Filter(expr)
            }
            Pattern::Bind { var, mut expr } => {
                expr.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, links);
                });
                Pattern::Bind { var, expr }
            }
            Pattern::Unwind { var, mut list } => {
                list.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, links);
                });
                Pattern::Unwind { var, list }
            }
            Pattern::PropertyPath(ref path) => {
                let is_reached = self.is_reached(&path.subject, scope, links);
                self.refuse(&pattern, scope, "a property path that repeats", is_reached)?;
                pattern
            }
            Pattern::ShortestPath(ref path) => {
                let is_reached = self.is_reached(&path.start, scope, links);
                self.refuse(&pattern, scope, "a shortest path", is_reached)?;
                pattern
            }
            Pattern::EdgeAnnotation { ref edge, .. } => {
                let is_reached = self.is_reached(&edge.s, scope, links);
                let how = "a pattern on the annotations of its triples, which are on the stored \
                           ones";
                self.refuse(&pattern, scope, how, is_reached)?;
                pattern.map_subpatterns(&mut |inner| nested(inner, scope, links))
            }
            // Evaluated on their own, whatever is around them.
            Pattern::Minus(inner) => Pattern::Minus(nested(inner, scope, &[])),
            Pattern::Subquery(sub) => {
                self.refuse_in_modifiers(sub.grouping.as_ref(), &sub.order_binds, scope)?;
                leads = Leads::Certain;
                selected = Some(sub.select.clone());
                Pattern::Subquery(sub).map_subpatterns(&mut |inner| nested(inner, scope, &[]))
            }
            Pattern::Exists(inner) => Pattern::Exists(nested(inner, scope, links)),
            Pattern::NotExists(inner) => Pattern::NotExists(nested(inner, scope, links)),
            other => {
                if matches!(other, Pattern::Optional(_) | Pattern::Union(_)) {
                    leads = Leads::Uncertain;
                }
                other.map_subpatterns(&mut |inner| nested(inner, scope, links))
            }
        };
        if let Some(e) = failed {
            return Err(e);
        }
        // A variable that a sub-select keeps to itself is another one outside.
        let is_seen = |var: &VarId| selected.as_ref().is_none_or(|vars| vars.contains(var));
        inside.retain(|link| link.triple.referenced_vars().iter().all(is_seen));
        let inside = match leads {
            Leads::Certain => inside,
            Leads::Uncertain => inside.into_iter().map(Link::uncertain).collect(),
            Leads::Never => Vec::new(),
        };
        Ok((rewritten, inside))
    }

    /// Whether one of `links` leads to `node` over a link that holds in an answer.
    fn is_reached(&self, node: &Ref, scope: &Scope, links: &[Link]) -> bool {
        let node = match node.as_var() {
            Some(var) => Some(Asked::Var(var)),
            None => iri_of(node, self.snapshot).map(Asked::Iri),
        };
        let Some(node) = node else {
            return false;
        };
        links.iter().any(|link| {
            let predicate = iri_of(&link.triple.p, self.snapshot);
            self.leads_to(&link.triple, &node)
                && predicate.is_some_and(|p| scope.hosts.iter().any(|h| h.source().leads(&p)))
        })
    }

    fn service_scope(&self, endpoint: &ServiceEndpoint) -> Scope {
        let hosts = match endpoint {
            ServiceEndpoint::Iri(iri) => ServiceOperator::parse_fluree_ledger_ref(iri)
                .and_then(|id| match self.dataset {
                    Some(dataset) => {
                        let member = dataset.service_member(&id).ok().flatten()?;
                        Some(self.hosts_of_member(member))
                    }
                    None => Some(self.hosts_of(self.view.policy, self.g_id)),
                })
                .unwrap_or_default(),
            ServiceEndpoint::Var(_) => Vec::new(),
        };
        Scope {
            hosts,
            is_one_graph: true,
        }
    }

    /// Rewrite triples that join each other freely. `links` are those that can lead
    /// to their subjects.
    fn triples(
        &self,
        run: Vec<Placed>,
        scope: &Scope,
        links: &[Link],
        out: &mut Vec<(usize, Pattern)>,
    ) -> Result<()> {
        if scope.hosts.is_empty() {
            out.extend(run.into_iter().map(|placed| (placed.at, placed.pattern)));
            return Ok(());
        }
        let mut components: Vec<Component> = Vec::new();
        let mut types: Vec<Placed> = Vec::new();
        for placed in run {
            if self.is_replaced(&placed.triple) {
                out.push((placed.at, placed.pattern));
                continue;
            }
            let predicate = iri_of(&placed.triple.p, self.snapshot);
            if predicate.as_deref() == Some(rdf::TYPE) {
                types.push(placed);
                continue;
            }
            let hosts = predicate.map_or_else(Vec::new, |p| supplying(&scope.hosts, &p));
            let subject = self.subject_of(&placed.triple);
            let (false, Some(subject)) = (hosts.is_empty(), subject) else {
                out.push((placed.at, placed.pattern));
                continue;
            };
            // All of one subject's are live or none is, where the same nodes of the
            // same source supply them. In several graphs each is apart, as one of
            // them can hold what another has live.
            let with = components
                .iter_mut()
                .find(|c| scope.is_one_graph && c.subject == subject && c.hosts == hosts);
            match with {
                Some(component) => component.star.push(placed),
                None => components.push(Component {
                    hosts,
                    subject,
                    star: vec![placed],
                    rest: Vec::new(),
                }),
            }
        }
        if scope.is_one_graph {
            components = self.joined(components, scope)?;
        }
        for placed in types {
            self.type_triple(placed, scope, links, &mut components, out)?;
        }
        for component in components {
            self.block(component, scope, links, out)?;
        }
        Ok(())
    }

    /// `components`, with those whose subject comes with the answer about another's
    /// joined to it.
    fn joined(&self, mut components: Vec<Component>, scope: &Scope) -> Result<Vec<Component>> {
        'again: loop {
            for outer in 0..components.len() {
                for inner in 0..components.len() {
                    if outer != inner
                        && self.comes_with(&components[outer], &components[inner], scope)?
                    {
                        let taken = components.remove(inner);
                        let outer = &mut components[outer - usize::from(inner < outer)];
                        outer.rest.extend(taken.star);
                        outer.rest.extend(taken.rest);
                        continue 'again;
                    }
                }
            }
            return Ok(components);
        }
    }

    fn comes_with(&self, outer: &Component, inner: &Component, scope: &Scope) -> Result<bool> {
        let ([(a, _)], [(b, _)]) = (&*outer.hosts, &*inner.hosts) else {
            return Ok(false);
        };
        if a != b || !outer.triples().any(|tp| self.leads_to(tp, &inner.subject)) {
            return Ok(false);
        }
        let together: Vec<TriplePattern> =
            outer.triples().chain(inner.triples()).cloned().collect();
        self.answers_all(&scope.hosts[*a], outer, &together)
    }

    /// Whether asking `host` about the subject of `outer`, whatever kind it is of, answers
    /// all of `together`.
    fn answers_all(
        &self,
        host: &Host,
        outer: &Component,
        together: &[TriplePattern],
    ) -> Result<bool> {
        let (reads, kinds) = self.reads(host, together)?;
        let asking = reads.asking(&host.source().graph_source_id, &kinds).ok();
        let asks = asking.as_ref().map(|asking| &*asking.asks);
        let is_asked = matches!(asks, Some([ask]) if ask.subject == outer.subject);
        let mut places = outer.hosts.iter().flat_map(|(_, places)| places);
        Ok(is_asked && places.all(|at| reads.held_by(&outer.subject, *at, &kinds).is_some()))
    }

    /// Place `?m a ex:Method`. A node that comes with an answer has the class the
    /// mapping gives it. The class of any other is the one the graph holds, which is
    /// what makes it live or not.
    fn type_triple(
        &self,
        placed: Placed,
        scope: &Scope,
        links: &[Link],
        components: &mut Vec<Component>,
        out: &mut Vec<(usize, Pattern)>,
    ) -> Result<()> {
        let class = self.class_of(&placed.triple);
        if class.is_none() && !matches!(placed.triple.o, Term::Var(_)) {
            out.push((placed.at, placed.pattern));
            return Ok(());
        }
        let gives = |kind: &NodeKind| match &class {
            Some(class) => kind.classes.contains(class),
            None => !kind.classes.is_empty(),
        };
        let Some(subject) = self.subject_of(&placed.triple) else {
            out.push((placed.at, placed.pattern));
            return Ok(());
        };
        if let (true, Some(_)) = (scope.is_one_graph, &class) {
            for component in &mut *components {
                let [(host, _)] = &*component.hosts else {
                    continue;
                };
                let host = &scope.hosts[*host];
                if !host.kinds().iter().any(gives)
                    || !component.triples().any(|tp| self.leads_to(tp, &subject))
                {
                    continue;
                }
                let together: Vec<_> = component
                    .triples()
                    .chain([&placed.triple])
                    .cloned()
                    .collect();
                if self.answers_all(host, component, &together)? {
                    component.rest.push(placed);
                    return Ok(());
                }
            }
        }
        let mut hosts = Vec::new();
        for (at, host) in scope.hosts.iter().enumerate() {
            let places: Vec<usize> = places(host.kinds(), gives);
            if !places.is_empty() {
                hosts.push((at, places));
            }
        }
        let component = Component {
            hosts,
            subject,
            star: vec![placed],
            rest: Vec::new(),
        };
        self.apart(component, scope, links, out)
    }

    /// Add the block that answers `component` to `out`, or its patterns as they are if
    /// nothing in it is live here.
    fn block(
        &self,
        component: Component,
        scope: &Scope,
        links: &[Link],
        out: &mut Vec<(usize, Pattern)>,
    ) -> Result<()> {
        if !scope.is_one_graph {
            return self.apart(component, scope, links, out);
        }
        let at = component.at();
        let patterns: Vec<TriplePattern> = component.triples().cloned().collect();
        let sources = self.sources(&component.hosts, scope, &patterns, links)?;
        let star = component.star.into_iter();
        let mut stored: Vec<(usize, Pattern)> =
            star.map(|placed| (placed.at, placed.pattern)).collect();
        // For a subject that is not live, what follows it in the graph is read as if
        // written alone.
        self.triples(component.rest, scope, &[], &mut stored)?;
        if sources.is_empty() {
            out.append(&mut stored);
            return Ok(());
        }
        stored.sort_by_key(|(at, _)| *at);
        let stored = Stored {
            patterns: stored.into_iter().map(|(_, pattern)| pattern).collect(),
            always: false,
        };
        out.push((at, lookup(sources, patterns, stored)));
        Ok(())
    }

    /// As [`Self::block`], for one triple that both a source and a graph may hold.
    fn apart(
        &self,
        component: Component,
        scope: &Scope,
        links: &[Link],
        out: &mut Vec<(usize, Pattern)>,
    ) -> Result<()> {
        let at = component.at();
        let patterns: Vec<TriplePattern> = component.triples().cloned().collect();
        let sources = self.sources(&component.hosts, scope, &patterns, links)?;
        let stored = component.star.into_iter();
        if sources.is_empty() {
            out.extend(stored.map(|placed| (placed.at, placed.pattern)));
            return Ok(());
        }
        let stored = Stored {
            patterns: stored.map(|placed| placed.pattern).collect(),
            always: true,
        };
        out.push((at, lookup(sources, patterns, stored)));
        Ok(())
    }

    /// The sources that `patterns`, which are on one subject, are read from: each of
    /// `hosts`, asked about the subject if it is a record, and about the record that
    /// `links` lead from if it is a node in one.
    fn sources(
        &self,
        hosts: &[(usize, Vec<usize>)],
        scope: &Scope,
        patterns: &[TriplePattern],
        links: &[Link],
    ) -> Result<Vec<LookupSource>> {
        let mut sources = Vec::new();
        for (host, places) in hosts {
            let host = &scope.hosts[*host];
            let is_record = |place: &usize| host.source().is_record(*place);
            // The class of a node is asked only of an answer that leads to it.
            let is_type = iri_of(&patterns[0].p, self.snapshot).as_deref() == Some(rdf::TYPE);
            if !is_type && places.iter().any(is_record) {
                if let Some(asking) = self.asked_once(host, patterns)? {
                    let records = places.iter().copied().filter(is_record).collect();
                    let way = Way::default();
                    sources.push(self.source(host, records, patterns, way, asking)?);
                }
            }
            if places.iter().any(|place| is_type || !is_record(place)) {
                for (mut way, records, asking) in self.ways_to(host, patterns, links)? {
                    way.is_certain &= scope.is_one_graph;
                    sources.push(self.source(host, records, patterns, way, asking)?);
                }
            }
        }
        Ok(sources)
    }

    /// How `host` is asked for `patterns`, about the records at `records`: their
    /// subject, or where `way` starts.
    fn source(
        &self,
        host: &Host,
        records: Vec<usize>,
        patterns: &[TriplePattern],
        way: Way,
        asking: Asking,
    ) -> Result<LookupSource> {
        let source = host.source();
        let id = &source.graph_source_id;
        let description = &self.described[id];
        let graph = RulesGraph {
            snapshot: Arc::clone(&host.attached.snapshot),
            overlay: Arc::clone(&host.attached.overlay),
            t: host.attached.t,
            g_id: host.g_id,
        };
        let of_records = source.records.iter();
        let of_records = of_records.filter(|(place, _)| records.contains(place));
        let classes: BTreeSet<&String> = of_records.flat_map(|(_, classes)| classes).collect();
        let encode = |class: &String| graph.snapshot.encode_iri(class);
        let live = classes.into_iter().filter_map(encode).collect();
        let read: BTreeSet<&Arc<str>> = asking
            .asks
            .iter()
            .flat_map(|ask| ask.predicates.iter().chain(&ask.nested))
            .collect();
        let asked = |p: &Arc<str>| read.contains(p);
        let mut refused = description.refused.iter();
        if let Some(refused) = refused.find(|refused| refused.predicates.iter().any(asked)) {
            return Err(QueryError::InvalidQuery(format!(
                "graph source '{id}' {}",
                refused.why
            )));
        }
        let matched: Vec<&TriplePattern> = way.links.iter().chain(patterns).collect();
        let required = matched.iter().filter_map(|tp| iri_of(&tp.p, self.snapshot));
        // Said outright where there is no rule: a source read under no policy, in a
        // query that has one, is refused.
        let policy = match &host.attached.policy {
            Some(policy) => PolicyContext::clone(policy),
            None => PolicyContext::new(PolicyWrapper::root(), None),
        };
        let policy = Arc::new(policy.decided_in(graph.clone()));
        let reads = iri_of(&patterns[0].p, self.snapshot).unwrap_or_default();
        let refuses = source.refuses.as_ref();
        let refuses = refuses.map(|why| format!("{} {why}", is_live(&reads, source)));
        Ok(LookupSource {
            // No dataset has a member of this name.
            graph: Arc::from(format!("live:{id}")),
            graph_source_id: Arc::clone(id),
            description: Arc::clone(description),
            asks: asking.asks,
            apart: asking.apart,
            required: required.collect(),
            attached: Some(Arc::new(AttachedTo {
                graph: Arc::new(graph),
                ledger_id: Arc::clone(&host.attached.ledger_id),
                policy: Arc::new(QueryPolicyEnforcer::new(policy)),
                links: way.links.len(),
                is_certain: way.is_certain,
                nested: !way.links.is_empty() && *reads != *rdf::TYPE,
                patterns: matched.into_iter().cloned().map(Pattern::Triple).collect(),
                live,
                reads,
                refuses,
            })),
        })
    }

    /// What `host` is asked for `patterns`, if it is about one subject.
    fn asked_once(&self, host: &Host, patterns: &[TriplePattern]) -> Result<Option<Asking>> {
        let (reads, kinds) = self.reads(host, patterns)?;
        let asking = reads.asking(&host.source().graph_source_id, &kinds).ok();
        Ok(asking.filter(|asking| asking.asks.len() == 1))
    }

    /// What `patterns` read of `host`, and the kinds that can hold it.
    fn reads(&self, host: &Host, patterns: &[TriplePattern]) -> Result<(Reads, Vec<NodeKind>)> {
        // Of a class that is named, only the kinds that have it are asked.
        let mut classes = Some(HashSet::new());
        for triple in patterns {
            if iri_of(&triple.p, self.snapshot).as_deref() == Some(rdf::TYPE) {
                match (self.class_of(triple), &mut classes) {
                    (Some(class), Some(classes)) => _ = classes.insert(class),
                    _ => classes = None,
                }
            }
        }
        let mut kinds = host.kinds().to_vec();
        if let Some(classes) = classes {
            for kind in &mut kinds {
                if !kind.classes.iter().any(|class| classes.contains(class)) {
                    kind.predicates.retain(|p| p != rdf::TYPE);
                }
            }
        }
        let patterns: Vec<Pattern> = patterns.iter().cloned().map(Pattern::Triple).collect();
        Ok((Reads::of(&patterns, self.snapshot)?, kinds))
    }

    /// The ways that `links` lead to the subject of `patterns` from a record whose answer
    /// gives it what they read, each with the places of such records, and with what is
    /// asked. Of a node that the answer says no such thing of, what is stored is read.
    fn ways_to(
        &self,
        host: &Host,
        patterns: &[TriplePattern],
        links: &[Link],
    ) -> Result<Vec<(Way, Vec<usize>, Asking)>> {
        let source = host.source();
        let mut found = Vec::new();
        let mut ways = vec![Way::default()];
        while let Some(way) = ways.pop() {
            let first = way.links.first().unwrap_or(&patterns[0]);
            let Some(subject) = self.subject_of(first) else {
                continue;
            };
            for link in links {
                let edge = &link.triple;
                let predicate = iri_of(&edge.p, self.snapshot);
                if !predicate.is_some_and(|p| source.leads(&p))
                    || way.links.contains(edge)
                    || patterns.contains(edge)
                    || !self.leads_to(edge, &subject)
                {
                    continue;
                }
                let longer = Way {
                    links: [edge].into_iter().chain(&way.links).cloned().collect(),
                    is_certain: way.is_certain && link.is_certain,
                };
                let together: Vec<_> = longer.links.iter().chain(patterns).cloned().collect();
                if let Some(from) = self.subject_of(edge) {
                    let (reads, kinds) = self.reads(host, &together)?;
                    // One of them is asked the same as another.
                    let mut asked = None;
                    let mut records: Vec<usize> =
                        source.records.iter().map(|(at, _)| *at).collect();
                    records.retain(|at| {
                        let asking = reads.held_by(&from, *at, &kinds);
                        let is_held = asking.is_some();
                        asked = asked.take().or(asking);
                        is_held
                    });
                    if let Some(asking) = asked {
                        found.push((longer.clone(), records, asking));
                    }
                }
                ways.insert(0, longer);
            }
        }
        Ok(found)
    }

    /// The class that `?s a <class>` names.
    fn class_of(&self, triple: &TriplePattern) -> Option<String> {
        match &triple.o {
            Term::Sid(sid) => self.snapshot.decode_sid(sid),
            Term::Iri(iri) => Some(iri.to_string()),
            Term::Var(_) | Term::Value(_) => None,
        }
    }

    fn subject_of(&self, triple: &TriplePattern) -> Option<Asked> {
        match triple.s.as_var() {
            Some(var) => Some(Asked::Var(var)),
            None => iri_of(&triple.s, self.snapshot).map(Asked::Iri),
        }
    }

    fn leads_to(&self, triple: &TriplePattern, to: &Asked) -> bool {
        let object = match &triple.o {
            Term::Var(var) => Some(Asked::Var(*var)),
            Term::Sid(sid) => self
                .snapshot
                .decode_sid(sid)
                .map(|iri| Asked::Iri(iri.into())),
            Term::Iri(iri) => Some(Asked::Iri(Arc::clone(iri))),
            Term::Value(_) => None,
        };
        object.as_ref() == Some(to)
    }
}

/// The variables of `query` that a pattern can bind other than by going over graphs.
fn bound_beside_graphs(query: &Query) -> HashSet<VarId> {
    let mut bound = HashSet::new();
    crate::ir::walk::for_each_pattern(query, &mut |pattern| match pattern {
        // What is in it is visited itself.
        Pattern::Graph { .. }
        | Pattern::Optional(_)
        | Pattern::Union(_)
        | Pattern::DefaultGraphSource { .. } => {}
        Pattern::Subquery(sub) => {
            let inside = crate::ir::pattern::produced_vars_of(&sub.patterns);
            bound.extend(sub.select.iter().filter(|var| !inside.contains(var)));
        }
        other => bound.extend(other.produced_vars()),
    });
    bound
}

/// What a message says of a live property.
fn is_live(predicate: &str, source: &AttachedSource) -> String {
    let classes = source.classes_with(predicate);
    let classes: Vec<String> = classes.iter().map(|class| format!("<{class}>")).collect();
    let of = match classes.is_empty() {
        true => "nodes that come with a record".to_string(),
        false => classes.join(" and "),
    };
    format!(
        "<{predicate}> is live for {of}: its values come from the graph source '{}'.",
        source.graph_source_id
    )
}

fn triple_of(pattern: &Pattern) -> Option<&TriplePattern> {
    match pattern {
        Pattern::Triple(triple) => Some(triple),
        Pattern::ListView(list) => Some(&list.triple),
        _ => None,
    }
}

fn places(kinds: &[NodeKind], which: impl Fn(&NodeKind) -> bool) -> Vec<usize> {
    (0..kinds.len())
        .filter(|&place| which(&kinds[place]))
        .collect()
}

/// The hosts that supply `predicate`, with the places of the kinds that have it.
fn supplying(hosts: &[Host], predicate: &str) -> Vec<(usize, Vec<usize>)> {
    let has = |kind: &NodeKind| kind.predicates.iter().any(|p| p == predicate);
    let hosts = hosts.iter().enumerate();
    let hosts = hosts.map(|(at, host)| (at, places(host.kinds(), has)));
    hosts.filter(|(_, places)| !places.is_empty()).collect()
}

fn lookup(sources: Vec<LookupSource>, patterns: Vec<TriplePattern>, stored: Stored) -> Pattern {
    Pattern::Lookup(LookupBlock {
        // Of a block that is no `GRAPH`, nothing reads it.
        name: GraphName::Iri(Arc::from("live")),
        sources,
        patterns: patterns.into_iter().map(Pattern::Triple).collect(),
        stored: Some(stored),
    })
}
