//! API sources attached to a graph.
//!
//! What an attached source supplies is *live*: a pattern that reads it is written
//! as for any property of the graph, with no `GRAPH` block, and is answered by the
//! API. It is live for the classes the source's mapping gives its nodes, so two
//! classes can share a property that is live for one of them. The values the
//! graph itself stores for a live property are hidden by the view's policy
//! ([`HiddenValues`](fluree_db_policy::HiddenValues)), wherever they are read.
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

use fluree_db_core::{GraphId, LedgerSnapshot, OverlayProvider, Sid};
use fluree_db_policy::{PolicyContext, PolicyWrapper, RulesGraph};
use fluree_db_r2rml::mapping::{EdgeTo, IriForm, NodeKind};
use fluree_vocab::rdf;

use super::reach::{Asking, Reads};
use super::{iri_of, Ask, Asked, LookupBlock, LookupDescription, LookupSource};
use crate::context::{single_ledger_graph, SingleLedgerGraph};
use crate::dataset::{DataSet, GraphRef, MemberPolicy};
use crate::error::{QueryError, Result};
use crate::ir::triple::{Term, TriplePattern};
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
    /// Who reads the graph, for the provider that asks the sources. `None` for the
    /// WHERE of an update, which reads what the graph stores: one that reads a live
    /// property of a live subject is refused.
    pub reader: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

/// What is attached to each graph of a ledger that has something attached.
pub type LiveGraphs = HashMap<GraphId, Arc<Attached>>;

/// What an update is told that reads a live property.
pub(super) const OF_AN_UPDATE: &str =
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
    /// The properties it supplies.
    pub fn live(&self) -> impl Iterator<Item = &str> {
        let predicates = self.kinds.iter().flat_map(|kind| &kind.predicates);
        predicates.map(String::as_str).filter(|p| *p != rdf::TYPE)
    }

    /// The classes whose nodes have `predicate` from it.
    pub fn classes_with<'s>(&'s self, predicate: &'s str) -> BTreeSet<&'s str> {
        let kinds = self.kinds.iter();
        let kinds = kinds.filter(|kind| kind.predicates.iter().any(|p| p == predicate));
        kinds
            .flat_map(|kind| &kind.classes)
            .map(String::as_str)
            .collect()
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
    /// The subjects to ask it about: those that are one of these.
    pub live: Vec<LiveSubject>,
    /// The live property read, for messages.
    pub reads: Arc<str>,
    /// Why it cannot be asked about any of them: what is read is only in the
    /// answers about the nodes around them, and nothing leads there.
    pub refuses: Option<String>,
}

/// A kind of subject that a source supplies what is read of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSubject {
    /// The classes, any of which makes a subject of the kind live.
    pub classes: Vec<Sid>,
    /// For a node nested in another, its own IRI's form and the outer one's: the
    /// outer node is the one whose classes count, and whom the source is asked
    /// about.
    pub inside: Option<(IriForm, IriForm)>,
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

/// What the patterns of one scope read.
#[derive(Clone, Default)]
struct Scope {
    hosts: Vec<Host>,
    /// Whether it reads one graph and no more.
    is_one_graph: bool,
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
            let sources: Vec<(&AttachedSource, bool)> = attached
                .flat_map(|attached| {
                    let is_asked = attached.reader.is_some();
                    let sources = attached.sources.iter();
                    sources.map(move |source| (source, is_asked))
                })
                .collect();
            if sources.is_empty() {
                return Ok(false);
            }
            let named = self.predicates_of(query);
            for (source, is_asked) in sources {
                if source.live().any(|p| named.contains(p)) {
                    read.insert(Arc::clone(&source.graph_source_id), is_asked);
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
        let default = self.default_scope();
        self.refuse_in_modifiers(query.grouping.as_ref(), &query.order_binds, &default)?;
        if let Some(post) = &query.post_values {
            for (_, expr) in &post.then {
                self.refuse_in_expression(expr, &default)?;
            }
        }
        let patterns = std::mem::take(&mut query.patterns);
        query.patterns = self.group(patterns, &default, &[])?;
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
        let iri = |p: &crate::ir::triple::Ref| iri_of(p, self.snapshot).map(|p| p.to_string());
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
                SingleLedgerGraph::Default => self.hosts_of_graph(fluree_db_core::DEFAULT_GRAPH_ID),
                _ => Vec::new(),
            },
            (GraphName::Var(_), Some(dataset)) => dataset
                .named_graphs_iter()
                .flat_map(|(_, graph)| self.hosts_of_member(graph))
                .collect(),
            (GraphName::Var(_), None) => {
                let mut hosts = self.hosts_of(self.view.policy, self.g_id);
                for enforcer in self.view.graphs.into_iter().flat_map(GraphPolicies::own) {
                    hosts.extend(self.hosts_of(enforcer, self.g_id));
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

    /// Refuse `pattern`, which reads as `how` says, if it names a live property.
    fn refuse(&self, pattern: &Pattern, scope: &Scope, how: &str) -> Result<()> {
        for predicate in self.named_in(pattern) {
            let live = |host: &&Host| host.source().live().any(|p| p == predicate);
            if let Some(host) = scope.hosts.iter().find(live) {
                return Err(QueryError::InvalidQuery(format!(
                    "{} It cannot be read by {how}.",
                    is_live(&predicate, host.source())
                )));
            }
        }
        Ok(())
    }

    fn refuse_in(&self, patterns: &[Pattern], scope: &Scope, how: &str) -> Result<()> {
        let mut result = Ok(());
        crate::ir::walk::for_each_pattern_in(patterns, &mut |pattern| {
            if result.is_ok() {
                result = self.refuse(pattern, scope, how);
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
                result = self.refuse_in(patterns, scope, how);
            }
        });
        result
    }

    /// Rewrite a group. `around` are the triples that hold on every row it runs on.
    fn group(
        &self,
        patterns: Vec<Pattern>,
        scope: &Scope,
        around: &[TriplePattern],
    ) -> Result<Vec<Pattern>> {
        let mut out: Vec<(usize, Pattern)> = Vec::with_capacity(patterns.len());
        // The triples up to here, and all of the group's.
        let mut before = around.to_vec();
        let mut within = around.to_vec();
        within.extend(patterns.iter().filter_map(triple_of).cloned());
        // Triples are taken together only between left joins, which a pattern may
        // not move across.
        let mut run: Vec<Placed> = Vec::new();
        for (at, pattern) in patterns.into_iter().enumerate() {
            if let Some(triple) = triple_of(&pattern).cloned() {
                before.push(triple.clone());
                run.push(Placed {
                    at,
                    pattern,
                    triple,
                });
                continue;
            }
            if pattern.order_role().is_positional() {
                self.triples(std::mem::take(&mut run), scope, &before, &mut out)?;
            }
            out.push((at, self.pattern(pattern, scope, &before, &within)?));
        }
        self.triples(run, scope, &before, &mut out)?;
        out.sort_by_key(|(at, _)| *at);
        Ok(out.into_iter().map(|(_, pattern)| pattern).collect())
    }

    /// Rewrite a pattern that is no triple. `before` are the triples ahead of it,
    /// and `within` all that hold on the rows its group ends with.
    fn pattern(
        &self,
        pattern: Pattern,
        scope: &Scope,
        before: &[TriplePattern],
        within: &[TriplePattern],
    ) -> Result<Pattern> {
        let mut failed = None;
        let mut nested = |inner: Vec<Pattern>, scope: &Scope, around: &[TriplePattern]| {
            self.group(inner, scope, around).unwrap_or_else(|e| {
                failed.get_or_insert(e);
                Vec::new()
            })
        };
        let rewritten = match pattern {
            Pattern::Graph { name, patterns } => {
                let inner = self.named_scope(&name);
                if matches!(name, GraphName::Var(_)) {
                    let how = "GRAPH with a variable; name the graph";
                    self.refuse_in(&patterns, &inner, how)?;
                    Pattern::Graph { name, patterns }
                } else {
                    let patterns = nested(patterns, &inner, &[]);
                    Pattern::Graph { name, patterns }
                }
            }
            Pattern::Service(ref service) => {
                self.refuse(&pattern, &self.service_scope(&service.endpoint), "SERVICE")?;
                pattern
            }
            // Written by the reader of `GRAPH` blocks over sources.
            Pattern::Lookup(_) => pattern,
            Pattern::Filter(mut expr) => {
                expr.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, within);
                });
                Pattern::Filter(expr)
            }
            Pattern::Bind { var, mut expr } => {
                expr.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, before);
                });
                Pattern::Bind { var, expr }
            }
            Pattern::Unwind { var, mut list } => {
                list.for_each_embedded_patterns_mut(&mut |inner| {
                    *inner = nested(std::mem::take(inner), scope, before);
                });
                Pattern::Unwind { var, list }
            }
            Pattern::PropertyPath(_) => {
                self.refuse(&pattern, scope, "a property path that repeats")?;
                pattern
            }
            Pattern::ShortestPath(_) => {
                self.refuse(&pattern, scope, "a shortest path")?;
                pattern
            }
            Pattern::EdgeAnnotation { .. } => {
                let how = "a pattern on the annotations of its triples, which are on the stored \
                           ones";
                self.refuse(&pattern, scope, how)?;
                pattern.map_subpatterns(&mut |inner| nested(inner, scope, before))
            }
            // Evaluated on their own, whatever is around them.
            Pattern::Minus(inner) => Pattern::Minus(nested(inner, scope, &[])),
            Pattern::Subquery(sub) => {
                self.refuse_in_modifiers(sub.grouping.as_ref(), &sub.order_binds, scope)?;
                Pattern::Subquery(sub).map_subpatterns(&mut |inner| nested(inner, scope, &[]))
            }
            Pattern::Exists(inner) => Pattern::Exists(nested(inner, scope, within)),
            Pattern::NotExists(inner) => Pattern::NotExists(nested(inner, scope, within)),
            other => other.map_subpatterns(&mut |inner| nested(inner, scope, before)),
        };
        match failed {
            Some(e) => Err(e),
            None => Ok(rewritten),
        }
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

    /// Rewrite triples that join each other freely. `edges` are those that can lead
    /// to their subjects.
    fn triples(
        &self,
        run: Vec<Placed>,
        scope: &Scope,
        edges: &[TriplePattern],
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
            self.type_triple(placed, scope, edges, &mut components, out)?;
        }
        for component in components {
            let at = component.at();
            out.push((at, self.block(component, scope, edges)?));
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
        let asking = self.asking(&scope.hosts[*a], &together)?;
        Ok(asks_about(&asking, &outer.subject))
    }

    /// Place `?m a ex:Method`. A node that comes with an answer has the class the
    /// mapping gives it. The class of any other is the one the graph holds, which is
    /// what makes it live or not.
    fn type_triple(
        &self,
        placed: Placed,
        scope: &Scope,
        edges: &[TriplePattern],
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
                if asks_about(&self.asking(host, &together)?, &component.subject) {
                    component.rest.push(placed);
                    return Ok(());
                }
            }
        }
        let mut hosts = Vec::new();
        for (at, host) in scope.hosts.iter().enumerate() {
            let places: Vec<usize> = places(host.kinds(), gives);
            if !places.is_empty() && self.way_to(host, &placed.triple, edges)?.is_some() {
                hosts.push((at, places));
            }
        }
        if hosts.is_empty() {
            out.push((placed.at, placed.pattern));
            return Ok(());
        }
        let component = Component {
            hosts,
            subject,
            star: vec![placed],
            rest: Vec::new(),
        };
        out.push((component.at(), self.apart(component, scope, edges)?));
        Ok(())
    }

    /// The block that answers `component`.
    fn block(
        &self,
        component: Component,
        scope: &Scope,
        edges: &[TriplePattern],
    ) -> Result<Pattern> {
        if !scope.is_one_graph {
            return self.apart(component, scope, edges);
        }
        let patterns: Vec<TriplePattern> = component.triples().cloned().collect();
        let mut sources = Vec::with_capacity(component.hosts.len());
        for (host, places) in &component.hosts {
            sources.push(self.source(&scope.hosts[*host], places, &patterns, edges)?);
        }
        // For a subject that is not live, what follows it in the graph is read as
        // if written alone.
        let mut stored: Vec<(usize, Pattern)> = component
            .star
            .into_iter()
            .map(|placed| (placed.at, placed.pattern))
            .collect();
        self.triples(component.rest, scope, &[], &mut stored)?;
        Ok(lookup(
            sources,
            patterns,
            Stored {
                patterns: stored.into_iter().map(|(_, pattern)| pattern).collect(),
                always: false,
            },
        ))
    }

    /// The block for one triple that both a source and a graph may hold.
    fn apart(
        &self,
        component: Component,
        scope: &Scope,
        edges: &[TriplePattern],
    ) -> Result<Pattern> {
        let patterns: Vec<TriplePattern> = component.triples().cloned().collect();
        let mut sources = Vec::with_capacity(component.hosts.len());
        for (host, places) in &component.hosts {
            sources.push(self.source(&scope.hosts[*host], places, &patterns, edges)?);
        }
        let stored = component.star.into_iter().map(|placed| placed.pattern);
        Ok(lookup(
            sources,
            patterns,
            Stored {
                patterns: stored.collect(),
                always: true,
            },
        ))
    }

    /// How `host` is asked for `patterns`, which are on one subject that it can be
    /// asked about, or on one that `edges` lead to from such a one.
    fn source(
        &self,
        host: &Host,
        places: &[usize],
        patterns: &[TriplePattern],
        edges: &[TriplePattern],
    ) -> Result<LookupSource> {
        let source = host.source();
        let id = &source.graph_source_id;
        let kinds = host.kinds();
        let description = &self.described[id];
        let first = &patterns[0];
        let is_type = iri_of(&first.p, self.snapshot).as_deref() == Some(rdf::TYPE);
        // The class of a node is asked only of an answer that leads to it.
        let alone = match is_type {
            true => None,
            false => self.asked_once(host, patterns)?,
        };
        let way = match alone {
            Some(asking) => Some((Vec::new(), asking)),
            None => self.way_to_all(host, patterns, edges)?,
        };
        let (leading, asking, refuses) = match way {
            Some((leading, asking)) => (leading, asking, None),
            // It has to be known all the same whether the subject is live.
            None => {
                let subject = self.subject_of(first).ok_or_else(|| {
                    QueryError::Internal("a live property of a subject with no name".into())
                })?;
                let read = patterns
                    .iter()
                    .filter_map(|tp| iri_of(&tp.p, self.snapshot));
                let ask = Ask {
                    subject,
                    predicates: read.collect(),
                    nested: Vec::new(),
                    advice: None,
                };
                let predicate = iri_of(&first.p, self.snapshot).unwrap_or_default();
                let refuses = format!(
                    "{} It is only in the answers about the nodes that lead to it, so a query \
                     has to come to it from one, in the same group. To read the stored value, \
                     list it in f:keepStored.",
                    is_live(&predicate, source)
                );
                let asking = Asking {
                    asks: vec![ask],
                    apart: false,
                };
                (Vec::new(), asking, Some(refuses))
            }
        };
        let graph = RulesGraph {
            snapshot: Arc::clone(&host.attached.snapshot),
            overlay: Arc::clone(&host.attached.overlay),
            t: host.attached.t,
            g_id: host.g_id,
        };
        let asked = match (&*leading, &refuses) {
            ([], _) => places.to_vec(),
            ([first, ..], _) => {
                let predicate = iri_of(&first.p, self.snapshot).unwrap_or_default();
                let supplies = |kind: &NodeKind| kind.predicates.iter().any(|p| **p == *predicate);
                self::places(kinds, supplies)
            }
        };
        let live = asked
            .into_iter()
            .filter(|&place| refuses.is_some() || kinds[place].askable)
            .map(|place| {
                let kind = &kinds[place];
                let root = &kinds[kind.root];
                // One that cannot be asked about is known by its own class.
                let is_own = place == kind.root || refuses.is_some();
                let of = if is_own { kind } else { root };
                let encode = |class: &String| graph.snapshot.encode_iri(class);
                LiveSubject {
                    classes: of.classes.iter().filter_map(encode).collect(),
                    inside: (!is_own).then(|| (kind.iri.clone(), root.iri.clone())),
                }
            })
            .fold(Vec::new(), |mut live, subject| {
                if !live.contains(&subject) {
                    live.push(subject);
                }
                live
            });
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
        let matched: Vec<&TriplePattern> = leading.iter().chain(patterns).collect();
        let required = matched.iter().filter_map(|tp| iri_of(&tp.p, self.snapshot));
        // Said outright where there is no rule: a source read under no policy, in a
        // query that has one, is refused.
        let policy = match &host.attached.policy {
            Some(policy) => PolicyContext::clone(policy),
            None => PolicyContext::new(PolicyWrapper::root(), None),
        };
        let policy = Arc::new(policy.decided_in(graph.clone()));
        let reads = iri_of(&first.p, self.snapshot).unwrap_or_default();
        let refuses = match host.attached.reader {
            Some(_) => refuses,
            None => Some(format!("{} {OF_AN_UPDATE}", is_live(&reads, source))),
        };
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
                patterns: matched.into_iter().cloned().map(Pattern::Triple).collect(),
                live,
                reads,
                refuses,
            })),
        })
    }

    /// What `host` is asked for `patterns`, if it is about one subject.
    fn asked_once(&self, host: &Host, patterns: &[TriplePattern]) -> Result<Option<Asking>> {
        let asking = self.asking(host, patterns)?;
        Ok(asking.filter(|asking| asking.asks.len() == 1))
    }

    /// What `host` is asked for `patterns`; `None` when some are on a node that no
    /// request can be about and none of the others leads to.
    fn asking(&self, host: &Host, patterns: &[TriplePattern]) -> Result<Option<Asking>> {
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
        let reads = Reads::of(&patterns, self.snapshot)?;
        Ok(reads.asking(&host.source().graph_source_id, &kinds).ok())
    }

    /// The triples of `edges` that lead to the subject of `patterns` from one the
    /// source can be asked about, and what it is then asked.
    fn way_to_all(
        &self,
        host: &Host,
        patterns: &[TriplePattern],
        edges: &[TriplePattern],
    ) -> Result<Option<(Vec<TriplePattern>, Asking)>> {
        let mut ways: Vec<Vec<TriplePattern>> = vec![Vec::new()];
        while let Some(way) = ways.pop() {
            let first = way.first().unwrap_or(&patterns[0]);
            let Some(subject) = self.subject_of(first) else {
                continue;
            };
            for edge in edges {
                if way.contains(edge)
                    || patterns.contains(edge)
                    || !self.leads_to(edge, &subject)
                    || !leads(host.kinds(), &iri_of(&edge.p, self.snapshot))
                {
                    continue;
                }
                let longer: Vec<TriplePattern> = [edge].into_iter().chain(&way).cloned().collect();
                let together: Vec<_> = longer.iter().chain(patterns).cloned().collect();
                let asked = self.asked_once(host, &together)?;
                let from = self.subject_of(edge);
                match asked.filter(|asking| Some(&asking.asks[0].subject) == from.as_ref()) {
                    Some(asking) => return Ok(Some((longer, asking))),
                    None => ways.insert(0, longer),
                }
            }
        }
        Ok(None)
    }

    fn way_to(
        &self,
        host: &Host,
        triple: &TriplePattern,
        edges: &[TriplePattern],
    ) -> Result<Option<(Vec<TriplePattern>, Asking)>> {
        self.way_to_all(host, std::slice::from_ref(triple), edges)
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

/// What a message says of a live property.
fn is_live(predicate: &str, source: &AttachedSource) -> String {
    let classes = source.classes_with(predicate);
    let classes: Vec<String> = classes.iter().map(|class| format!("<{class}>")).collect();
    format!(
        "<{predicate}> is live for {}: its values come from the graph source '{}'.",
        classes.join(" and "),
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

/// Whether `predicate` leads to a node that comes with the answer.
fn leads(kinds: &[NodeKind], predicate: &Option<Arc<str>>) -> bool {
    let Some(predicate) = predicate else {
        return false;
    };
    let mut edges = kinds.iter().flat_map(|kind| &kind.edges);
    edges.any(|(p, to)| {
        **p == **predicate
            && match to {
                EdgeTo::Node(_) => true,
                EdgeTo::Reference { within, .. } => !within.is_empty(),
            }
    })
}

fn asks_about(asking: &Option<Asking>, subject: &Asked) -> bool {
    let asks = asking.as_ref().map(|asking| &*asking.asks);
    matches!(asks, Some([ask]) if ask.subject == *subject)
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
