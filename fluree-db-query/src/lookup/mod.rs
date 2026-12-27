//! Graph sources that answer only about subjects a query has already found.
//!
//! An HTTP API has no table to scan: it is asked about one payee, not for all
//! of them. A `GRAPH` block over such a source can run only once every subject
//! it reads is bound, on every row. That is a condition for a right answer,
//! not a way to a faster one, so it is settled before anything runs:
//! [`tag_query`] turns each such block into a [`Pattern::Lookup`] that carries
//! what it must be given, and refuses the query unless some order of its
//! patterns gives it that. A refusal therefore always comes before the first
//! request.
//!
//! From there the planner places a block after the patterns that bind its
//! subjects ([`subjects_wanted`]), and
//! [`LookupOperator`](crate::r2rml::LookupOperator) runs it, checking its rows
//! again.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use fluree_db_core::{GraphDbRef, LedgerSnapshot};
use fluree_db_r2rml::mapping::{CompiledR2rmlMapping, NodeKind};

use self::attach::Attachments;
use self::reach::{Asking, Reads};

mod attach;
mod reach;

pub use self::attach::{Attached, AttachedSource, AttachedTo, LiveGraphs, Stored, ViewReads};
pub use self::reach::Advice;
use crate::binding::UnmatchedOptional;
use crate::dataset::{DataSet, MemberKind};
use crate::error::{QueryError, Result};
use crate::ir::pattern::OrderRole;
use crate::ir::triple::Ref;
use crate::ir::{Expression, GraphName, Grouping, Pattern, Query, ServiceEndpoint, ServicePattern};
use crate::planner::{left_join_order_barriers, must_bind_vars, BindTargets};
use crate::r2rml::R2rmlProvider;
use crate::service::ServiceOperator;
use crate::var_registry::{VarId, VarRegistry};

/// What a source that answers only by lookup is, as its provider describes it.
#[derive(Debug, Clone, Default)]
pub struct LookupDescription {
    /// The triples its answers can hold.
    pub mapping: Arc<CompiledR2rmlMapping>,
    /// Each request it can make, for `explain`: placeholders, never a value.
    pub requests: Vec<LookupRequest>,
    /// The kinds of node its answers hold.
    pub kinds: Vec<NodeKind>,
    /// What it cannot be asked in this query, whatever the query binds.
    pub refused: Vec<LookupRefused>,
}

/// Predicates that a source cannot be asked for in one query, and why: their
/// request needs a value that whoever runs the query did not give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupRefused {
    pub predicates: Vec<Arc<str>>,
    pub why: String,
}

/// One request a source can make, described.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupRequest {
    /// The method and URL template.
    pub request: String,
    /// The IRI template of the subjects it can be asked about.
    pub subject: String,
    /// What must be true of a subject before it is asked about, and where.
    /// `None` when the source itself checks the caller.
    pub check: Option<String>,
}

/// A `GRAPH` block over sources that answer only by lookup, or patterns of a graph
/// that such sources are attached to.
#[derive(Debug, Clone)]
pub struct LookupBlock {
    pub name: GraphName,
    /// The sources the block reads. One for a constant name; for `GRAPH ?g`,
    /// each member of the dataset that maps something the block asks for.
    pub sources: Vec<LookupSource>,
    pub patterns: Vec<Pattern>,
    /// What the graph itself is asked, where its sources are attached to it.
    pub stored: Option<Stored>,
}

/// One source of a [`LookupBlock`], and what the block asks it.
#[derive(Debug, Clone)]
pub struct LookupSource {
    /// The name the dataset knows it by.
    pub graph: Arc<str>,
    /// The name its provider knows it by.
    pub graph_source_id: Arc<str>,
    pub description: Arc<LookupDescription>,
    pub asks: Vec<Ask>,
    /// Whether each row reads only the answers about its own subjects. One node
    /// can be inside several, and they may not agree on it.
    pub apart: bool,
    /// The predicates every solution of the block has a triple of.
    pub required: Vec<Arc<str>>,
    /// For a source attached to a graph, which has patterns of its own.
    pub attached: Option<Arc<AttachedTo>>,
}

impl LookupSource {
    /// The patterns of `block` as this source is asked for them.
    pub fn patterns<'b>(&'b self, block: &'b LookupBlock) -> &'b [Pattern] {
        self.attached
            .as_ref()
            .map_or(&block.patterns, |attached| &attached.patterns)
    }

    /// The variables it is asked about.
    fn asked(&self) -> impl Iterator<Item = VarId> + '_ {
        self.asks.iter().filter_map(|ask| match ask.subject {
            Asked::Var(var) => Some(var),
            Asked::Iri(_) => None,
        })
    }

    /// Whether it is asked on every row, and not only on those that some link holds on.
    fn is_certain(&self) -> bool {
        let attached = self.attached.as_ref();
        attached.is_none_or(|attached| attached.is_certain)
    }
}

/// What a block reads of one subject that nothing in the block leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    pub subject: Asked,
    /// Those the source maps.
    pub predicates: Vec<Arc<str>>,
    /// Those read of the nodes inside the answer.
    pub nested: Vec<Arc<str>>,
    /// What to tell the author if nothing outside the block binds it either.
    pub advice: Option<Advice>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Asked {
    Var(VarId),
    Iri(Arc<str>),
}

impl LookupBlock {
    /// The variables it runs after whatever may bind.
    pub fn inputs(&self) -> impl Iterator<Item = VarId> + '_ {
        let asked = self.sources.iter().flat_map(LookupSource::asked);
        asked.chain(self.uncertain_links().flat_map(Pattern::referenced_vars))
    }

    /// The links to what it reads that may not hold on every row.
    pub fn uncertain_links(&self) -> impl Iterator<Item = &Pattern> {
        let attached = self.sources.iter().filter_map(|s| s.attached.as_ref());
        attached.flat_map(|attached| attached.uncertain_links())
    }

    /// Those of them that must be bound, on every row.
    pub fn needs(&self) -> impl Iterator<Item = VarId> + '_ {
        let sources = self.sources.iter().filter(|source| source.is_certain());
        sources.flat_map(LookupSource::asked)
    }

    pub fn referenced_vars(&self) -> Vec<VarId> {
        // The nodes that lead to an attached source's own are read too.
        let attached = self.sources.iter().filter_map(|s| s.attached.as_ref());
        let patterns = attached.flat_map(|attached| &attached.patterns);
        let patterns = self.patterns.iter().chain(patterns);
        self.with_name(patterns.flat_map(Pattern::referenced_vars))
    }

    pub fn produced_vars(&self) -> Vec<VarId> {
        self.with_name(self.patterns.iter().flat_map(Pattern::produced_vars))
    }

    fn with_name(&self, vars: impl Iterator<Item = VarId>) -> Vec<VarId> {
        let name = match &self.name {
            GraphName::Var(var) => Some(*var),
            GraphName::Iri(_) => None,
        };
        vars.chain(name).collect()
    }

    pub fn substitute_var(&mut self, old: VarId, new: VarId) {
        if self.name == GraphName::Var(old) {
            self.name = GraphName::Var(new);
        }
        for source in &mut self.sources {
            for ask in &mut source.asks {
                if ask.subject == Asked::Var(old) {
                    ask.subject = Asked::Var(new);
                }
            }
        }
        self.for_each_list(&mut |patterns| {
            for pattern in patterns {
                pattern.substitute_var(old, new);
            }
        });
    }

    /// Call `f` on each list of patterns the block matches: what it is, and what
    /// each source and the graph itself are asked of it.
    pub(crate) fn for_each_list(&mut self, f: &mut dyn FnMut(&mut Vec<Pattern>)) {
        f(&mut self.patterns);
        for source in &mut self.sources {
            if let Some(attached) = &mut source.attached {
                f(&mut Arc::make_mut(attached).patterns);
            }
        }
        if let Some(stored) = &mut self.stored {
            f(&mut stored.patterns);
        }
    }
}

/// Why a block cannot be given a subject it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    Unbound,
    /// Bound by an `OPTIONAL`, one branch of a `UNION`, or a `VALUES` with an
    /// `UNDEF`.
    OnSomeRows,
    /// Bound on every row, but only once a left join that needs it has run.
    TooLate,
    /// Bound only by another lookup, which waits for this one in turn.
    Circular,
    /// Bound around a `MINUS` or a sub-`SELECT`, which SPARQL evaluates alone.
    Outside(&'static str),
    /// Bound in the block itself, in a way that does not do.
    Within(Advice),
}

/// A query refused because a block may run without a subject it reads. Typed
/// because planning has no variable names;
/// [`QueryError::name_variables`] writes them in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupRefusal {
    pub var: VarId,
    pub graph_source_id: Arc<str>,
    /// The live property read, where the source is attached to the graph.
    pub live: Option<Arc<str>>,
    pub missing: Missing,
}

impl LookupRefusal {
    pub fn message(&self) -> String {
        self.message_with(&format!("{:?}", self.var))
    }

    pub fn named_message(&self, vars: &VarRegistry) -> String {
        match vars.try_name(self.var) {
            // The middle of a property path, or a blank node.
            Some(name) if crate::var_registry::is_internal_var_name(name) => {
                self.message_with("a subject the query does not name")
            }
            Some(name) => self.message_with(name),
            None => self.message(),
        }
    }

    fn message_with(&self, var: &str) -> String {
        let source = &self.graph_source_id;
        if let Some(live) = &self.live {
            let why = match self.missing {
                Missing::Unbound | Missing::Within(_) => format!(
                    "nothing else binds {var}. Narrow it down with another pattern, such as its \
                     class, or with VALUES"
                ),
                Missing::OnSomeRows => format!(
                    "{var} is bound on some rows only, by an OPTIONAL, one branch of a UNION, or \
                     a VALUES with UNDEF. Read the property in the OPTIONAL or the branch that \
                     binds it"
                ),
                Missing::TooLate => format!(
                    "{var} is bound only after the OPTIONAL that reads it, or after a MINUS in \
                     between. Write the pattern that binds it first"
                ),
                Missing::Circular => format!(
                    "only another live property binds {var}, and it waits for this one. Bind one \
                     of them with a stored pattern, or with VALUES"
                ),
                Missing::Outside(within) => format!(
                    "SPARQL evaluates {within} on its own, so the {var} bound outside is not the \
                     one inside. Repeat the pattern that binds {var} inside"
                ),
            };
            return format!(
                "<{live}> is live: its values come from the graph source '{source}', which \
                 answers only about subjects the query has already found, and {why}"
            );
        }
        let why = match self.missing {
            Missing::Unbound => {
                format!("nothing binds {var}. Bind it with a pattern over a ledger, or with VALUES")
            }
            Missing::OnSomeRows => format!(
                "{var} is bound on some rows only, by an OPTIONAL, one branch of a UNION, or a \
                 VALUES with UNDEF. Move the GRAPH block into the OPTIONAL or the branch that \
                 binds it"
            ),
            Missing::TooLate => format!(
                "{var} is bound only after the OPTIONAL that reads it, or after a MINUS in \
                 between. Write the pattern that binds it first"
            ),
            Missing::Circular => format!(
                "only another GRAPH block binds {var}, and it waits for this one. Bind one of \
                 them with a pattern over a ledger, or with VALUES"
            ),
            Missing::Within(Advice::OneGroup) => format!(
                "{var} is bound in this block on some rows only. Read it in the same OPTIONAL or \
                 UNION branch that binds it"
            ),
            Missing::Within(Advice::SecondBlock) => format!(
                "{var} is a value of this block that another request describes. Use it in a \
                 second GRAPH block"
            ),
            Missing::Outside(within) => format!(
                "SPARQL evaluates {within} on its own, so the {var} bound outside is not the one \
                 inside. Repeat the pattern that binds {var} inside"
            ),
        };
        format!(
            "graph source '{source}' answers only about subjects the query has already found, and \
             {why}"
        )
    }
}

/// The lookup sources a query names, by the name the query gives them.
struct Sources {
    named: BTreeMap<Arc<str>, LookupSource>,
}

/// Turn each `GRAPH` block of `query` over a source that answers only by
/// lookup into a [`Pattern::Lookup`], and refuse the query if one could run
/// without the subjects it reads.
///
/// `target` is what the query reads when it names no dataset. A query over
/// ledgers alone asks the provider nothing, so it does not depend on the
/// registry of graph sources.
///
/// What the query reads of the sources attached to its graphs, which `view` carries
/// or the members of its dataset do, becomes such blocks too ([`attach`]).
pub async fn tag_query<'a>(
    query: &mut Query,
    db: GraphDbRef<'a>,
    target: MemberKind,
    dataset: Option<&'a DataSet<'a>>,
    view: ViewReads<'a>,
    provider: Option<&dyn R2rmlProvider>,
) -> Result<()> {
    let snapshot = db.snapshot;
    let sources = match provider {
        Some(provider) => Sources::named_by(query, snapshot, target, dataset, provider).await?,
        None => Sources {
            named: BTreeMap::new(),
        },
    };
    let is_named = !sources.named.is_empty();
    if is_named {
        refuse_in_modifiers(query.grouping.as_ref(), &query.order_binds, &sources)?;
        if let Some(post) = &query.post_values {
            for (_, expr) in &post.then {
                refuse_in_expression(expr, &sources)?;
            }
        }
        let patterns = std::mem::take(&mut query.patterns);
        query.patterns = sources.tag(patterns, snapshot)?;
    }
    let attachments = Attachments::new(snapshot, db.t, db.g_id, dataset, view);
    // Boxed: every query would carry its state otherwise.
    let is_live = attachments.is_any() && Box::pin(attachments.rewrite(query, provider)).await?;
    if is_live || is_named {
        check_group(&query.patterns, &Around::query(query.unmatched_optional))?;
    }
    Ok(())
}

/// Refuse the WHERE of an update, over `dataset`, that reads a live property: before
/// it runs, if it could read any subject's, or once it comes to a live subject. The
/// graphs with something attached say so on their members.
///
/// `replaced` are the variables that hold a value only to delete it. What the graph
/// stores is what there is to delete, so the patterns that bind them are left as they
/// are.
pub async fn refuse_live(
    patterns: &mut Vec<Pattern>,
    replaced: HashSet<VarId>,
    db: GraphDbRef<'_>,
    dataset: &DataSet<'_>,
    unmatched_optional: UnmatchedOptional,
) -> Result<()> {
    let mut query = Query::new(Default::default());
    query.patterns = std::mem::take(patterns);
    let view = ViewReads::default();
    let attachments = Attachments::new(db.snapshot, db.t, db.g_id, Some(dataset), view);
    let attachments = attachments.replacing(replaced);
    let is_read = attachments.rewrite(&mut query, None).await?;
    *patterns = query.patterns;
    if !is_read {
        return Ok(());
    }
    check_group(patterns, &Around::query(unmatched_optional)).map_err(|e| match e {
        QueryError::LookupInput(LookupRefusal {
            live: Some(live),
            graph_source_id: source,
            ..
        }) => QueryError::InvalidQuery(format!(
            "<{live}> is live: its values come from the graph source '{source}'. {}",
            attach::OF_AN_UPDATE
        )),
        e => e,
    })
}

impl Sources {
    async fn named_by(
        query: &Query,
        snapshot: &LedgerSnapshot,
        target: MemberKind,
        dataset: Option<&DataSet<'_>>,
        provider: &dyn R2rmlProvider,
    ) -> Result<Self> {
        let mut names: BTreeSet<Arc<str>> = BTreeSet::new();
        let mut services: BTreeSet<String> = BTreeSet::new();
        let mut ranges = false;
        crate::ir::walk::for_each_pattern(query, &mut |pattern| match pattern {
            Pattern::Graph {
                name: GraphName::Iri(iri),
                ..
            } => {
                names.insert(Arc::clone(iri));
            }
            Pattern::Graph {
                name: GraphName::Var(_),
                ..
            } => ranges = true,
            // A SILENT one asks for no error.
            Pattern::Service(ServicePattern {
                silent: false,
                endpoint: ServiceEndpoint::Iri(endpoint),
                ..
            }) => services.extend(ServiceOperator::parse_fluree_ledger_ref(endpoint)),
            _ => {}
        });
        let mut named = BTreeMap::new();
        let mut add = |graph: &Arc<str>, id: &Arc<str>, description| {
            named.insert(
                Arc::clone(graph),
                LookupSource {
                    graph: Arc::clone(graph),
                    graph_source_id: Arc::clone(id),
                    description,
                    asks: Vec::new(),
                    apart: false,
                    required: Vec::new(),
                    attached: None,
                },
            );
        };
        let Some(dataset) = dataset else {
            // A query on a graph source alone, which the caller scoped to it.
            // Any other source a `GRAPH` reaches here is outside the query's
            // dataset, and its own reader refuses it.
            let own = names
                .iter()
                .find(|name| target == MemberKind::GraphSource && ***name == *snapshot.ledger_id);
            if let Some(name) = own {
                if let Some(description) = provider.lookup_source(name).await? {
                    add(name, name, description);
                }
            }
            return Ok(Self { named });
        };
        for name in &names {
            match dataset.named_graph(name) {
                Some(graph) if graph.kind == MemberKind::Native => {}
                Some(graph) => {
                    if let Some(description) = provider.lookup_source(&graph.ledger_id).await? {
                        add(name, &graph.ledger_id, description);
                    }
                }
                // A graph outside the dataset matches nothing, which here
                // would read as "the source has no answer". Whether it is one
                // only decides the message, so failing to learn it is no error.
                None if matches!(provider.lookup_source(name).await, Ok(Some(_))) => {
                    return Err(QueryError::InvalidQuery(format!(
                        "GRAPH <{name}> names a graph source that is not in the query's dataset. \
                         Add it with FROM NAMED <{name}> (JSON-LD: \"fromNamed\")"
                    )));
                }
                None => {}
            }
        }
        // A SERVICE reads its body from the member's own index, and a source has
        // none there: it would match nothing.
        for id in services {
            let member = dataset.service_member(&id).ok().flatten();
            let Some(graph) = member.filter(|graph| graph.kind != MemberKind::Native) else {
                continue;
            };
            if provider.lookup_source(&graph.ledger_id).await?.is_some() {
                return Err(QueryError::InvalidQuery(format!(
                    "SERVICE cannot read the graph source '{id}', which answers only about \
                     subjects the query has already found. Read it in a GRAPH block"
                )));
            }
        }
        if ranges {
            for (name, graph) in dataset.named_graphs_iter() {
                if graph.kind != MemberKind::Native {
                    if let Some(description) = provider.lookup_source(&graph.ledger_id).await? {
                        add(name, &graph.ledger_id, description);
                    }
                }
            }
        }
        Ok(Self { named })
    }

    fn tag(&self, patterns: Vec<Pattern>, snapshot: &LedgerSnapshot) -> Result<Vec<Pattern>> {
        let mut out = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            match pattern {
                Pattern::Graph { name, patterns } => {
                    let sources: Vec<&LookupSource> = match &name {
                        GraphName::Iri(iri) => self.named.get(iri).into_iter().collect(),
                        GraphName::Var(_) => self.named.values().collect(),
                    };
                    if sources.is_empty() {
                        out.push(Pattern::Graph {
                            name,
                            patterns: self.tag(patterns, snapshot)?,
                        });
                    } else {
                        block(name, patterns, &sources, snapshot, &mut out)?;
                    }
                }
                // Another endpoint, or a ledger of its own dataset.
                Pattern::Service(_) => out.push(pattern),
                Pattern::Filter(mut expr) => {
                    self.tag_expression(&mut expr, snapshot)?;
                    out.push(Pattern::Filter(expr));
                }
                Pattern::Bind { var, mut expr } => {
                    self.tag_expression(&mut expr, snapshot)?;
                    out.push(Pattern::Bind { var, expr });
                }
                Pattern::Unwind { var, mut list } => {
                    self.tag_expression(&mut list, snapshot)?;
                    out.push(Pattern::Unwind { var, list });
                }
                other => {
                    if let Pattern::Subquery(sub) = &other {
                        refuse_in_modifiers(sub.grouping.as_ref(), &sub.order_binds, self)?;
                    }
                    let mut failed = None;
                    let tagged = other.map_subpatterns(&mut |inner| {
                        self.tag(inner, snapshot).unwrap_or_else(|e| {
                            failed.get_or_insert(e);
                            Vec::new()
                        })
                    });
                    match failed {
                        Some(e) => return Err(e),
                        None => out.push(tagged),
                    }
                }
            }
        }
        Ok(out)
    }

    fn tag_expression(&self, expr: &mut Expression, snapshot: &LedgerSnapshot) -> Result<()> {
        let mut result = Ok(());
        expr.for_each_embedded_patterns_mut(&mut |patterns| match self
            .tag(std::mem::take(patterns), snapshot)
        {
            Ok(tagged) => *patterns = tagged,
            Err(e) => result = Err(e),
        });
        result
    }

    fn reads(&self, name: &GraphName) -> bool {
        match name {
            GraphName::Iri(iri) => self.named.contains_key(iri),
            GraphName::Var(_) => true,
        }
    }
}

/// Push `GRAPH name { patterns }` over `sources` onto `out`.
fn block(
    name: GraphName,
    patterns: Vec<Pattern>,
    sources: &[&LookupSource],
    snapshot: &LedgerSnapshot,
    out: &mut Vec<Pattern>,
) -> Result<()> {
    let mut patterns = crate::list_view::without_list_view(&patterns);
    let reads = Reads::of(&patterns, snapshot)?;
    let required: Vec<Arc<str>> = patterns
        .iter()
        .filter_map(|pattern| iri_of(&pattern.as_triple()?.p, snapshot))
        .collect();
    let sources: Vec<LookupSource> = sources
        .iter()
        .map(|source| {
            let kinds = &source.description.kinds;
            // It does not map something every solution has, so nothing matches.
            let maps = |p: &Arc<str>| {
                kinds
                    .iter()
                    .any(|kind| kind.predicates.contains(&p.to_string()))
            };
            let asking = match required.iter().all(maps) {
                true => reads.asking(&source.graph_source_id, kinds)?,
                false => Asking::default(),
            };
            Ok(LookupSource {
                asks: asking.asks,
                apart: asking.apart,
                required: required.clone(),
                ..(*source).clone()
            })
        })
        .collect::<Result<_>>()?;
    // `GRAPH ?g` ranges over each member, and one that maps nothing the block
    // asks for has no answer to give.
    let sources: Vec<LookupSource> = sources
        .into_iter()
        .filter(|source| !source.asks.is_empty() || matches!(name, GraphName::Iri(_)))
        .collect();
    // Before anything runs, so an earlier block makes no request either.
    for source in &sources {
        let asks = source.asks.iter();
        let read: BTreeSet<&Arc<str>> = asks
            .flat_map(|ask| ask.predicates.iter().chain(&ask.nested))
            .collect();
        let asked = |p: &Arc<str>| read.contains(p);
        let mut refused = source.description.refused.iter();
        if let Some(refused) = refused.find(|refused| refused.predicates.iter().any(asked)) {
            return Err(QueryError::InvalidQuery(format!(
                "graph source '{}' {}",
                source.graph_source_id, refused.why
            )));
        }
    }
    if sources.is_empty() {
        out.push(Pattern::Graph { name, patterns });
        return Ok(());
    }
    // A `VALUES` reads no graph, so inside the block it binds the subjects as
    // well as one beside it, unless a left join comes first.
    let leading = patterns
        .iter()
        .take_while(|p| !p.order_role().is_positional())
        .count();
    let mut at = 0;
    patterns.retain(|pattern| {
        let hoisted = at < leading && matches!(pattern, Pattern::Values { .. });
        at += 1;
        if hoisted {
            out.push(pattern.clone());
        }
        !hoisted
    });
    out.push(Pattern::Lookup(LookupBlock {
        name,
        sources,
        patterns,
        stored: None,
    }));
    Ok(())
}

fn iri_of(term: &Ref, snapshot: &LedgerSnapshot) -> Option<Arc<str>> {
    match term {
        Ref::Var(_) => None,
        Ref::Iri(iri) => Some(Arc::clone(iri)),
        Ref::Sid(sid) => snapshot.decode_sid(sid).map(Arc::from),
    }
}

/// What a query calls a pattern a block cannot hold.
fn kind_of(pattern: &Pattern) -> &'static str {
    match pattern {
        Pattern::PropertyPath(_) => "a property path that repeats",
        Pattern::ShortestPath(_) => "a shortest path",
        Pattern::Subquery(_) => "a sub-SELECT",
        Pattern::Unwind { .. } => "an UNWIND",
        Pattern::Graph { .. } | Pattern::Lookup(_) => "another GRAPH block",
        Pattern::Service(_) => "a SERVICE",
        Pattern::EdgeAnnotation { .. } => "an annotated edge",
        _ => "this kind of pattern",
    }
}

/// Refuse a lookup in the `HAVING`, `SELECT` or `ORDER BY` of a group: its rows
/// are groups, and nothing gathers them for one request.
fn refuse_in_modifiers(
    grouping: Option<&Grouping>,
    order_binds: &[(VarId, Expression)],
    sources: &Sources,
) -> Result<()> {
    if let Some(
        Grouping::Implicit { having, binds, .. } | Grouping::Explicit { having, binds, .. },
    ) = grouping
    {
        for expr in having.iter().chain(binds.iter().map(|(_, expr)| expr)) {
            refuse_in_expression(expr, sources)?;
        }
    }
    order_binds
        .iter()
        .try_for_each(|(_, expr)| refuse_in_expression(expr, sources))
}

fn refuse_in_expression(expr: &Expression, sources: &Sources) -> Result<()> {
    let mut found = false;
    expr.for_each_embedded_patterns(&mut |patterns| {
        crate::ir::walk::for_each_pattern_in(patterns, &mut |pattern| {
            if let Pattern::Graph { name, .. } = pattern {
                found |= sources.reads(name);
            }
        });
    });
    if found {
        return Err(QueryError::r2rml_unsupported_pattern(
            "a GRAPH block over a source that answers only by lookup cannot be used in HAVING, \
             ORDER BY or a SELECT expression; use it in the WHERE clause"
                .to_string(),
        ));
    }
    Ok(())
}

/// What the scopes around a group bind.
#[derive(Default)]
struct Around {
    /// On every row, and visible inside.
    every_row: HashSet<VarId>,
    /// On some rows at least.
    some_rows: HashSet<VarId>,
    /// Bound outside, but hidden by what this names.
    hidden: Option<(&'static str, HashSet<VarId>)>,
    /// Whether an `OPTIONAL` that matches nothing binds what it reads to a null,
    /// which no lookup is about.
    has_nulls: bool,
}

impl Around {
    /// Around the outermost group of a query.
    fn query(unmatched_optional: UnmatchedOptional) -> Self {
        Self {
            has_nulls: unmatched_optional == UnmatchedOptional::Poisoned,
            ..Self::default()
        }
    }
}

/// Check that some order of `patterns` binds each lookup's subjects before it,
/// as the planner's own rules allow: joins move freely, except around a left
/// join that binds what they share.
fn check_group(patterns: &[Pattern], around: &Around) -> Result<()> {
    let barriers = left_join_order_barriers(patterns, &around.every_row);
    let mut some_rows = around.some_rows.clone();
    for pattern in patterns {
        // The subjects a lookup needs are not something it gives.
        let wanted = subjects_wanted(pattern).unwrap_or_default();
        let produced = pattern.produced_vars();
        some_rows.extend(produced.into_iter().filter(|v| !wanted.contains(v)));
    }
    let mut within = Around {
        every_row: around.every_row.clone(),
        some_rows,
        hidden: around.hidden.clone(),
        has_nulls: around.has_nulls,
    };
    // A FILTER or EXISTS tests the whole group's rows.
    let (tests, mut waiting): (Vec<usize>, Vec<usize>) = (0..patterns.len()).partition(|&i| {
        matches!(
            patterns[i].order_role(),
            OrderRole::GroupFilter | OrderRole::GroupTest
        )
    });
    loop {
        let before = waiting.len();
        let mut still = Vec::new();
        for (at, &i) in waiting.iter().enumerate() {
            let blocked = barriers[i]
                .iter()
                .any(|b| still.contains(b) || waiting[at..].contains(b));
            // A MINUS takes away from all that is written before it.
            let is_minus = matches!(patterns[i], Pattern::Minus(_));
            let blocked = blocked || (is_minus && still.iter().any(|&j| j < i));
            if blocked || check_pattern(&patterns[i], &within).is_err() {
                still.push(i);
            } else {
                let pattern = &patterns[i];
                if around.has_nulls && matches!(pattern, Pattern::Optional(_)) {
                    within.every_row.extend(pattern.produced_vars());
                }
                let bound = must_bind_vars(pattern, BindTargets::Bound);
                within.every_row.extend(bound);
            }
        }
        waiting = still;
        if waiting.is_empty() || waiting.len() == before {
            break;
        }
    }
    let bound_somewhere: HashSet<VarId> = patterns
        .iter()
        .filter(|p| !matches!(p, Pattern::Lookup(_)))
        .flat_map(|p| must_bind_vars(p, BindTargets::Bound))
        .collect();
    let waits_to_bind = |var: &VarId| {
        waiting.iter().any(|&i| match &patterns[i] {
            Pattern::Lookup(block) => {
                !block.inputs().any(|input| input == *var)
                    && must_bind_vars(&patterns[i], BindTargets::Bound).contains(var)
            }
            _ => false,
        })
    };
    for &i in waiting.iter().chain(&tests) {
        check_pattern(&patterns[i], &within).map_err(|e| match e {
            QueryError::LookupInput(refusal) if refusal.missing == Missing::OnSomeRows => {
                let missing = if bound_somewhere.contains(&refusal.var) {
                    Missing::TooLate
                } else if waits_to_bind(&refusal.var) {
                    Missing::Circular
                } else {
                    Missing::OnSomeRows
                };
                QueryError::LookupInput(LookupRefusal { missing, ..refusal })
            }
            e => e,
        })?;
    }
    Ok(())
}

/// Check the lookups in `pattern`, run on rows that bind what `around` says.
fn check_pattern(pattern: &Pattern, around: &Around) -> Result<()> {
    let alone = |inner: &[Pattern], name: &'static str| {
        let hidden = around.every_row.union(&around.some_rows).copied();
        check_group(
            inner,
            &Around {
                hidden: Some((name, hidden.collect())),
                has_nulls: around.has_nulls,
                ..Around::default()
            },
        )
    };
    match pattern {
        Pattern::Lookup(block) => {
            for source in block.sources.iter().filter(|source| source.is_certain()) {
                for ask in &source.asks {
                    let Asked::Var(var) = ask.subject else {
                        continue;
                    };
                    if around.every_row.contains(&var) {
                        continue;
                    }
                    let missing = match &around.hidden {
                        _ if around.some_rows.contains(&var) => Missing::OnSomeRows,
                        Some((name, vars)) if vars.contains(&var) => Missing::Outside(name),
                        _ => ask.advice.map_or(Missing::Unbound, Missing::Within),
                    };
                    let attached = source.attached.as_ref();
                    return Err(QueryError::LookupInput(LookupRefusal {
                        var,
                        graph_source_id: Arc::clone(&source.graph_source_id),
                        live: attached.map(|attached| Arc::clone(&attached.reads)),
                        missing,
                    }));
                }
            }
            Ok(())
        }
        Pattern::Optional(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner)
        | Pattern::DefaultGraphSource { patterns: inner }
        | Pattern::Graph {
            patterns: inner, ..
        }
        | Pattern::EdgeAnnotation { body: inner, .. } => check_group(inner, around),
        Pattern::Union(branches) => branches
            .iter()
            .try_for_each(|branch| check_group(branch, around)),
        Pattern::Minus(inner) => alone(inner, "a MINUS"),
        Pattern::Subquery(sub) => alone(&sub.patterns, "a sub-SELECT"),
        Pattern::Filter(expr) | Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
            let mut result = Ok(());
            expr.for_each_embedded_patterns(&mut |inner| {
                if result.is_ok() {
                    result = check_group(inner, around);
                }
            });
            result
        }
        Pattern::Triple(_)
        | Pattern::ListView(_)
        | Pattern::Values { .. }
        | Pattern::PropertyPath(_)
        | Pattern::TermComponents(_)
        | Pattern::ShortestPath(_)
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_)
        | Pattern::Service(_) => Ok(()),
    }
}

/// The subjects that the lookups in `pattern` need from the rows it runs on,
/// or `None` when it holds no lookup that those rows reach. A `MINUS` or a
/// sub-`SELECT` binds its own.
pub(crate) fn subjects_wanted(pattern: &Pattern) -> Option<HashSet<VarId>> {
    wanted_by(pattern, None)
}

/// The same, where nothing but `bindable` can be bound on those rows.
pub(crate) fn subjects_wanted_of(
    pattern: &Pattern,
    bindable: &HashSet<VarId>,
) -> Option<HashSet<VarId>> {
    wanted_by(pattern, Some(bindable))
}

fn wanted_by(pattern: &Pattern, bindable: Option<&HashSet<VarId>>) -> Option<HashSet<VarId>> {
    match pattern {
        Pattern::Lookup(block) => Some(block.inputs().collect()),
        Pattern::Optional(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner)
        | Pattern::DefaultGraphSource { patterns: inner }
        | Pattern::Graph {
            patterns: inner, ..
        }
        | Pattern::EdgeAnnotation { body: inner, .. } => wanted_by_group(inner, bindable),
        Pattern::Union(branches) => branches
            .iter()
            .filter_map(|branch| wanted_by_group(branch, bindable))
            .reduce(|mut all, branch| {
                all.extend(branch);
                all
            }),
        Pattern::Filter(expr) | Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
            let mut wanted: Option<HashSet<VarId>> = None;
            expr.for_each_embedded_patterns(&mut |inner| {
                if let Some(vars) = wanted_by_group(inner, bindable) {
                    wanted.get_or_insert_default().extend(vars);
                }
            });
            wanted
        }
        _ => None,
    }
}

/// What those in a group need from outside it. One can be given what it needs by
/// another, which may need something itself.
fn wanted_by_group(
    patterns: &[Pattern],
    bindable: Option<&HashSet<VarId>>,
) -> Option<HashSet<VarId>> {
    if !any_lookup(patterns) {
        return None;
    }
    // What one of them binds, on every row or on some.
    let mut given: HashSet<VarId> = HashSet::new();
    let mut some_rows: HashSet<VarId> = HashSet::new();
    // Of each that holds a lookup, what it wants and what it gives the others.
    let mut waiting: Vec<(HashSet<VarId>, HashSet<VarId>)> = Vec::new();
    for (at, pattern) in patterns.iter().enumerate() {
        let within = bindable.map(|outside| {
            let others = patterns
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != at);
            let others = others.flat_map(|(_, other)| other.produced_vars());
            others.chain(outside.iter().copied()).collect()
        });
        let mut gives = must_bind_vars(pattern, BindTargets::Bound);
        let wants = wanted_by(pattern, within.as_ref());
        let is_wanted = |var: &VarId| wants.as_ref().is_some_and(|wants| wants.contains(var));
        some_rows.extend(pattern.produced_vars().iter().filter(|var| !is_wanted(var)));
        gives.retain(|var| !is_wanted(var));
        match wants {
            None => given.extend(gives),
            Some(wants) => waiting.push((wants, gives)),
        }
    }
    // What only the group can bind does not come from outside, also where it does so on
    // some rows only.
    let can_come = |var: &VarId| {
        !some_rows.contains(var) || bindable.is_none_or(|outside| outside.contains(var))
    };
    let gives = waiting.iter().flat_map(|(_, gives)| gives);
    let every_row: HashSet<VarId> = given.iter().chain(gives).copied().collect();
    let mut outside: HashSet<VarId> = HashSet::new();
    for (wants, _) in &mut waiting {
        wants.retain(|var| every_row.contains(var) || can_come(var));
        outside.extend(wants.iter().filter(|var| !every_row.contains(var)));
    }
    while !waiting.is_empty() {
        let has = |var: &VarId| given.contains(var) || outside.contains(var);
        let ready = waiting.iter().position(|(wants, _)| wants.iter().all(has));
        let next = ready.unwrap_or_else(|| {
            // What is left waits for each other. One is given what it wants from
            // outside: the first that can be.
            let can_be = |var: &VarId| has(var) || bindable.is_none_or(|b| b.contains(var));
            let mut left = waiting.iter();
            left.position(|(wants, _)| wants.iter().all(can_be))
                .unwrap_or(0)
        });
        let (wants, gives) = waiting.remove(next);
        outside.extend(wants.into_iter().filter(|var| !given.contains(var)));
        given.extend(gives);
    }
    outside.retain(can_come);
    Some(outside)
}

/// The variables that say what the lookups in `pattern` ask: their subjects,
/// also those that `pattern` binds itself, and the graph variables that say
/// which sources to ask. A pattern that binds one narrows the lookups.
pub(crate) fn asked_vars(pattern: &Pattern) -> HashSet<VarId> {
    let mut vars = HashSet::new();
    crate::ir::walk::for_each_pattern_in(std::slice::from_ref(pattern), &mut |p| {
        if let Pattern::Lookup(block) = p {
            vars.extend(block.inputs());
            if let GraphName::Var(var) = &block.name {
                vars.insert(*var);
            }
        }
    });
    vars
}

/// Whether any of `patterns` holds a lookup its rows reach.
pub(crate) fn any_lookup(patterns: &[Pattern]) -> bool {
    patterns.iter().any(|pattern| match pattern {
        Pattern::Lookup(_) => true,
        Pattern::Optional(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner)
        | Pattern::DefaultGraphSource { patterns: inner }
        | Pattern::Graph {
            patterns: inner, ..
        }
        | Pattern::EdgeAnnotation { body: inner, .. } => any_lookup(inner),
        Pattern::Union(branches) => branches.iter().any(|branch| any_lookup(branch)),
        Pattern::Filter(expr) | Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
            let mut found = false;
            expr.for_each_embedded_patterns(&mut |inner| found |= any_lookup(inner));
            found
        }
        _ => false,
    })
}

/// The block of a group that is one lookup, beside nothing but `FILTER`s that
/// read their row alone, with those moved into it. `outer` are the variables of
/// the rows it runs on. See [`crate::r2rml::sql_lane::optional_block`] for why a
/// `FILTER` can keep the group as written.
pub(crate) fn single_block(group: &[Pattern], outer: &[VarId]) -> Option<LookupBlock> {
    let mut found: Option<LookupBlock> = None;
    let mut filters: Vec<Pattern> = Vec::new();
    for pattern in group {
        match pattern {
            Pattern::Lookup(block) if found.is_none() => found = Some(block.clone()),
            Pattern::Filter(_) if !pattern.reads_dataset() => filters.push(pattern.clone()),
            _ => return None,
        }
    }
    let mut block = found?;
    if !filters.is_empty() {
        let given: HashSet<VarId> = block.needs().collect();
        let certain: HashSet<VarId> = block
            .patterns
            .iter()
            .flat_map(|p| must_bind_vars(p, BindTargets::MayBeUnbound))
            .chain(given)
            .collect();
        let produced = block.produced_vars();
        let graph = match &block.name {
            GraphName::Var(var) => Some(*var),
            GraphName::Iri(_) => None,
        };
        let reads_either = |v: &VarId| {
            // The graph's name is bound beside the body, not in it.
            Some(*v) == graph || (outer.contains(v) && !certain.contains(v) && produced.contains(v))
        };
        if filters
            .iter()
            .flat_map(Pattern::referenced_vars)
            .any(|v| reads_either(&v))
        {
            return None;
        }
    }
    block.for_each_list(&mut |patterns| patterns.extend(filters.iter().cloned()));
    Some(block)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Term, TriplePattern};
    use crate::planner::reorder_patterns;
    use fluree_db_core::Sid;
    use fluree_db_r2rml::mapping::TriplesMap;

    const P: VarId = VarId(0);
    const N: VarId = VarId(1);
    const S: VarId = VarId(2);
    const B: VarId = VarId(3);

    fn triple(s: VarId, p: &str, o: VarId) -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Iri(format!("http://ex/{p}").into()),
            Term::Var(o),
        ))
    }

    /// A payee with a status, a balance and an `agent` that is a payee too;
    /// methods in it, whose IRIs hold its key, and one of which it `prefers`; and
    /// in those a bank, whose do not.
    fn kinds() -> Vec<NodeKind> {
        use fluree_db_r2rml::mapping::{EdgeTo, IriEscape, IriForm};
        let iri = |template: &str| IriForm::Template(template.into(), IriEscape::Unicode);
        let kind = |template: &str, askable, predicates: &[&str], edges| NodeKind {
            iri: iri(template),
            classes: Vec::new(),
            predicates: predicates
                .iter()
                .map(|p| format!("http://ex/{p}"))
                .collect(),
            edges,
            askable,
        };
        let to = |p: &str, to| (format!("http://ex/{p}"), to);
        let nested = |place| EdgeTo::Node {
            place,
            within: vec![place],
        };
        let reference = |template: &str, within: &[usize]| EdgeTo::Reference {
            iri: iri(template),
            within: within.to_vec(),
        };
        vec![
            kind(
                "http://ex/payee/{id}",
                true,
                &["status", "balance", "agent", "method", "prefers"],
                vec![
                    to("agent", reference("http://ex/payee/{$.agent}", &[])),
                    to("method", nested(1)),
                    to(
                        "prefers",
                        reference("http://ex/payee/{id}/method/{$.p}", &[1]),
                    ),
                ],
            ),
            kind(
                "http://ex/payee/{id}/method/{$.no}",
                true,
                &["limit", "bank", "label"],
                vec![to("bank", nested(2))],
            ),
            kind("http://ex/bank/{$.id}", false, &["name", "label"], vec![]),
        ]
    }

    /// A block over a source that answers with [`kinds`].
    fn lookup(patterns: Vec<Pattern>) -> Pattern {
        try_lookup(patterns).unwrap()
    }

    fn try_lookup(patterns: Vec<Pattern>) -> Result<Pattern> {
        let map = |p: &str| {
            TriplesMap::new(p, p)
                .with_subject_template("http://ex/{id}")
                .with_predicate_object(fluree_db_r2rml::mapping::PredicateObjectMap {
                    predicate_map: fluree_db_r2rml::mapping::PredicateMap::constant(format!(
                        "http://ex/{p}"
                    )),
                    object_map: fluree_db_r2rml::mapping::ObjectMap::column(p),
                })
        };
        let source = LookupSource {
            graph: "api:main".into(),
            graph_source_id: "api:main".into(),
            description: Arc::new(LookupDescription {
                mapping: Arc::new(CompiledR2rmlMapping::new(vec![
                    map("status"),
                    map("balance"),
                ])),
                requests: Vec::new(),
                kinds: kinds(),
                refused: Vec::new(),
            }),
            asks: Vec::new(),
            apart: false,
            required: Vec::new(),
            attached: None,
        };
        let mut out = Vec::new();
        block(
            GraphName::Iri("api:main".into()),
            patterns,
            &[&source],
            &LedgerSnapshot::genesis("t:main"),
            &mut out,
        )?;
        Ok(out.pop().expect("a block"))
    }

    fn missing(patterns: &[Pattern]) -> Option<(VarId, Missing)> {
        match check_group(patterns, &Around::default()) {
            Ok(()) => None,
            Err(QueryError::LookupInput(refusal)) => Some((refusal.var, refusal.missing)),
            Err(e) => panic!("{e}"),
        }
    }

    /// Where the planner puts the lookup among `patterns`, by the predicates
    /// ahead of it.
    fn place(patterns: &[Pattern]) -> usize {
        let order = reorder_patterns(patterns, None, &HashSet::new());
        assert_eq!(order.len(), patterns.len());
        let at = |p: &Pattern| subjects_wanted(p).is_some();
        order.iter().position(at).expect("placed")
    }

    #[test]
    fn a_block_asks_for_what_the_source_maps() {
        let Pattern::Lookup(block) = lookup(vec![
            triple(P, "status", S),
            Pattern::Optional(vec![triple(P, "balance", B), triple(P, "other", N)]),
        ]) else {
            panic!("a lookup");
        };
        let [ask] = block.sources[0].asks.as_slice() else {
            panic!("{:?}", block.sources[0].asks);
        };
        assert_eq!(ask.subject, Asked::Var(P));
        let predicates: Vec<&str> = ask.predicates.iter().map(|p| &**p).collect();
        assert_eq!(predicates, ["http://ex/balance", "http://ex/status"]);

        // Every solution would need a property the source has none of.
        let Pattern::Lookup(block) = lookup(vec![triple(P, "status", S), triple(P, "other", N)])
        else {
            panic!("a lookup");
        };
        assert!(block.sources[0].asks.is_empty());
        assert_eq!(block.inputs().count(), 0);
    }

    /// What a block asks: of whom, what, and after a `>` what of the nodes
    /// inside; and whether each row reads its own answers alone.
    fn asked(patterns: Vec<Pattern>) -> (Vec<(VarId, String)>, bool) {
        let Pattern::Lookup(block) = lookup(patterns) else {
            panic!("a lookup");
        };
        let [source] = block.sources.as_slice() else {
            panic!("one source");
        };
        let names = |predicates: &[Arc<str>]| {
            let names = predicates.iter().map(|p| p.replace("http://ex/", ""));
            names.collect::<Vec<_>>().join(" ")
        };
        let asks = source.asks.iter().map(|ask| match ask.subject {
            Asked::Var(var) => {
                let asked = format!("{} > {}", names(&ask.predicates), names(&ask.nested));
                (var, asked.trim_end_matches([' ', '>']).to_owned())
            }
            Asked::Iri(_) => panic!("{ask:?}"),
        });
        (asks.collect(), source.apart)
    }

    /// `N` is a payee's method here, and `B` that method's bank.
    #[test]
    fn what_an_answer_holds_inside_its_subject_is_not_asked_for() {
        let method = || triple(P, "method", N);
        let limit = || triple(N, "limit", S);
        let bank = || vec![triple(N, "bank", B), triple(B, "name", S)];
        let of_p = |asked: &str| vec![(P, asked.to_owned())];
        let optional = Pattern::Optional;
        for (patterns, asks, apart) in [
            (vec![method(), limit()], of_p("method > limit"), false),
            (vec![limit(), method()], of_p("method > limit"), false),
            // Around it, or before it.
            (
                vec![method(), optional(vec![limit()])],
                of_p("method > limit"),
                false,
            ),
            (
                vec![optional(vec![method(), limit()])],
                of_p("method > limit"),
                false,
            ),
            (
                vec![method(), Pattern::Minus(vec![limit()])],
                of_p("method > limit"),
                false,
            ),
            (
                vec![Pattern::Exists(vec![limit()]), method()],
                of_p("method > limit"),
                false,
            ),
            // Several payees can have one bank.
            (
                [vec![method()], bank()].concat(),
                of_p("method > bank name"),
                true,
            ),
            // A method is asked about by its own IRI.
            (vec![limit()], vec![(N, "limit".into())], false),
            (bank(), vec![(N, "bank > name".into())], true),
            // Its label is no bank's, as the edge says.
            (
                vec![method(), triple(N, "label", S)],
                of_p("method > label"),
                true,
            ),
            // An agent is a payee, and this one's answer does not describe it.
            (
                vec![triple(P, "agent", N), triple(N, "status", S)],
                vec![(P, "agent".into()), (N, "status".into())],
                false,
            ),
            // One that the payee names is in the same answer, and so is not asked
            // about, whichever way leads to it.
            (
                vec![triple(P, "prefers", N), limit()],
                of_p("prefers > limit"),
                false,
            ),
            (
                [vec![triple(P, "prefers", N)], bank()].concat(),
                of_p("prefers > bank name"),
                true,
            ),
            // The edge may not hold where the method is read.
            (
                vec![optional(vec![method()]), optional(vec![limit()])],
                vec![(P, "method".into()), (N, "limit".into())],
                false,
            ),
            (
                vec![optional(vec![limit()]), method()],
                vec![(P, "method".into()), (N, "limit".into())],
                false,
            ),
            // Two that lead to each other: one has to come from outside.
            (
                vec![triple(P, "method", N), triple(N, "bank", P)],
                vec![(P, "method > bank".into())],
                false,
            ),
        ] {
            let text = format!("{patterns:?}");
            assert_eq!(asked(patterns), (asks, apart), "{text}");
        }
    }

    /// Of what the lookups of a group ask about, what another of them binds does not
    /// come from outside. Where each binds what the other asks about, one does: the one
    /// that can.
    #[test]
    fn a_group_wants_only_what_it_cannot_bind() {
        let wants = |patterns: &[Pattern], bindable: &[VarId]| {
            let bindable = bindable.iter().copied().collect();
            let group = Pattern::Optional(patterns.to_vec());
            subjects_wanted_of(&group, &bindable).expect("a lookup")
        };
        let method = lookup(vec![triple(P, "method", N)]);
        let limit = lookup(vec![triple(N, "limit", S)]);
        let agent = lookup(vec![triple(N, "agent", P)]);
        let of = |var| HashSet::from([var]);
        assert_eq!(wants(&[limit.clone(), method.clone()], &[P, N]), of(P));
        assert_eq!(wants(&[method.clone(), agent.clone()], &[P]), of(P));
        assert_eq!(wants(&[method.clone(), agent], &[N]), of(N));
        // One of its branches reads the method, and both bind the payee.
        let of_payee = triple(P, "other", B);
        let branches = vec![vec![of_payee.clone(), limit], vec![of_payee]];
        assert_eq!(wants(&[Pattern::Union(branches), method], &[P]), of(P));
        // Bound on some rows only, but by nothing outside.
        let limit = lookup(vec![triple(N, "limit", S)]);
        let some_rows = [Pattern::Optional(vec![triple(P, "other", N)]), limit];
        assert_eq!(wants(&some_rows, &[P]), HashSet::new());
        assert_eq!(wants(&some_rows, &[P, N]), of(N));
        assert_eq!(subjects_wanted(&triple(P, "status", S)), None);
    }

    #[test]
    fn a_nested_subject_that_nothing_supplies_is_refused_with_what_to_write() {
        let method = || triple(P, "method", N);
        let optional = Pattern::Optional;
        for (patterns, advice) in [
            (
                vec![
                    optional(vec![method()]),
                    optional(vec![triple(N, "limit", S)]),
                ],
                Advice::OneGroup,
            ),
            (
                vec![triple(P, "agent", N), triple(N, "status", S)],
                Advice::SecondBlock,
            ),
        ] {
            let group = [triple(P, "known", VarId(9)), lookup(patterns)];
            assert_eq!(missing(&group), Some((N, Missing::Within(advice))));
        }
        // No request is about a bank, whatever binds it.
        for (patterns, how) in [
            (vec![triple(B, "name", S)], "Lead to it from that one"),
            (
                vec![
                    optional(vec![method(), triple(N, "bank", B)]),
                    optional(vec![triple(B, "name", S)]),
                ],
                "Read both in one group",
            ),
        ] {
            let error = try_lookup(patterns).unwrap_err().to_string();
            assert!(
                error.contains("gives <http://ex/name> only of a node inside")
                    && error.contains(how),
                "{error}"
            );
        }
    }

    #[test]
    fn a_block_runs_after_the_joins_that_do_not_wait_for_it() {
        let status = || lookup(vec![triple(P, "status", S)]);
        // Written first, and with a join after it that could drop rows.
        assert_eq!(
            place(&[status(), triple(P, "name", N), triple(P, "tier", B)]),
            2
        );
        // The other join meets the first one only through the block's output,
        // so ahead of the block the two would multiply.
        for patterns in [
            [triple(P, "name", N), status(), triple(B, "code", S)],
            [triple(B, "code", S), status(), triple(P, "name", N)],
        ] {
            assert_eq!(place(&patterns), 1);
        }
        // Connected by another way, it goes ahead.
        assert_eq!(
            place(&[triple(P, "code", S), status(), triple(B, "code", S)]),
            2
        );
        // A filter on the subject's own side goes first, one on the block's
        // output cannot.
        let on = |v| Pattern::Filter(Expression::Var(v));
        assert_eq!(place(&[triple(P, "name", N), status(), on(N)]), 2);
        assert_eq!(place(&[triple(P, "name", N), status(), on(S)]), 1);
        // An OPTIONAL holding one waits as the block does.
        assert_eq!(
            place(&[
                triple(P, "name", N),
                Pattern::Optional(vec![status()]),
                triple(P, "tier", B)
            ]),
            2
        );
    }

    /// Where a lookup's place, a left join and a `BIND` would each have another
    /// go first, the place gives way. The order that is left keeps every
    /// barrier and binds each subject before it is asked about.
    #[test]
    fn a_lookups_place_gives_way_to_the_order_an_answer_needs() {
        let (o, x) = (VarId(4), VarId(5));
        let bind = |from, var| Pattern::Bind {
            var,
            expr: Expression::Var(from),
        };
        let optional = Pattern::Optional;
        for group in [
            // The OPTIONAL binds the subject itself.
            vec![
                triple(P, "name", N),
                optional(vec![
                    triple(P, "floor", B),
                    lookup(vec![triple(P, "status", S)]),
                ]),
            ],
            vec![
                triple(P, "name", N),
                optional(vec![lookup(vec![triple(P, "status", S)])]),
                triple(P, "expects", S),
                triple(P, "bank", B),
                optional(vec![
                    triple(B, "label", o),
                    lookup(vec![triple(B, "balance", x)]),
                ]),
            ],
            // One triple holds what the subject is made of and a value to join.
            vec![
                triple(N, "expects", S),
                bind(N, P),
                lookup(vec![triple(P, "status", S)]),
            ],
            // The triple waits for the OPTIONAL, and that for the BIND.
            vec![
                bind(P, N),
                optional(vec![
                    triple(P, "a", P),
                    lookup(vec![triple(P, "status", S)]),
                ]),
                triple(P, "b", B),
                optional(vec![
                    triple(o, "c", S),
                    lookup(vec![triple(o, "balance", o)]),
                ]),
            ],
        ] {
            assert_eq!(missing(&group), None);
            let order = reorder_patterns(&group, None, &HashSet::new());
            let text = |p: &Pattern| format!("{p:?}");
            let at: Vec<usize> = group
                .iter()
                .map(|p| order.iter().position(|q| text(q) == text(p)).unwrap())
                .collect();
            for (j, barriers) in left_join_order_barriers(&group, &HashSet::new())
                .iter()
                .enumerate()
            {
                assert!(barriers.iter().all(|&i| at[i] < at[j]), "{order:?}");
            }
            let mut within = Around::default();
            for pattern in &order {
                check_pattern(pattern, &within).unwrap_or_else(|e| panic!("{e}: {order:?}"));
                within
                    .every_row
                    .extend(must_bind_vars(pattern, BindTargets::Bound));
            }
        }
    }

    #[test]
    fn a_missing_subject_is_named_with_the_reason() {
        let status = || lookup(vec![triple(P, "status", S)]);
        let name = || triple(P, "name", N);
        let undef = Pattern::Values {
            vars: vec![P],
            rows: vec![vec![crate::binding::Binding::Unbound]],
        };
        for (patterns, expected) in [
            (vec![name(), status()], None),
            (vec![status(), name()], None),
            (vec![name(), Pattern::Optional(vec![status()])], None),
            (vec![name(), Pattern::Exists(vec![status()])], None),
            // The scope a MINUS is evaluated in binds it.
            (vec![name(), Pattern::Minus(vec![name(), status()])], None),
            (vec![status()], Some(Missing::Unbound)),
            (vec![undef, status()], Some(Missing::OnSomeRows)),
            (
                vec![Pattern::Optional(vec![name()]), status()],
                Some(Missing::OnSomeRows),
            ),
            (
                vec![
                    Pattern::Union(vec![vec![name()], vec![triple(B, "name", N)]]),
                    status(),
                ],
                Some(Missing::OnSomeRows),
            ),
            (
                vec![Pattern::Optional(vec![status()]), name()],
                Some(Missing::TooLate),
            ),
            // A MINUS stays behind the block, and what binds its `N` behind the MINUS.
            (
                vec![
                    status(),
                    Pattern::Minus(vec![triple(P, "other", B)]),
                    name(),
                ],
                None,
            ),
            (
                vec![status(), Pattern::Minus(vec![triple(B, "name", N)]), name()],
                Some(Missing::TooLate),
            ),
            (
                vec![name(), Pattern::Minus(vec![status()])],
                Some(Missing::Outside("a MINUS")),
            ),
            (
                vec![status(), lookup(vec![triple(S, "status", P)])],
                Some(Missing::Circular),
            ),
        ] {
            assert_eq!(
                missing(&patterns),
                expected.map(|missing| (P, missing)),
                "{patterns:?}"
            );
        }
    }

    /// A `BIND` counts as binding its variable. A row it fails on is refused
    /// when the block runs.
    #[test]
    fn a_bind_supplies_a_subject() {
        let bind = Pattern::Bind {
            var: P,
            expr: Expression::Var(N),
        };
        let patterns = [
            triple(B, "name", N),
            lookup(vec![triple(P, "status", S)]),
            bind,
        ];
        assert_eq!(missing(&patterns), None);
        assert_eq!(place(&patterns), 2);
    }

    #[test]
    fn a_filter_moves_into_a_block_only_where_it_reads_the_same() {
        let on = |v| Pattern::Filter(Expression::Var(v));
        let block = || {
            lookup(vec![
                triple(P, "status", S),
                Pattern::Optional(vec![triple(P, "balance", B)]),
            ])
        };
        assert!(single_block(&[block(), on(S)], &[P, S]).is_some());
        assert!(single_block(&[block(), on(P)], &[P]).is_some());
        assert!(single_block(&[block(), on(B)], &[P]).is_some());
        // Either side may bind it.
        assert!(single_block(&[block(), on(B)], &[P, B]).is_none());
        assert!(single_block(&[block(), triple(P, "name", N)], &[P]).is_none());
    }

    #[test]
    fn a_renamed_variable_is_renamed_in_what_is_asked() {
        let mut block = lookup(vec![triple(P, "status", S)]);
        block.substitute_var(P, B);
        assert_eq!(subjects_wanted(&block), Some(HashSet::from([B])));
        assert_eq!(block.referenced_vars(), [B, S]);
    }

    #[test]
    fn a_term_a_ledger_cannot_name_asks_nothing() {
        let unknown = Pattern::Triple(TriplePattern::new(
            Ref::Var(P),
            Ref::Sid(Sid::new(60_000, "x")),
            Term::Var(S),
        ));
        let Pattern::Lookup(block) = lookup(vec![unknown]) else {
            panic!("a lookup");
        };
        assert!(block.sources[0].asks.is_empty());
    }
}
