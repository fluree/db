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

use fluree_db_core::LedgerSnapshot;
use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use fluree_vocab::rdf;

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
#[derive(Debug, Clone)]
pub struct LookupDescription {
    /// The triples its answers can hold.
    pub mapping: Arc<CompiledR2rmlMapping>,
    /// Each request it can make, for `explain`: placeholders, never a value.
    pub requests: Vec<LookupRequest>,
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

/// A `GRAPH` block over sources that answer only by lookup.
#[derive(Debug, Clone)]
pub struct LookupBlock {
    pub name: GraphName,
    /// The sources the block reads. One for a constant name; for `GRAPH ?g`,
    /// each member of the dataset that maps something the block asks for.
    pub sources: Vec<LookupSource>,
    pub patterns: Vec<Pattern>,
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
    /// The predicates every solution of the block has a triple of.
    pub required: Vec<Arc<str>>,
}

/// What a block reads of one subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    pub subject: Asked,
    /// Those the source maps.
    pub predicates: Vec<Arc<str>>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Asked {
    Var(VarId),
    Iri(Arc<str>),
}

impl LookupBlock {
    /// The variables that must be bound, on every row, before it runs.
    pub fn inputs(&self) -> impl Iterator<Item = VarId> + '_ {
        self.sources
            .iter()
            .flat_map(|source| &source.asks)
            .filter_map(|ask| match ask.subject {
                Asked::Var(var) => Some(var),
                Asked::Iri(_) => None,
            })
    }

    pub fn referenced_vars(&self) -> Vec<VarId> {
        self.with_name(self.patterns.iter().flat_map(Pattern::referenced_vars))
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
        for pattern in &mut self.patterns {
            pattern.substitute_var(old, new);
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
}

/// A query refused because a block may run without a subject it reads. Typed
/// because planning has no variable names;
/// [`QueryError::name_variables`] writes them in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupRefusal {
    pub var: VarId,
    pub graph_source_id: Arc<str>,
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
                "{var} is bound only after the OPTIONAL that reads it. Write the pattern that \
                 binds it before that OPTIONAL"
            ),
            Missing::Circular => format!(
                "only another GRAPH block binds {var}, and it waits for this one. Bind one of \
                 them with a pattern over a ledger, or with VALUES"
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
pub async fn tag_query(
    query: &mut Query,
    snapshot: &LedgerSnapshot,
    target: MemberKind,
    dataset: Option<&DataSet<'_>>,
    provider: Option<&dyn R2rmlProvider>,
) -> Result<()> {
    let Some(provider) = provider else {
        return Ok(());
    };
    let sources = Sources::named_by(query, snapshot, target, dataset, provider).await?;
    if sources.named.is_empty() {
        return Ok(());
    }
    refuse_in_modifiers(query.grouping.as_ref(), &query.order_binds, &sources)?;
    if let Some(post) = &query.post_values {
        for (_, expr) in &post.then {
            refuse_in_expression(expr, &sources)?;
        }
    }
    let patterns = std::mem::take(&mut query.patterns);
    query.patterns = sources.tag(patterns, snapshot)?;
    check_group(&query.patterns, &Around::default())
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
                    required: Vec::new(),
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
    let mut asks = BTreeMap::new();
    collect_asks(&patterns, snapshot, &mut asks)?;
    let required: Vec<Arc<str>> = patterns
        .iter()
        .filter_map(|pattern| iri_of(&pattern.as_triple()?.p, snapshot))
        .collect();
    let sources: Vec<LookupSource> = sources
        .iter()
        .map(|source| LookupSource {
            asks: answerable(&asks, &required, &source.description.mapping),
            required: required.clone(),
            ..(*source).clone()
        })
        // `GRAPH ?g` ranges over each member, and one that maps nothing the
        // block asks for has no answer to give.
        .filter(|source| !source.asks.is_empty() || matches!(name, GraphName::Iri(_)))
        .collect();
    // Before anything runs, so an earlier block makes no request either.
    for source in &sources {
        let asked = |p: &Arc<str>| source.asks.iter().any(|ask| ask.predicates.contains(p));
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
    }));
    Ok(())
}

/// A predicate read of a subject; `None` for any.
type Reads = BTreeSet<Option<Arc<str>>>;

fn iri_of(term: &Ref, snapshot: &LedgerSnapshot) -> Option<Arc<str>> {
    match term {
        Ref::Var(_) => None,
        Ref::Iri(iri) => Some(Arc::clone(iri)),
        Ref::Sid(sid) => snapshot.decode_sid(sid).map(Arc::from),
    }
}

/// What `patterns` read of each subject, nested groups included.
fn collect_asks(
    patterns: &[Pattern],
    snapshot: &LedgerSnapshot,
    asks: &mut BTreeMap<Asked, Reads>,
) -> Result<()> {
    for pattern in patterns {
        match pattern {
            Pattern::Triple(tp) => {
                let subject = match &tp.s {
                    Ref::Var(var) => Some(Asked::Var(*var)),
                    other => iri_of(other, snapshot).map(Asked::Iri),
                };
                let predicate = match &tp.p {
                    Ref::Var(_) => Some(None),
                    other => iri_of(other, snapshot).map(Some),
                };
                // A term this ledger cannot name is one no mapping holds.
                if let (Some(subject), Some(predicate)) = (subject, predicate) {
                    asks.entry(subject).or_default().insert(predicate);
                }
            }
            Pattern::Values { .. } => {}
            Pattern::Filter(expr) | Pattern::Bind { expr, .. } => {
                let mut result = Ok(());
                expr.for_each_embedded_patterns(&mut |inner| {
                    if result.is_ok() {
                        result = collect_asks(inner, snapshot, asks);
                    }
                });
                result?;
            }
            Pattern::Optional(inner)
            | Pattern::Minus(inner)
            | Pattern::Exists(inner)
            | Pattern::NotExists(inner) => collect_asks(inner, snapshot, asks)?,
            Pattern::Union(branches) => {
                for branch in branches {
                    collect_asks(branch, snapshot, asks)?;
                }
            }
            other => {
                return Err(QueryError::r2rml_unsupported_pattern(format!(
                    "{} cannot be used inside a GRAPH block over a source that answers only by \
                     lookup",
                    kind_of(other)
                )))
            }
        }
    }
    Ok(())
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

/// The part of `asks` that `mapping` has an answer for: none of it when it does
/// not map something every solution has, as the block then matches nothing.
fn answerable(
    asks: &BTreeMap<Asked, Reads>,
    required: &[Arc<str>],
    mapping: &CompiledR2rmlMapping,
) -> Vec<Ask> {
    let mut mapped: BTreeSet<&str> = BTreeSet::new();
    for map in mapping.triples_maps.values() {
        if !map.subject_map.classes.is_empty() {
            mapped.insert(rdf::TYPE);
        }
        let predicates = map.predicate_object_maps.iter();
        mapped.extend(predicates.filter_map(|pom| pom.predicate_map.as_constant()));
    }
    if required.iter().any(|p| !mapped.contains(&**p)) {
        return Vec::new();
    }
    asks.iter()
        .filter_map(|(subject, reads)| {
            let predicates: Vec<Arc<str>> = if reads.contains(&None) {
                mapped.iter().map(|p| Arc::from(*p)).collect()
            } else {
                let read = reads.iter().flatten();
                read.filter(|p| mapped.contains(&***p)).cloned().collect()
            };
            (!predicates.is_empty()).then(|| Ask {
                subject: subject.clone(),
                predicates,
            })
        })
        .collect()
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
            if blocked || check_pattern(&patterns[i], &within).is_err() {
                still.push(i);
            } else {
                within
                    .every_row
                    .extend(must_bind_vars(&patterns[i], BindTargets::Bound));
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
                ..Around::default()
            },
        )
    };
    match pattern {
        Pattern::Lookup(block) => {
            for source in &block.sources {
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
                        _ => Missing::Unbound,
                    };
                    return Err(QueryError::LookupInput(LookupRefusal {
                        var,
                        graph_source_id: Arc::clone(&source.graph_source_id),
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
    fn of_group(patterns: &[Pattern]) -> Option<HashSet<VarId>> {
        let mut wanted: Option<HashSet<VarId>> = None;
        for vars in patterns.iter().filter_map(subjects_wanted) {
            wanted.get_or_insert_default().extend(vars);
        }
        let wanted = wanted.as_mut()?;
        for pattern in patterns {
            if !matches!(pattern, Pattern::Lookup(_)) {
                for var in must_bind_vars(pattern, BindTargets::Bound) {
                    wanted.remove(&var);
                }
            }
        }
        Some(std::mem::take(wanted))
    }
    match pattern {
        Pattern::Lookup(block) => Some(block.inputs().collect()),
        Pattern::Optional(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner)
        | Pattern::DefaultGraphSource { patterns: inner }
        | Pattern::Graph {
            patterns: inner, ..
        }
        | Pattern::EdgeAnnotation { body: inner, .. } => of_group(inner),
        Pattern::Union(branches) => branches
            .iter()
            .filter_map(|branch| of_group(branch))
            .reduce(|mut all, branch| {
                all.extend(branch);
                all
            }),
        Pattern::Filter(expr) | Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
            let mut wanted: Option<HashSet<VarId>> = None;
            expr.for_each_embedded_patterns(&mut |inner| {
                if let Some(vars) = of_group(inner) {
                    wanted.get_or_insert_default().extend(vars);
                }
            });
            wanted
        }
        _ => None,
    }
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
    patterns.iter().any(|p| subjects_wanted(p).is_some())
}

/// The block of a group that is one lookup, beside nothing but `FILTER`s that
/// read their row alone, with those moved into it. `outer` are the variables of
/// the rows it runs on. See [`crate::r2rml::sql_lane::optional_block`] for why a
/// `FILTER` can keep the group as written.
pub(crate) fn single_block(group: &[Pattern], outer: &[VarId]) -> Option<LookupBlock> {
    let mut found: Option<LookupBlock> = None;
    let mut filters = Vec::new();
    for pattern in group {
        match pattern {
            Pattern::Lookup(block) if found.is_none() => found = Some(block.clone()),
            Pattern::Filter(_) if !pattern.reads_dataset() => filters.push(pattern.clone()),
            _ => return None,
        }
    }
    let mut block = found?;
    if !filters.is_empty() {
        let given: HashSet<VarId> = block.inputs().collect();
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
    block.patterns.append(&mut filters);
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

    /// A block over a source that maps `status` and `balance`.
    fn lookup(patterns: Vec<Pattern>) -> Pattern {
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
                refused: Vec::new(),
            }),
            asks: Vec::new(),
            required: Vec::new(),
        };
        let mut out = Vec::new();
        block(
            GraphName::Iri("api:main".into()),
            patterns,
            &[&source],
            &LedgerSnapshot::genesis("t:main"),
            &mut out,
        )
        .unwrap();
        out.pop().expect("a block")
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
