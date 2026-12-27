//! What a query reads of the API sources attached to its graphs
//! ([`crate::graph_source::attached`]): the policies that say what is live, a
//! provider that can ask the sources, and the live values of the nodes it selects.
//!
//! A selection of nodes (`{"?payee": ["ex:name", "ex:status"]}`) is read while the
//! result is formatted, from what the graph stores. The live properties it names are
//! read here before, once the rows are known ([`Fluree::live_nodes`]): as patterns on
//! the selected nodes, so what they may ask of a source, what they may see, and what is
//! refused is as for a pattern in a WHERE clause. A `*` names none.
//!
//! What is live of a node nested in a record is live where a live link leads to it: one
//! of the selection, or one of the WHERE clause that bound the node.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use fluree_db_core::{
    DatatypeConstraint, Flake, FlakeMeta, FlakeValue, LedgerSnapshot, OverlayProvider, Sid, Tracker,
};
use fluree_db_query::ir::triple::{Ref, Term, TriplePattern};
use fluree_db_query::ir::{
    Column, Expression, GraphName, NestedSelectSpec, Pattern, Query, QueryOutput, ReasoningConfig,
    Root,
};
use fluree_db_query::lookup::{AttachedSource, ViewReads};
use fluree_db_query::{Batch, Binding, DataSet, ExecutableQuery, QueryError, VarId, VarRegistry};
use futures::future::BoxFuture;
use futures::FutureExt;

use crate::query::QueryExecutionOptions;
use crate::view::{DataSetDb, GraphDb};
use crate::{Fluree, R2rmlProviders};

/// What `config` attaches to the graphs of `ledger`, in a build that cannot ask any
/// source: an error, unless it is nothing.
#[cfg(not(feature = "http"))]
pub(crate) fn live_without_http(
    ledger: &fluree_db_ledger::LedgerState,
    config: &fluree_db_core::ledger_config::LedgerConfig,
) -> crate::Result<Option<fluree_db_query::lookup::LiveGraphs>> {
    let graphs = config.graph_overrides.iter().map(|graph| &graph.live);
    let mut live = graphs.chain([&config.live]).flatten();
    match live.find(|live| live.is_on()) {
        Some(live) => Err(cannot_ask(ledger.snapshot.ledger_id.as_str(), live)),
        None => Ok(None),
    }
}

/// Why a build without the feature cannot read a graph with `live` attached.
#[cfg(not(feature = "http"))]
pub(crate) fn cannot_ask(
    ledger_id: &str,
    live: &fluree_db_core::ledger_config::LiveDefaults,
) -> crate::ApiError {
    let sources: Vec<&str> = live.sources.iter().map(|source| &*source.source).collect();
    crate::ApiError::ledger_config(format!(
        "ledger '{ledger_id}' has API sources attached ({}), and this build cannot ask them: it \
         was compiled without the 'http' feature",
        sources.join(", ")
    ))
}

/// The policies that a query on `view` reads under. `union` is its default graph,
/// where that is the union of several.
pub(crate) fn view_reads<'a>(
    view: &'a GraphDb,
    executable: &'a ExecutableQuery,
    union: Option<&'a DataSet<'a>>,
) -> ViewReads<'a> {
    ViewReads {
        policy: view.policy_enforcer(),
        graphs: executable.graph_policies.as_deref(),
        union,
    }
}

/// The provider of a query whose caller brings none, as it names no graph source.
pub(crate) struct OwnProvider<'a> {
    noop: crate::NoOpR2rmlProvider,
    /// For a query that can read a graph with a source attached.
    #[cfg(feature = "iceberg")]
    live: Option<Box<crate::graph_source::FlureeR2rmlProvider<'a>>>,
    fluree: std::marker::PhantomData<&'a Fluree>,
}

impl<'a> OwnProvider<'a> {
    /// One for a query on `view`.
    pub(crate) fn of(fluree: &'a Fluree, view: &GraphDb, executable: &ExecutableQuery) -> Self {
        let graphs = executable.graph_policies.iter();
        let mut graphs = graphs.flat_map(|graphs| graphs.own().flatten());
        let is_live = view.attached().is_some() || graphs.any(|graph| graph.attached().is_some());
        Self::new(fluree, is_live)
    }

    /// One for a query on `dataset`.
    pub(crate) fn of_dataset(fluree: &'a Fluree, dataset: &DataSetDb) -> Self {
        Self::new(
            fluree,
            dataset.views().any(|view| view.attached().is_some()),
        )
    }

    #[cfg_attr(not(feature = "iceberg"), allow(unused_variables))]
    fn new(fluree: &'a Fluree, is_live: bool) -> Self {
        Self {
            noop: crate::NoOpR2rmlProvider::new(),
            #[cfg(feature = "iceberg")]
            live: is_live.then(|| Box::new(crate::graph_source::FlureeR2rmlProvider::new(fluree))),
            fluree: std::marker::PhantomData,
        }
    }

    pub(crate) fn as_providers(&self) -> R2rmlProviders<'_> {
        #[cfg(feature = "iceberg")]
        if let Some(live) = &self.live {
            return R2rmlProviders {
                provider: &**live,
                table_provider: &**live,
            };
        }
        R2rmlProviders {
            provider: &self.noop,
            table_provider: &self.noop,
        }
    }
}

/// What a query on a view read besides its rows, for its result to keep.
#[derive(Default)]
pub(crate) struct ReadWith {
    /// The overlay with the facts that reasoning derived merged over the view's own.
    pub(crate) derived: Option<Arc<dyn OverlayProvider>>,
    pub(crate) live: Option<Arc<LiveNodes>>,
}

/// The live values that a query selects of nodes, by the graphs they were read in.
#[derive(Debug, Default)]
pub struct LiveNodes(HashMap<Scope, HashMap<Arc<str>, Properties>>);

/// What was read of one node, by property.
type Properties = HashMap<Arc<str>, LiveValues>;

#[derive(Debug, Default)]
struct LiveValues {
    values: Vec<LiveValue>,
    /// Whether they are all there is, and what the graph stores besides is not shown.
    /// So for a node nested in a record, whose stored values no policy hides.
    instead: bool,
}

/// What a level of a selection shows of a node beside, or in place of, its stored
/// values.
#[derive(Default)]
pub(crate) struct Shown {
    pub(crate) added: Vec<Flake>,
    /// The places of the stored values that are left out.
    pub(crate) left_out: Vec<usize>,
}

/// The name of the graph a node is read in, or `None` for the default graph.
type Scope = Option<Arc<str>>;

/// A term, in words of no ledger.
#[derive(Debug, Clone, PartialEq)]
enum LiveValue {
    Node(Arc<str>),
    Literal {
        value: FlakeValue,
        datatype: Arc<str>,
        lang: Option<Arc<str>>,
    },
}

impl LiveNodes {
    /// Whether anything was read of `subject`.
    pub(crate) fn has(&self, scope: &Scope, subject: &str) -> bool {
        self.0
            .get(scope)
            .is_some_and(|nodes| nodes.contains_key(subject))
    }

    /// What was read of `subject`, for the properties that `level` names, against the
    /// values of it that are `stored`. In the order an index has them.
    pub(crate) fn shown(
        &self,
        scope: &Scope,
        snapshot: &LedgerSnapshot,
        subject: &Sid,
        level: &NestedSelectSpec,
        stored: &[Flake],
    ) -> Shown {
        let nodes = self.0.get(scope);
        let iri = nodes.and_then(|_| snapshot.decode_sid(subject));
        let Some(properties) = iri.and_then(|iri| nodes?.get(&*iri)) else {
            return Shown::default();
        };
        let mut shown = Shown::default();
        for (predicate, _) in level.named() {
            let named = snapshot.decode_sid(predicate);
            let Some(read) = named.and_then(|named| properties.get(&*named)) else {
                continue;
            };
            let flakes = read.values.iter();
            let flakes = flakes.map(|value| value.flake(snapshot, subject, predicate));
            let flakes: Vec<Flake> = flakes.collect();
            let held = |flake: &Flake| flakes.iter().any(|read| is_same(read, flake));
            if read.instead {
                let of_it = stored.iter().enumerate().filter(|(_, f)| f.p == *predicate);
                let left_out = of_it.filter(|(_, flake)| !held(flake));
                shown.left_out.extend(left_out.map(|(at, _)| at));
            }
            let is_stored = |flake: &Flake| stored.iter().any(|stored| is_same(flake, stored));
            let added = flakes.iter().filter(|flake| !is_stored(flake)).cloned();
            shown.added.extend(added);
        }
        shown.added.sort_by(fluree_db_core::comparator::cmp_spot);
        shown
    }
}

impl LiveValue {
    fn flake(&self, snapshot: &LedgerSnapshot, subject: &Sid, predicate: &Sid) -> Flake {
        let encode = |iri: &str| snapshot.namespaces().encode_iri(iri);
        let (value, datatype, meta) = match self {
            Self::Node(iri) => (
                FlakeValue::Ref(encode(iri)),
                fluree_db_core::edge::id_datatype_sid(),
                None,
            ),
            Self::Literal {
                value,
                datatype,
                lang,
            } => (
                value.clone(),
                encode(datatype),
                lang.as_deref().map(FlakeMeta::with_lang),
            ),
        };
        let (subject, predicate) = (subject.clone(), predicate.clone());
        Flake::new(subject, predicate, value, datatype, 0, true, meta)
    }
}

/// Whether two values of a property are one term.
fn is_same(a: &Flake, b: &Flake) -> bool {
    let lang = |flake: &Flake| flake.m.as_ref().and_then(|m| m.lang.clone());
    a.p == b.p
        && a.o == b.o
        && (matches!(a.o, FlakeValue::Ref(_)) || (a.dt == b.dt && lang(a) == lang(b)))
}

/// What a query was run on.
#[derive(Clone, Copy)]
pub(crate) enum Reader<'a> {
    View(&'a GraphDb),
    Dataset(&'a DataSetDb),
}

impl<'a> Reader<'a> {
    /// The view whose codes the query's terms are in.
    fn primary(self) -> Option<&'a GraphDb> {
        match self {
            Self::View(view) => Some(view),
            Self::Dataset(dataset) => dataset.primary(),
        }
    }

    /// Whether `executable` selects nodes of a graph with a source attached. Asked of
    /// every query, so that no other has anything to do with live values.
    pub(crate) fn selects_live(self, executable: &ExecutableQuery) -> bool {
        executable.query.output.has_hydration()
            && match self {
                Self::View(view) => view.attached().is_some(),
                Self::Dataset(dataset) => dataset.views().any(|view| view.attached().is_some()),
            }
    }

    /// The sources attached to the graphs that a selection reads.
    fn sources(self) -> Vec<&'a AttachedSource> {
        let views: Vec<&GraphDb> = match self {
            Self::View(view) => vec![view],
            Self::Dataset(dataset) => dataset.views().collect(),
        };
        let attached = views.into_iter().filter_map(GraphDb::attached);
        attached.flat_map(|attached| &attached.sources).collect()
    }

    /// The graph that a node found in `ledger` is formatted from.
    fn scope_of(self, ledger: Option<&Arc<str>>) -> Scope {
        match self {
            Self::View(_) => None,
            Self::Dataset(dataset) => dataset.scope_of(ledger),
        }
    }
}

/// One step from a node to another.
#[derive(Clone)]
enum Step {
    Forward(Sid),
    Reverse(Sid),
    /// Any property the node stores.
    Any,
}

impl Step {
    fn predicate(&self) -> Option<&Sid> {
        match self {
            Self::Forward(p) | Self::Reverse(p) => Some(p),
            Self::Any => None,
        }
    }
}

/// Nodes to be read as one level of a selection says.
struct Front<'s> {
    level: &'s NestedSelectSpec,
    /// How many more steps are expanded by the selection of the level itself.
    depth: usize,
    scope: Scope,
    /// Where `path` starts. It is empty but where its steps are live: a node that
    /// comes with an answer is found from the record the source is asked about.
    nodes: Vec<Sid>,
    path: Vec<Step>,
    /// The variable that the WHERE clause binds to the nodes over a live link, if it
    /// does: what is nested in a record is found from there.
    linked: Option<VarId>,
}

/// What tells which selections name a live property.
struct Selections<'a> {
    sources: Vec<&'a AttachedSource>,
    primary: &'a GraphDb,
}

impl Selections<'_> {
    fn any(&self, predicate: &Sid, is: impl Fn(&AttachedSource, &str) -> bool) -> bool {
        let iri = self.primary.snapshot.decode_sid(predicate);
        iri.is_some_and(|iri| self.sources.iter().any(|source| is(source, &iri)))
    }

    /// Whether `predicate` is live of a record.
    fn is_of_record(&self, predicate: &Sid) -> bool {
        self.any(predicate, |source, iri| source.live().any(|p| p == iri))
    }

    /// Whether it is live of a record or of a node in one.
    fn is_supplied(&self, predicate: &Sid) -> bool {
        self.any(predicate, |source, iri| source.supplies().any(|p| p == iri))
    }

    /// Whether `level` names a live property, or a selection inside it does.
    fn read_live(&self, level: &NestedSelectSpec) -> bool {
        let reverse = level.reverse().iter();
        let reverse = reverse.map(|(predicate, spec)| (predicate, spec.as_deref()));
        level.named().chain(reverse).any(|(predicate, inner)| {
            self.is_supplied(predicate) || inner.is_some_and(|inner| self.read_live(inner))
        })
    }

    /// Whether `pattern` leads to the nodes of `var` over a live link, on every row.
    fn links(&self, pattern: &Pattern, var: VarId) -> bool {
        let triple = match pattern {
            Pattern::Triple(triple) => triple,
            Pattern::Subquery(sub) => {
                let mut patterns = sub.patterns.iter();
                return sub.select.contains(&var) && patterns.any(|p| self.links(p, var));
            }
            _ => return false,
        };
        let predicate = match &triple.p {
            Ref::Sid(sid) => sid.clone(),
            Ref::Iri(iri) => self.primary.snapshot.namespaces().encode_iri(iri),
            Ref::Var(_) => return false,
        };
        matches!(triple.o, Term::Var(to) if to == var)
            && self.any(&predicate, AttachedSource::leads)
    }

    /// `patterns`, with `then` at the end of each group that links to `var`. `None` if
    /// none does whose bindings reach the rows.
    fn linked(&self, patterns: &[Pattern], var: VarId, then: &[Pattern]) -> Option<Vec<Pattern>> {
        if patterns.iter().any(|p| self.links(p, var)) {
            return Some(patterns.iter().chain(then).cloned().collect());
        }
        let mut found = false;
        let mut inner = |group: &Vec<Pattern>| match self.linked(group, var, then) {
            Some(group) => {
                found = true;
                group
            }
            None => group.clone(),
        };
        let patterns = patterns.iter().map(|pattern| match pattern {
            Pattern::Optional(group) => Pattern::Optional(inner(group)),
            Pattern::Union(branches) => Pattern::Union(branches.iter().map(&mut inner).collect()),
            Pattern::Graph { name, patterns } => Pattern::Graph {
                name: name.clone(),
                patterns: inner(patterns),
            },
            other => other.clone(),
        });
        let patterns = patterns.collect();
        found.then_some(patterns)
    }
}

impl Fluree {
    /// The live values that `executable` selects by name of the nodes in `batches`,
    /// its rows. For one that [selects nodes](Reader::selects_live) of a graph that
    /// has them.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn live_nodes(
        &self,
        reader: Reader<'_>,
        vars: &VarRegistry,
        executable: &ExecutableQuery,
        batches: &[Batch],
        tracker: &Tracker,
        r2rml: R2rmlProviders<'_>,
        options: &QueryExecutionOptions,
    ) -> Result<Option<Arc<LiveNodes>>, QueryError> {
        let Some(primary) = reader.primary() else {
            return Ok(None);
        };
        let selections = Selections {
            sources: reader.sources(),
            primary,
        };
        let columns = executable.query.output.columns().unwrap_or_default();
        let specs = columns.iter().filter_map(Column::as_hydration);
        let specs = specs.filter(|spec| selections.read_live(&spec.level));
        let mut fronts = VecDeque::new();
        let has_rows = batches.iter().any(|batch| !batch.is_empty());
        for spec in specs.filter(|_| has_rows) {
            let mut roots: HashMap<Scope, Vec<Sid>> = HashMap::new();
            let var = spec.root_var();
            let linked = var.filter(|var| {
                let patterns = &executable.query.patterns;
                selections.linked(patterns, *var, &[]).is_some()
            });
            match &spec.root {
                Root::Sid(sid) => _ = roots.insert(reader.scope_of(None), vec![sid.clone()]),
                Root::Var(var) => {
                    let mut seen = HashSet::new();
                    for binding in batches
                        .iter()
                        .flat_map(|batch| batch.column(*var))
                        .flatten()
                    {
                        let Some((node, ledger)) = node_of(primary, binding)? else {
                            continue;
                        };
                        let scope = reader.scope_of(ledger.as_ref());
                        if seen.insert((scope.clone(), node.clone())) {
                            roots.entry(scope).or_default().push(node);
                        }
                    }
                }
            }
            fronts.extend(roots.into_iter().map(|(scope, nodes)| Front {
                level: &spec.level,
                depth: spec.depth,
                scope,
                nodes,
                path: Vec::new(),
                linked,
            }));
        }
        let mut found = LiveNodes::default();
        while let Some(front) = fronts.pop_front() {
            let steps = front.level.named();
            let steps = steps.map(|(p, inner)| (Step::Forward(p.clone()), inner));
            let reverse = front.level.reverse().iter();
            let reverse = reverse.map(|(p, inner)| (Step::Reverse(p.clone()), inner.as_deref()));
            // What a `*` finds is expanded by the level itself, as far as it goes.
            let any = (front.depth > 0 && front.level.is_wildcard()).then_some((Step::Any, None));
            for (step, inner) in steps.chain(reverse).chain(any) {
                let inner = inner.or_else(|| (front.depth > 0).then_some(front.level));
                let inner = inner.filter(|inner| selections.read_live(inner));
                for way in ways(&front, &step, &selections) {
                    if !way.is_live && inner.is_none() {
                        continue;
                    }
                    let read = ReadStep {
                        reader,
                        selections: &selections,
                        front: &front,
                        step: &step,
                        way,
                    };
                    let read = self.read_step(read, vars, executable, tracker, r2rml, options);
                    let read = read.await?;
                    let mut next = Vec::new();
                    for (from, to) in read.rows() {
                        match (way.is_live, step.predicate(), to) {
                            (true, Some(predicate), to) => {
                                found.add(primary, &front.scope, from, predicate, to, way)?;
                            }
                            (_, _, Some(to)) => {
                                next.extend(node_of(primary, to)?.map(|(node, _)| node));
                            }
                            _ => {}
                        }
                    }
                    let Some(level) = inner else {
                        continue;
                    };
                    let depth = front.depth.saturating_sub(1);
                    let scope = front.scope.clone();
                    if way.is_live {
                        let mut path = front.path.clone();
                        path.push(step.clone());
                        fronts.push_back(Front {
                            level,
                            depth,
                            scope,
                            nodes: front.nodes.clone(),
                            path,
                            linked: way.linked,
                        });
                        continue;
                    }
                    let same = fronts.iter_mut().find(|other| {
                        std::ptr::eq(other.level, level)
                            && other.depth == depth
                            && other.scope == scope
                            && other.path.is_empty()
                            && other.linked.is_none()
                    });
                    let nodes = match same {
                        Some(front) => &mut front.nodes,
                        None => {
                            fronts.push_back(Front {
                                level,
                                depth,
                                scope,
                                nodes: Vec::new(),
                                path: Vec::new(),
                                linked: None,
                            });
                            &mut fronts.back_mut().expect("just added").nodes
                        }
                    };
                    let mut seen: HashSet<Sid> = nodes.iter().cloned().collect();
                    nodes.extend(next.into_iter().filter(|node| seen.insert(node.clone())));
                }
            }
        }
        Ok(Some(Arc::new(found)))
    }

    /// Read one step from the nodes of a front, as a query of its own.
    fn read_step<'a>(
        &'a self,
        read: ReadStep<'a>,
        vars: &VarRegistry,
        executable: &'a ExecutableQuery,
        tracker: &'a Tracker,
        r2rml: R2rmlProviders<'a>,
        options: &'a QueryExecutionOptions,
    ) -> BoxFuture<'a, Result<StepRows, QueryError>> {
        let ReadStep {
            reader,
            selections,
            front,
            step,
            way,
        } = read;
        // Over a link of the WHERE clause, its variables are the query's own.
        let mut vars = match way.linked {
            Some(_) => vars.clone(),
            None => VarRegistry::new(),
        };
        let root = way.linked.unwrap_or_else(|| vars.fresh("?node"));
        let mut then = Vec::new();
        let (mut from, mut to) = (root, root);
        for step in front.path.iter().chain([step]) {
            (from, to) = (to, vars.fresh("?value"));
            let (subject, predicate, object) = match step {
                Step::Forward(p) => (from, Ref::Sid(p.clone()), to),
                Step::Reverse(p) => (to, Ref::Sid(p.clone()), from),
                Step::Any => (from, Ref::Var(vars.fresh("?property")), to),
            };
            let triple = TriplePattern::new(Ref::Var(subject), predicate, Term::Var(object));
            then.push(Pattern::Triple(triple));
        }
        // A nested node that has no value is a row too: its stored ones are not shown.
        if way.instead {
            let last = then.pop();
            then.push(Pattern::Optional(last.into_iter().collect()));
        }
        let rows = front.nodes.iter().cloned();
        let nodes = Pattern::Values {
            vars: vec![root],
            rows: rows.map(|node| vec![Binding::sid(node)]).collect(),
        };
        let mut reached = None;
        let mut patterns = vec![nodes];
        match way.linked {
            Some(var) => {
                // Another branch of the clause can bind the variable to a node that no
                // live link leads to.
                let mark = *reached.insert(vars.fresh("?reached"));
                let expr = Expression::Const(FlakeValue::Boolean(true));
                then.insert(0, Pattern::Bind { var: mark, expr });
                let clause = &executable.query.patterns;
                patterns.extend(selections.linked(clause, var, &then).unwrap_or_default());
            }
            None => {
                patterns.append(&mut then);
                if let Some(graph) = &front.scope {
                    patterns = vec![Pattern::Graph {
                        name: GraphName::Iri(Arc::clone(graph)),
                        patterns,
                    }];
                }
            }
        }
        let mut query = Query::new(crate::ParsedContext::default());
        let shown = [from, to].into_iter().chain(reached);
        query.output = QueryOutput::select_all(shown.collect());
        query.patterns = patterns;
        // A selection is read from the default graph itself.
        query.union_default_graph = Some(false);
        let mut own = ExecutableQuery::new(query, ReasoningConfig::default());
        own.graph_policies.clone_from(&executable.graph_policies);
        async move {
            let rows = match reader {
                Reader::View(view) => {
                    let run = self.execute_view_tracked_with_r2rml(
                        view, &vars, &own, tracker, r2rml, options,
                    );
                    run.await.map(|(rows, _)| rows)
                }
                Reader::Dataset(dataset) => {
                    let run = self.execute_dataset_tracked_with_r2rml(
                        dataset, &vars, &own, tracker, r2rml, options,
                    );
                    run.await.map(|(rows, ..)| rows)
                }
            };
            let rows = rows.map_err(|e| match e {
                QueryError::InvalidQuery(why) => QueryError::InvalidQuery(format!(
                    "a live property is selected of the nodes this query returns. {why}"
                )),
                e => e,
            })?;
            Ok(StepRows {
                batches: rows,
                from,
                to,
                reached,
            })
        }
        .boxed()
    }
}

struct ReadStep<'a> {
    reader: Reader<'a>,
    selections: &'a Selections<'a>,
    front: &'a Front<'a>,
    step: &'a Step,
    way: Way,
}

/// One way that a step is read.
#[derive(Clone, Copy)]
struct Way {
    /// Whether what it finds is for the formatter, and not only where the next step
    /// starts.
    is_live: bool,
    /// The variable of the WHERE clause that it starts from.
    linked: Option<VarId>,
    /// Whether what it finds takes the place of what the graph stores of a node.
    instead: bool,
}

/// The ways to read `step` from the nodes of `front`.
fn ways(front: &Front<'_>, step: &Step, selections: &Selections<'_>) -> Vec<Way> {
    let Some(predicate) = step.predicate() else {
        return vec![Way {
            is_live: false,
            linked: front.linked.filter(|_| !front.path.is_empty()),
            instead: false,
        }];
    };
    // The class of a node that comes with an answer is in it, beside those the graph
    // stores.
    let is_type = fluree_db_core::is_rdf_type(predicate);
    let nested = Way {
        is_live: is_type || selections.is_supplied(predicate),
        linked: front.linked,
        instead: !is_type,
    };
    if !front.path.is_empty() {
        let instead = nested.is_live && nested.instead;
        return vec![Way { instead, ..nested }];
    }
    let of_record = Way {
        is_live: selections.is_of_record(predicate),
        linked: None,
        instead: false,
    };
    match front.linked {
        Some(_) if nested.is_live && of_record.is_live => vec![nested, of_record],
        Some(_) if nested.is_live => vec![nested],
        _ => vec![of_record],
    }
}

struct StepRows {
    batches: Vec<Batch>,
    from: VarId,
    to: VarId,
    /// Bound on the rows that count, where some do not.
    reached: Option<VarId>,
}

impl StepRows {
    /// Each node, with a value of it, or `None` if it has none.
    fn rows(&self) -> impl Iterator<Item = (&Binding, Option<&Binding>)> {
        let rows = self.batches.iter();
        let rows = rows.flat_map(|batch| (0..batch.len()).map(move |row| (batch, row)));
        rows.filter_map(|(batch, row)| {
            let bound = |var| {
                let bound = batch.get(row, var);
                bound.filter(|b| !matches!(b, Binding::Unbound | Binding::Poisoned))
            };
            if self.reached.is_some_and(|reached| bound(reached).is_none()) {
                return None;
            }
            Some((bound(self.from)?, bound(self.to)))
        })
    }
}

impl LiveNodes {
    fn add(
        &mut self,
        primary: &GraphDb,
        scope: &Scope,
        subject: &Binding,
        predicate: &Sid,
        value: Option<&Binding>,
        way: Way,
    ) -> Result<(), QueryError> {
        let subject = value_of(primary, subject)?;
        let predicate = primary.snapshot.decode_sid(predicate);
        let (Some(LiveValue::Node(subject)), Some(predicate)) = (subject, predicate) else {
            return Ok(());
        };
        let nodes = self.0.entry(scope.clone()).or_default();
        let properties = nodes.entry(subject).or_default();
        let read = properties.entry(predicate.into()).or_default();
        read.instead |= way.instead;
        let value = match value {
            Some(value) => value_of(primary, value)?,
            None => None,
        };
        // A node can be reached in several ways.
        if let Some(value) = value.filter(|value| !read.values.contains(value)) {
            read.values.push(value);
        }
        Ok(())
    }
}

fn decoded(primary: &GraphDb, binding: &Binding) -> Result<Binding, QueryError> {
    let graph = primary.binary_graph();
    crate::format::materialize::materialize_with_graph(graph.as_ref(), binding)
        .map_err(|e| QueryError::Internal(e.to_string()))
}

/// A node, and the ledger that it was found in where the query says.
type Found = (Sid, Option<Arc<str>>);

/// The node that `binding` is, in the codes of `primary`.
fn node_of(primary: &GraphDb, binding: &Binding) -> Result<Option<Found>, QueryError> {
    let encode = |iri: &str| primary.snapshot.encode_iri(iri);
    Ok(match decoded(primary, binding)? {
        Binding::Sid { sid, .. } => Some((sid, None)),
        Binding::IriMatch {
            iri, ledger_alias, ..
        } => encode(&iri).map(|sid| (sid, Some(ledger_alias))),
        Binding::Iri(iri) => encode(&iri).map(|sid| (sid, None)),
        _ => None,
    })
}

fn value_of(primary: &GraphDb, binding: &Binding) -> Result<Option<LiveValue>, QueryError> {
    let snapshot = &primary.snapshot;
    Ok(match decoded(primary, binding)? {
        Binding::Sid { sid, .. } => snapshot
            .decode_sid(&sid)
            .map(|iri| LiveValue::Node(iri.into())),
        Binding::IriMatch { iri, .. } | Binding::Iri(iri) => Some(LiveValue::Node(iri)),
        Binding::Lit { val, dtc, .. } => {
            let datatype = snapshot.decode_sid(dtc.datatype());
            datatype.map(|datatype| LiveValue::Literal {
                value: val,
                datatype: datatype.into(),
                lang: match dtc {
                    DatatypeConstraint::LangTag(lang) => Some(lang),
                    DatatypeConstraint::Explicit(_) => None,
                },
            })
        }
        _ => None,
    })
}
