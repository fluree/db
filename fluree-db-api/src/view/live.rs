//! What a query reads of the API sources attached to its graphs
//! ([`crate::graph_source::attached`]): the policies that say what is live, a
//! provider that can ask the sources, and the live values of the nodes it selects.
//!
//! A selection of nodes (`{"?payee": ["ex:name", "ex:status"]}`) is read while the
//! result is formatted, from what the graph stores. The live properties it names are
//! read here before, once the rows are known ([`Fluree::live_nodes`]): as patterns on
//! the selected nodes, so what they may ask of a source, what they may see, and what is
//! refused is as for a pattern in a WHERE clause. A `*` names none.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use fluree_db_core::{
    DatatypeConstraint, Flake, FlakeMeta, FlakeValue, LedgerSnapshot, OverlayProvider, Sid, Tracker,
};
use fluree_db_query::ir::triple::{Ref, Term, TriplePattern};
use fluree_db_query::ir::{
    Column, GraphName, NestedSelectSpec, Pattern, Query, QueryOutput, ReasoningConfig, Root,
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

/// The values of one node, each with its property.
type Properties = Vec<(Arc<str>, LiveValue)>;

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

    /// What was read of `subject`, for the properties that `level` names and that
    /// `stored` does not hold already. In the order an index has them.
    pub(crate) fn flakes(
        &self,
        scope: &Scope,
        snapshot: &LedgerSnapshot,
        subject: &Sid,
        level: &NestedSelectSpec,
        stored: &[Flake],
    ) -> Vec<Flake> {
        let nodes = self.0.get(scope);
        let iri = nodes.and_then(|_| snapshot.decode_sid(subject));
        let Some(values) = iri.and_then(|iri| nodes?.get(&*iri)) else {
            return Vec::new();
        };
        let encode = |iri: &str| snapshot.namespaces().encode_iri(iri);
        let mut flakes = Vec::new();
        for (predicate, _) in level.named() {
            let Some(named) = snapshot.decode_sid(predicate) else {
                continue;
            };
            for (_, value) in values.iter().filter(|(p, _)| **p == *named) {
                let (value, datatype, meta) = match value {
                    LiveValue::Node(iri) => (
                        FlakeValue::Ref(encode(iri)),
                        fluree_db_core::edge::id_datatype_sid(),
                        None,
                    ),
                    LiveValue::Literal {
                        value,
                        datatype,
                        lang,
                    } => (
                        value.clone(),
                        encode(datatype),
                        lang.as_deref().map(FlakeMeta::with_lang),
                    ),
                };
                let is_held = |held: &Flake| {
                    held.p == *predicate
                        && held.o == value
                        && (matches!(value, FlakeValue::Ref(_))
                            || (held.dt == datatype
                                && held.m.as_ref().and_then(|m| m.lang.as_ref())
                                    == meta.as_ref().and_then(|m| m.lang.as_ref())))
                };
                if stored.iter().any(is_held) {
                    continue;
                }
                let (subject, predicate) = (subject.clone(), predicate.clone());
                flakes.push(Flake::new(
                    subject, predicate, value, datatype, 0, true, meta,
                ));
            }
        }
        flakes.sort_by(fluree_db_core::comparator::cmp_spot);
        flakes
    }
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

    /// The live properties of the graphs that a selection reads.
    fn live(self) -> HashSet<&'a str> {
        let views: Vec<&GraphDb> = match self {
            Self::View(view) => vec![view],
            Self::Dataset(dataset) => dataset.views().collect(),
        };
        let attached = views.into_iter().filter_map(GraphDb::attached);
        let sources = attached.flat_map(|attached| &attached.sources);
        sources.flat_map(AttachedSource::live).collect()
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

/// Nodes to be read as one level of a selection says.
struct Front<'s> {
    level: &'s NestedSelectSpec,
    /// How many more steps are expanded by the selection of the level itself.
    depth: usize,
    scope: Scope,
    /// Where `path` starts. It is empty but where its steps are live: a node that
    /// comes with an answer is found from the one the source is asked about.
    nodes: Vec<Sid>,
    path: Vec<Step>,
}

/// What tells which selections name a live property.
struct Selections<'a> {
    live: HashSet<&'a str>,
    primary: &'a GraphDb,
}

impl Selections<'_> {
    fn is_live(&self, predicate: &Sid) -> bool {
        let iri = self.primary.snapshot.decode_sid(predicate);
        iri.is_some_and(|iri| self.live.contains(&*iri))
    }

    fn is_type(&self, predicate: &Sid) -> bool {
        fluree_db_core::is_rdf_type(predicate)
    }

    /// Whether `level` names one, or a selection inside it does.
    fn read_live(&self, level: &NestedSelectSpec) -> bool {
        let reverse = level.reverse().iter();
        let reverse = reverse.map(|(predicate, spec)| (predicate, spec.as_deref()));
        level.named().chain(reverse).any(|(predicate, inner)| {
            self.is_live(predicate) || inner.is_some_and(|inner| self.read_live(inner))
        })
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
            live: reader.live(),
            primary,
        };
        let columns = executable.query.output.columns().unwrap_or_default();
        let specs = columns.iter().filter_map(Column::as_hydration);
        let specs = specs.filter(|spec| selections.read_live(&spec.level));
        let mut fronts = VecDeque::new();
        let has_rows = batches.iter().any(|batch| !batch.is_empty());
        for spec in specs.filter(|_| has_rows) {
            let mut roots: HashMap<Scope, Vec<Sid>> = HashMap::new();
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
                let (is_live, is_type) = match &step {
                    Step::Forward(p) | Step::Reverse(p) => (selections.is_live(p), {
                        // The class of a node that came with an answer is in it.
                        !front.path.is_empty() && selections.is_type(p)
                    }),
                    Step::Any => (false, false),
                };
                let inner = inner.or_else(|| (front.depth > 0).then_some(front.level));
                let inner = inner.filter(|inner| selections.read_live(inner));
                if !is_live && !is_type && inner.is_none() {
                    continue;
                }
                let read = ReadStep {
                    reader,
                    front: &front,
                    step: &step,
                };
                let batches = self
                    .read_step(read, executable, tracker, r2rml, options)
                    .await?;
                let mut next = Vec::new();
                for batch in &batches.rows {
                    for row in 0..batch.len() {
                        let of = |var| batch.get(row, var);
                        let (Some(from), Some(to)) = (of(batches.from), of(batches.to)) else {
                            continue;
                        };
                        if is_live || is_type {
                            let predicate = match &step {
                                Step::Forward(p) | Step::Reverse(p) => p,
                                Step::Any => continue,
                            };
                            found.add(primary, &front.scope, from, predicate, to)?;
                        } else if let Some((node, _)) = node_of(primary, to)? {
                            next.push(node);
                        }
                    }
                }
                let Some(level) = inner else {
                    continue;
                };
                let depth = front.depth.saturating_sub(1);
                let scope = front.scope.clone();
                if is_live {
                    let mut path = front.path.clone();
                    path.push(step);
                    fronts.push_back(Front {
                        level,
                        depth,
                        scope,
                        nodes: front.nodes.clone(),
                        path,
                    });
                    continue;
                }
                let same = fronts.iter_mut().find(|other| {
                    std::ptr::eq(other.level, level)
                        && other.depth == depth
                        && other.scope == scope
                        && other.path.is_empty()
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
                        });
                        &mut fronts.back_mut().expect("just added").nodes
                    }
                };
                let mut seen: HashSet<Sid> = nodes.iter().cloned().collect();
                nodes.extend(next.into_iter().filter(|node| seen.insert(node.clone())));
            }
        }
        Ok(Some(Arc::new(found)))
    }

    /// Read one step from the nodes of a front, as a query of its own.
    fn read_step<'a>(
        &'a self,
        read: ReadStep<'a>,
        executable: &'a ExecutableQuery,
        tracker: &'a Tracker,
        r2rml: R2rmlProviders<'a>,
        options: &'a QueryExecutionOptions,
    ) -> BoxFuture<'a, Result<StepRows, QueryError>> {
        let ReadStep {
            reader,
            front,
            step,
        } = read;
        let mut vars = VarRegistry::new();
        let root = vars.get_or_insert("?node");
        let rows = front.nodes.iter().cloned();
        let mut patterns = vec![Pattern::Values {
            vars: vec![root],
            rows: rows.map(|node| vec![Binding::sid(node)]).collect(),
        }];
        let (mut from, mut to) = (root, root);
        for (at, step) in front.path.iter().chain([step]).enumerate() {
            (from, to) = (to, vars.get_or_insert(&format!("?value{at}")));
            let (subject, predicate, object) = match step {
                Step::Forward(p) => (from, Ref::Sid(p.clone()), to),
                Step::Reverse(p) => (to, Ref::Sid(p.clone()), from),
                Step::Any => (from, Ref::Var(vars.get_or_insert("?property")), to),
            };
            let triple = TriplePattern::new(Ref::Var(subject), predicate, Term::Var(object));
            patterns.push(Pattern::Triple(triple));
        }
        if let Some(graph) = &front.scope {
            patterns = vec![Pattern::Graph {
                name: GraphName::Iri(Arc::clone(graph)),
                patterns,
            }];
        }
        let mut query = Query::new(crate::ParsedContext::default());
        query.output = QueryOutput::select_all(vec![from, to]);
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
            Ok(StepRows { rows, from, to })
        }
        .boxed()
    }
}

struct ReadStep<'a> {
    reader: Reader<'a>,
    front: &'a Front<'a>,
    step: &'a Step,
}

struct StepRows {
    rows: Vec<Batch>,
    from: VarId,
    to: VarId,
}

impl LiveNodes {
    fn add(
        &mut self,
        primary: &GraphDb,
        scope: &Scope,
        subject: &Binding,
        predicate: &Sid,
        value: &Binding,
    ) -> Result<(), QueryError> {
        let snapshot = &primary.snapshot;
        let (Some(LiveValue::Node(subject)), Some(value)) =
            (value_of(primary, subject)?, value_of(primary, value)?)
        else {
            return Ok(());
        };
        let Some(predicate) = snapshot.decode_sid(predicate) else {
            return Ok(());
        };
        let nodes = self.0.entry(scope.clone()).or_default();
        let values = nodes.entry(subject).or_default();
        // A node can be reached in several ways.
        if !values.iter().any(|(p, v)| **p == *predicate && *v == value) {
            values.push((predicate.into(), value));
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
