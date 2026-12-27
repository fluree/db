//! Runs a `GRAPH` block over sources that answer only by lookup
//! ([`crate::lookup`]).
//!
//! The operator gathers outer rows into a window, asks each source once about
//! the subjects those rows name, and holds what it answers as in-memory
//! tables. The block then runs over the tables as it would over any mapped
//! source: the same rewrite, joins, filters and view policy, with a table
//! provider that reads the tables instead of a source. Each outer row carries
//! its number through that plan, so the operator can join by row, whatever the
//! block binds, and emit the rows in the order they came.
//!
//! For sources attached to a graph, the rows whose subject is live go to them, and
//! the graph's own triples answer the rest, the same way.
//!
//! A row that leaves a subject unbound is an error. The planner's check
//! ([`crate::lookup::tag_query`]) should have refused such a query; this one
//! keeps a plan it did not foresee from returning a partial answer.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use fluree_db_core::{FlakeValue, GraphId, Sid};
use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use fluree_db_tabular::ColumnBatch;
use rustc_hash::{FxHashMap, FxHashSet};

use super::operator::R2rmlParentMemo;
use super::policy::{R2rmlPolicyGate, Verdict};
use super::provider::{
    ColumnBatchStream, LookupAnswer, LookupRead, R2rmlProvider, R2rmlTableProvider, ScanFilter,
    ScanTopK,
};
use super::sql_lane::optional::LeftJoin;
use super::sql_lane::terms::iri_of_binding;
use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::dataset::DataSet;
use crate::error::{QueryError, Result};
use crate::execute::build_where_operators_seeded;
use crate::graph::GraphOperator;
use crate::group_aggregate::GroupKeyOwned;
use crate::ir::{GraphName, Pattern};
use crate::lookup::{Asked, AttachedTo, LookupBlock, LookupSource};
use crate::object_binding::ScopeCrossing;
use crate::operator::flush::{pull_window, FlushSchedule};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::seed::BatchSeedOperator;
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;

/// Carries an outer row's number through the block. `VarRegistry` never hands
/// this id out, and [`crate::property_join`] uses the one above it.
const ROW: VarId = VarId(u16::MAX - 2);

/// The most subjects a policy may single out before its verdicts are left to
/// the rows.
const POLICY_SUBJECT_CAP: usize = 1000;

/// Rows by the name of the table they are of.
type Tables = HashMap<String, Vec<ColumnBatch>>;

/// What a source answered about one window's subjects.
struct Answered {
    mapping: Arc<CompiledR2rmlMapping>,
    tables: Tables,
}

impl std::fmt::Debug for Answered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.tables.keys()).finish()
    }
}

#[async_trait]
impl R2rmlProvider for Answered {
    async fn has_r2rml_mapping(&self, _: &str) -> Result<bool> {
        Ok(true)
    }

    async fn compiled_mapping(&self, _: &str, _: Option<i64>) -> Result<Arc<CompiledR2rmlMapping>> {
        Ok(Arc::clone(&self.mapping))
    }
}

#[async_trait]
impl R2rmlTableProvider for Answered {
    /// The whole table: a filter is a hint, and the scan applies its own.
    async fn scan_table(
        &self,
        _graph_source_id: &str,
        table_name: &str,
        _projection: &[String],
        _filters: &[ScanFilter],
        _topk: Option<&ScanTopK>,
        _as_of_t: Option<i64>,
    ) -> Result<ColumnBatchStream> {
        let batches = self.tables.get(table_name).cloned().unwrap_or_default();
        Ok(Box::pin(futures::stream::iter(batches.into_iter().map(Ok))))
    }
}

/// What is left to run over the window in hand.
enum Step {
    /// The source at this place in the block, for these of the window's rows.
    Source(usize, Vec<usize>),
    /// The same, with what it answered about them.
    Answered(usize, Vec<usize>, Tables),
    /// `GRAPH ?g` over the dataset's other graphs.
    Others,
    /// What the graph itself holds, for the rows whose sources have left it to it.
    Rest,
    /// What the graph itself holds, for these of the window's rows. Of several graphs
    /// read as one, all but the last: those rows have it from a source attached there.
    Stored(Vec<usize>, Vec<GraphKey>),
}

/// A graph of a dataset, by its ledger and its place there.
type GraphKey = (Arc<str>, GraphId);

/// A plan running over the window in hand.
struct Running {
    inner: BoxedOperator,
    /// `None` for the dataset's other graphs, which [`GraphOperator`] scopes.
    source: Option<Scoped>,
    /// The default graphs that a plan over what is stored does not read.
    without: Vec<GraphKey>,
}

/// How one source's plan is scoped to it.
struct Scoped {
    graph: Arc<str>,
    answered: Arc<Answered>,
    /// The tables' own. The query's is keyed by source and table alone, so it
    /// would answer from another window's rows.
    parents: R2rmlParentMemo,
    /// The ledger its rows are stamped with, when the dataset spans several.
    home: Option<Arc<str>>,
    crossing: ScopeCrossing,
    /// Whose rules decide what is shown, for a source that no dataset holds.
    attached: Option<Arc<AttachedTo>>,
}

impl Scoped {
    fn context<'c>(&'c self, ctx: &ExecutionContext<'c>) -> ExecutionContext<'c> {
        let mut scope = ctx.with_active_graph(Arc::clone(&self.graph));
        if let Some(attached) = &self.attached {
            scope.policy_enforcer = Some(Arc::clone(&attached.policy));
            scope.policy_source = Some(Arc::clone(&self.graph));
        }
        scope.r2rml_provider = Some(&*self.answered);
        scope.r2rml_table_provider = Some(&*self.answered);
        scope.r2rml_parent_memo = R2rmlParentMemo::clone(&self.parents);
        if let Some(home) = &self.home {
            scope.eager_materialization = true;
            scope.scan_provenance_ledger = Some(Arc::clone(home));
        }
        scope
    }
}

pub struct LookupOperator {
    child: BoxedOperator,
    block: LookupBlock,
    planning: PlanningContext,
    /// The outer variables, then those only the block binds.
    joined_schema: Arc<[VarId]>,
    schema: Arc<[VarId]>,
    join: LeftJoin,
    /// `OPTIONAL`: an outer row nothing matched comes out once.
    optional: bool,
    row_budget: Option<usize>,
    /// Outer rows per window. Under a `LIMIT` the first windows are small, as
    /// each row can cost a request.
    windows: Option<FlushSchedule>,
    pending: Option<(Batch, usize)>,
    window: Option<Batch>,
    steps: VecDeque<Step>,
    running: Option<Running>,
    /// For each source, whether the block can match under the view policy, and
    /// the predicates it shows. Settled when the source is first asked.
    viewable: Vec<Option<Option<FxHashSet<Arc<str>>>>>,
    /// The window's solutions so far, by row, where a source and the graph can
    /// give the same one.
    given: FxHashSet<(usize, Vec<GroupKeyOwned>)>,
    /// The columns a solution differs from another of its row in: those of the block's
    /// variables. An outer one can be unbound on some rows and is bound here then.
    solved: Vec<usize>,
    /// The column of the rows' numbers. A block can run on the rows of another, whose
    /// own numbers are then in a column too.
    row: VarId,
    /// Which of the window's rows no attached source answers.
    rest: Vec<bool>,
    /// By row, the graphs whose own values a source of the block replaces. A record's
    /// are hidden by their policy.
    replaced: Vec<Vec<GraphKey>>,
    state: OperatorState,
}

impl LookupOperator {
    pub fn new(
        child: BoxedOperator,
        block: LookupBlock,
        optional: bool,
        planning: PlanningContext,
        downstream: Option<&[VarId]>,
    ) -> Self {
        let mut joined: Vec<VarId> = child.schema().to_vec();
        for var in block.produced_vars() {
            if !joined.contains(&var) {
                joined.push(var);
            }
        }
        let produced = block.produced_vars();
        let solved = (0..joined.len())
            .filter(|&column| produced.contains(&joined[column]))
            .collect();
        let mut row = ROW;
        while joined.contains(&row) {
            row = VarId(row.0 - 1);
        }
        let joined_schema: Arc<[VarId]> = joined.into();
        let schema = crate::operator::compute_trimmed_vars(&joined_schema, downstream)
            .unwrap_or_else(|| Arc::clone(&joined_schema));
        let mut join = LeftJoin::new(
            child.schema().len(),
            &joined_schema,
            Arc::clone(&schema),
            planning.unmatched_optional.binding(),
        );
        join.keep_unmatched(optional);
        Self {
            child,
            viewable: vec![None; block.sources.len()],
            block,
            planning,
            joined_schema,
            schema,
            join,
            optional,
            row_budget: None,
            windows: None,
            pending: None,
            window: None,
            steps: VecDeque::new(),
            running: None,
            given: FxHashSet::default(),
            solved,
            row,
            rest: Vec::new(),
            replaced: Vec::new(),
            state: OperatorState::Created,
        }
    }

    fn windows(&self, ctx: &ExecutionContext<'_>) -> FlushSchedule {
        match self.row_budget {
            None => FlushSchedule::fixed(ctx.batch_size),
            // Each outer row is a result row at least.
            Some(budget) if self.optional => FlushSchedule::ramped_from(budget, ctx.batch_size),
            Some(budget) => FlushSchedule::budgeted_in_steps(budget, ctx.batch_size),
        }
    }

    /// The next window, and what to run over it. `false` once there is none.
    async fn next_window(&mut self, ctx: &ExecutionContext<'_>) -> Result<bool> {
        let mut windows = match self.windows.take() {
            Some(windows) => windows,
            None => self.windows(ctx),
        };
        let size = windows.size();
        windows.advance();
        self.windows = Some(windows);
        // Split a batch only under a budget: a request is saved for each row
        // the `LIMIT` never needs.
        let exact = self.row_budget.is_some();
        let Some(window) =
            pull_window(&mut self.child, &mut self.pending, size, exact, ctx).await?
        else {
            return Ok(false);
        };
        let rows = 0..window.len();
        self.given.clear();
        match &self.block.name {
            _ if self.block.stored.is_some() => self.attached_steps(ctx, &window).await?,
            GraphName::Iri(_) => self.steps.push_back(Step::Source(0, rows.collect())),
            GraphName::Var(var) => {
                let member_of = |row: usize| -> Result<Option<Arc<str>>> {
                    match window.get(row, *var) {
                        None | Some(Binding::Unbound) => Ok(None),
                        Some(bound) => {
                            let name = GraphOperator::graph_iri_of(ctx, bound)?;
                            let member = name.as_ref().and_then(|name| {
                                ctx.explicit_dataset().and_then(|ds| ds.member_name(name))
                            });
                            // Bound to what names no member matches no graph.
                            Ok(Some(member.unwrap_or_else(|| Arc::from(""))))
                        }
                    }
                };
                let bound: Vec<Option<Arc<str>>> = rows.map(member_of).collect::<Result<_>>()?;
                for (place, source) in self.block.sources.iter().enumerate() {
                    let rows: Vec<usize> = (0..window.len())
                        .filter(|&row| bound[row].as_ref().is_none_or(|g| *g == source.graph))
                        .collect();
                    if !rows.is_empty() {
                        self.steps.push_back(Step::Source(place, rows));
                    }
                }
                self.steps.push_back(Step::Others);
            }
        }
        self.window = Some(window);
        Ok(true)
    }

    /// Split `window` between the sources attached to the graph and the graph
    /// itself, by whether each row's subject is live.
    async fn attached_steps(&mut self, ctx: &ExecutionContext<'_>, window: &Batch) -> Result<()> {
        self.rest = vec![true; window.len()];
        self.replaced = vec![Vec::new(); window.len()];
        for (place, source) in self.block.sources.iter().enumerate() {
            let Some(attached) = &source.attached else {
                continue;
            };
            let rows = live_rows(ctx, source, attached, window).await?;
            if rows.is_empty() {
                continue;
            }
            if let Some(refuses) = &attached.refuses {
                return Err(QueryError::InvalidQuery(refuses.clone()));
            }
            if attached.is_certain {
                take(&mut self.rest, &mut self.replaced, attached, &rows);
            }
            self.steps.push_back(Step::Source(place, rows));
        }
        self.steps.push_back(Step::Rest);
        Ok(())
    }

    /// Once every source has run, have the graph matched for the rows left to it.
    fn stored_steps(&mut self) {
        let always = self.block.stored.as_ref().is_some_and(|s| s.always);
        let mut rows: BTreeMap<Vec<GraphKey>, Vec<usize>> = BTreeMap::new();
        for (row, without) in self.replaced.drain(..).enumerate() {
            if always || self.rest[row] {
                rows.entry(without).or_default().push(row);
            }
        }
        for (without, rows) in rows {
            self.steps.push_back(Step::Stored(rows, without));
        }
    }

    async fn start(
        &mut self,
        ctx: &ExecutionContext<'_>,
        window: &Batch,
        step: Step,
    ) -> Result<Running> {
        let (place, rows, answered) = match step {
            Step::Source(place, rows) => (place, rows, None),
            Step::Answered(place, rows, tables) => (place, rows, Some(tables)),
            Step::Others => {
                let seed = numbered(
                    window,
                    &(0..window.len()).collect::<Vec<_>>(),
                    self.row,
                    |c| c,
                )?;
                let mut inner = GraphOperator::new(
                    Box::new(BatchSeedOperator::from_batch(seed)),
                    self.block.name.clone(),
                    self.block.patterns.clone(),
                    self.planning,
                );
                inner.skip_members(
                    self.block
                        .sources
                        .iter()
                        .map(|source| Arc::clone(&source.graph))
                        .collect(),
                );
                inner.open(ctx).await?;
                return Ok(Running {
                    inner: Box::new(inner),
                    source: None,
                    without: Vec::new(),
                });
            }
            Step::Rest => {
                return Err(QueryError::Internal("no plan is of the rows left".into()));
            }
            Step::Stored(rows, without) => {
                let seed = numbered(window, &rows, self.row, |column| column)?;
                let stored = self.block.stored.as_ref();
                let mut inner = build_where_operators_seeded(
                    Some(Box::new(BatchSeedOperator::from_batch(seed))),
                    stored.map_or(&[], |stored| &stored.patterns),
                    None,
                    None,
                    &self.planning,
                )?;
                match others_of(ctx, &without) {
                    None => inner.open(ctx).await?,
                    Some(others) => inner.open(&ctx.over_part(&others)).await?,
                }
                return Ok(Running {
                    inner,
                    source: None,
                    without,
                });
            }
        };
        let source = self.block.sources[place].clone();
        let home = match ctx.dataset {
            Some(ds) if ds.spans_multiple_ledgers() => match &source.attached {
                Some(attached) => Some(Arc::clone(&attached.ledger_id)),
                None => ds
                    .named_graph(&source.graph)
                    .map(|graph| Arc::clone(&graph.ledger_id)),
            },
            _ => None,
        };
        let mapping = &source.description.mapping;
        // Scoped to the source first, with nothing answered yet, for its policy.
        let mut scoped = Scoped {
            graph: Arc::clone(&source.graph),
            answered: Arc::new(Answered {
                mapping: Arc::clone(mapping),
                tables: HashMap::new(),
            }),
            parents: R2rmlParentMemo::default(),
            home,
            crossing: ScopeCrossing::between(ctx, &ctx.with_active_graph(source.graph.clone())),
            attached: source.attached.clone(),
        };
        if self.viewable[place].is_none() {
            let scope = scoped.context(ctx);
            self.viewable[place] = Some(viewable(&scope, &source, mapping).await?);
        }
        let (rows, tables) = match answered {
            Some(tables) => (rows, tables),
            None => {
                // Checked though policy hides it all, which does not excuse an
                // unbound subject.
                let hidden = FxHashSet::default();
                let viewable = self.viewable[place].as_ref().and_then(Option::as_ref);
                let asked = reads_of(ctx, &source, window, &rows, viewable.unwrap_or(&hidden))?;
                let answers = match asked.reads.is_empty() {
                    true => Vec::new(),
                    false => {
                        let provider = ctx.r2rml_table_provider.ok_or_else(|| {
                            QueryError::InvalidQuery("R2RML table provider not configured".into())
                        })?;
                        provider
                            .lookup(
                                &source.graph_source_id,
                                source.attached.as_ref().map(|attached| attached.graph.g_id),
                                asked.reads,
                                &ctx.cancellation,
                            )
                            .await?
                    }
                };
                if source.apart {
                    let mut parts = apart(&rows, &asked.by_row, &answers).into_iter();
                    let first = parts.next().unwrap_or_default();
                    // Next, ahead of the block's other sources.
                    for (rows, tables) in parts.rev() {
                        self.steps.push_front(Step::Answered(place, rows, tables));
                    }
                    first
                } else {
                    (rows, tables_of(answers.iter()))
                }
            }
        };
        scoped.answered = Arc::new(Answered {
            mapping: Arc::clone(mapping),
            tables,
        });

        let mut rows = rows;
        if let Some(attached) = source.attached.as_ref().filter(|a| !a.is_certain) {
            let links = attached.uncertain_links();
            let mut linked = self.over(ctx, &scoped, links, window, &rows).await?;
            let mut held = FxHashSet::default();
            while let Some(batch) = linked.next_batch(&scoped.context(ctx)).await? {
                held.extend(numbers_of(&batch, self.row)?);
            }
            linked.close();
            rows.retain(|row| held.contains(row));
            take(&mut self.rest, &mut self.replaced, attached, &rows);
        }
        let patterns = source.patterns(&self.block);
        let inner = self.over(ctx, &scoped, patterns, window, &rows).await?;
        Ok(Running {
            inner,
            source: Some(scoped),
            without: Vec::new(),
        })
    }

    /// The plan of `patterns` over what a source answered about `rows` of the window.
    async fn over(
        &self,
        ctx: &ExecutionContext<'_>,
        scoped: &Scoped,
        patterns: &[Pattern],
        window: &Batch,
        rows: &[usize],
    ) -> Result<BoxedOperator> {
        let scope = scoped.context(ctx);
        let rewritten = super::rewrite_patterns_for_r2rml_source(
            &scope,
            patterns,
            &scoped.graph,
            Some(&scoped.answered.mapping),
            false,
        )
        .await?;
        if rewritten.unconverted_count > 0 {
            return Err(super::r2rml_unsupported_pattern_error(
                &scoped.graph,
                rewritten.unconverted_count,
            ));
        }
        if !rewritten.unsupported.is_empty() {
            return Err(super::unsupported_subscope_error(
                &[&scoped.graph],
                &rewritten.unsupported,
            ));
        }
        let entered = scoped.crossing.enter_batch(window)?;
        let seed = if scoped.home.is_some() {
            numbered(&entered, rows, self.row, |column| {
                crate::dataset_operator::stamp_seed_row(column, ctx)
            })?
        } else if scoped.attached.is_some() {
            // In a query of one ledger an IRI is its code there. What a source
            // answers holds IRIs whole.
            let view = ctx.term_view();
            let mut failed = None;
            let seed = numbered(&entered, rows, self.row, |column| {
                let whole = column.into_iter().map(|bound| {
                    whole_iri(ctx, bound, view.as_ref()).unwrap_or_else(|e| {
                        failed.get_or_insert(e);
                        Binding::Unbound
                    })
                });
                whole.collect()
            })?;
            match failed {
                Some(e) => return Err(e),
                None => seed,
            }
        } else {
            numbered(&entered, rows, self.row, |column| column)?
        };
        let mut inner = build_where_operators_seeded(
            Some(Box::new(BatchSeedOperator::from_batch(seed))),
            &rewritten.patterns,
            None,
            None,
            &self.planning,
        )?;
        inner.open(&scope).await?;
        Ok(inner)
    }

    /// Take the running plan's next batch into the join. `false` once it has
    /// no more.
    async fn pull(&mut self, ctx: &ExecutionContext<'_>, running: &mut Running) -> Result<bool> {
        let batch = match &running.source {
            None => match others_of(ctx, &running.without) {
                None => running.inner.next_batch(ctx).await?,
                Some(others) => {
                    let scope = ctx.over_part(&others);
                    running.inner.next_batch(&scope).await?
                }
            },
            Some(scoped) => {
                let scope = scoped.context(ctx);
                match (running.inner.next_batch(&scope).await?, &scoped.home) {
                    (Some(batch), Some(home)) if !batch.is_empty() => Some(
                        crate::dataset_operator::stamp_provenance(batch, home, &scope)?,
                    ),
                    (batch, _) => batch,
                }
            }
        };
        let Some(batch) = batch else {
            running.inner.close();
            return Ok(false);
        };
        if batch.is_empty() {
            return Ok(true);
        }
        let rows = numbers_of(&batch, self.row)?;
        // `None` keeps every row.
        let (graph, kept) = match (&self.block.name, &running.source) {
            (GraphName::Var(var), Some(scoped)) => {
                let kept = self.rows_of_graph(ctx, scoped, *var, &batch, &rows)?;
                (Some((*var, ctx.iri_binding(&scoped.graph))), kept)
            }
            _ => (None, None),
        };
        let rows = match &kept {
            Some(kept) => kept.iter().map(|&row| rows[row]).collect(),
            None => rows,
        };
        // The outer row's own terms go back as they came.
        let attached = running
            .source
            .as_ref()
            .filter(|scoped| scoped.attached.is_some());
        let window = self.window.as_ref().filter(|_| attached.is_some());
        let outer_width = self.child.schema().len();
        let given = |at: usize| -> Option<Vec<Binding>> {
            let window = window.filter(|_| at < outer_width)?;
            let bound = rows.iter().map(|&row| {
                let bound = window.get_by_col(row, at);
                (!matches!(bound, Binding::Unbound)).then(|| bound.clone())
            });
            bound.collect()
        };
        let columns = self
            .joined_schema
            .iter()
            .enumerate()
            .map(|(at, var)| match (&graph, batch.column(*var)) {
                (_, Some(column)) if attached.is_some() => Ok(match given(at) {
                    Some(given) => given,
                    None => column.iter().map(|bound| coded_iri(ctx, bound)).collect(),
                }),
                (Some((name, binding)), _) if name == var => Ok(vec![binding.clone(); rows.len()]),
                (_, None) => Ok(vec![Binding::Unbound; rows.len()]),
                (_, Some(column)) => match &running.source {
                    Some(scoped) => scoped.crossing.leave_column(column, kept.as_deref()),
                    None => Ok(column.to_vec()),
                },
            })
            .collect::<Result<Vec<_>>>()?;
        let joined = Batch::from_parts(Arc::clone(&self.joined_schema), columns, rows.len())?;
        // So can two records that hold the same node.
        let stored = self.block.stored.as_ref();
        let (joined, rows) = match stored.is_some_and(|s| s.always || self.block.sources.len() > 1)
        {
            true => self.not_given(ctx, joined, rows)?,
            false => (joined, rows),
        };
        self.join.add(joined, rows.into_iter(), ctx)?;
        Ok(true)
    }

    /// Those of `joined` that its row has not been given yet. A triple that both a
    /// source and a graph hold is one triple.
    fn not_given(
        &mut self,
        ctx: &ExecutionContext<'_>,
        joined: Batch,
        rows: Vec<usize>,
    ) -> Result<(Batch, Vec<usize>)> {
        let view = ctx.term_view();
        let mut kept = Vec::with_capacity(rows.len());
        for (at, &row) in rows.iter().enumerate() {
            let solution = self.solved.iter().map(|&column| {
                let term = joined.get_by_col(at, column);
                let term = crate::group_aggregate::materialize_encoded(term, view.as_ref())?;
                Ok(crate::group_aggregate::binding_to_group_key_owned(&term))
            });
            if self.given.insert((row, solution.collect::<Result<_>>()?)) {
                kept.push(at);
            }
        }
        if kept.len() == rows.len() {
            return Ok((joined, rows));
        }
        let columns = (0..self.joined_schema.len()).map(|column| {
            let column = kept.iter().map(|&at| joined.get_by_col(at, column).clone());
            column.collect::<Vec<_>>()
        });
        let columns = columns.collect();
        let joined = Batch::from_parts(Arc::clone(&self.joined_schema), columns, kept.len())?;
        Ok((joined, kept.into_iter().map(|at| rows[at]).collect()))
    }

    /// The rows of `batch` whose `?g`, where the block binds it itself, is the
    /// graph they are of: `GRAPH ?g` joins its name to the block's solutions,
    /// as [`GraphOperator`] does. `None` when that is all of them.
    fn rows_of_graph(
        &self,
        ctx: &ExecutionContext<'_>,
        scoped: &Scoped,
        var: VarId,
        batch: &Batch,
        rows: &[usize],
    ) -> Result<Option<Vec<usize>>> {
        let Some(column) = batch.column(var) else {
            return Ok(None);
        };
        // An outer row's own `?g` chose the graph, in whatever form it named it.
        let outer = self.window.as_ref().and_then(|window| window.column(var));
        let chosen =
            |row: usize| outer.is_some_and(|outer| !matches!(outer[row], Binding::Unbound));
        let scope = scoped.context(ctx);
        let mut kept = Vec::with_capacity(rows.len());
        for (at, (bound, &row)) in column.iter().zip(rows).enumerate() {
            if bound.is_unbound_or_poisoned()
                || chosen(row)
                || GraphOperator::graph_iri_of(&scope, bound)?.as_ref() == Some(&scoped.graph)
            {
                kept.push(at);
            }
        }
        Ok((kept.len() < rows.len()).then_some(kept))
    }
}

/// Note that `attached` answers for `rows`: the graph itself does not.
fn take(rest: &mut [bool], replaced: &mut [Vec<GraphKey>], attached: &AttachedTo, rows: &[usize]) {
    for &row in rows {
        rest[row] = false;
        if attached.nested {
            replaced[row].push((Arc::clone(&attached.ledger_id), attached.graph.g_id));
        }
    }
}

/// The numbers of the window's rows that the rows of a plan are of.
fn numbers_of(batch: &Batch, row: VarId) -> Result<Vec<usize>> {
    let numbers = batch.column(row).into_iter().flatten();
    let numbers = numbers.map(|number| match number {
        Binding::Lit {
            val: FlakeValue::Long(row),
            ..
        } => Some(*row as usize),
        _ => None,
    });
    numbers
        .collect::<Option<Vec<usize>>>()
        .filter(|rows| rows.len() == batch.len())
        .ok_or_else(|| QueryError::Internal("a lookup lost its rows' numbers".into()))
}

/// These rows of `window`, each column through `form`, and their numbers as `row`.
fn numbered(
    window: &Batch,
    rows: &[usize],
    row: VarId,
    mut form: impl FnMut(Vec<Binding>) -> Vec<Binding>,
) -> Result<Batch> {
    let mut schema = window.schema().to_vec();
    let mut columns: Vec<Vec<Binding>> = (0..schema.len())
        .map(|col| {
            let column = rows.iter().map(|&row| window.get_by_col(row, col).clone());
            form(column.collect())
        })
        .collect();
    schema.push(row);
    let numbers = rows.iter().map(|&row| {
        Binding::lit(
            FlakeValue::Long(row as i64),
            fluree_db_core::Sid::xsd_integer(),
        )
    });
    columns.push(numbers.collect());
    Ok(Batch::from_parts(schema.into(), columns, rows.len())?)
}

/// `bound` with its IRI whole, as a source's answers have theirs.
fn whole_iri(
    ctx: &ExecutionContext<'_>,
    bound: Binding,
    view: Option<&fluree_db_binary_index::TermView>,
) -> Result<Binding> {
    let bound = match bound.is_encoded() {
        true => crate::group_aggregate::materialize_encoded(&bound, view)?,
        false => bound,
    };
    Ok(match &bound {
        Binding::Sid { sid, .. } => match ctx.decode_sid(sid) {
            Some(iri) => Binding::iri(iri),
            None => bound,
        },
        _ => bound,
    })
}

/// A term of a source's answer as a scan of the query's ledger gives it.
fn coded_iri(ctx: &ExecutionContext<'_>, bound: &Binding) -> Binding {
    match bound {
        Binding::Iri(iri) => ctx.iri_binding(iri),
        _ => bound.clone(),
    }
}

/// The rows of all of `answers`, by table.
fn tables_of<'a>(answers: impl Iterator<Item = &'a LookupAnswer>) -> Tables {
    let mut tables = Tables::new();
    for (name, batch) in answers.flat_map(|answer| &answer.tables) {
        tables.entry(name.clone()).or_default().push(batch.clone());
    }
    tables
}

/// `rows` in groups that asked about the same subjects, each with the answers
/// about those alone. `by_row` holds what each row asked, as places among the
/// reads.
fn apart(
    rows: &[usize],
    by_row: &[Vec<usize>],
    answers: &[LookupAnswer],
) -> Vec<(Vec<usize>, Tables)> {
    let mut places: FxHashMap<&[usize], usize> = FxHashMap::default();
    let mut groups: Vec<(&[usize], Vec<usize>)> = Vec::new();
    for (&row, asked) in rows.iter().zip(by_row) {
        let place = *places.entry(asked).or_insert_with(|| {
            groups.push((asked, Vec::new()));
            groups.len() - 1
        });
        groups[place].1.push(row);
    }
    groups
        .into_iter()
        .map(|(asked, rows)| {
            let theirs = |answer: &&LookupAnswer| answer.reads.iter().any(|r| asked.contains(r));
            (rows, tables_of(answers.iter().filter(theirs)))
        })
        .collect()
}

/// The dataset of `ctx`, its default graph less those of `without`. `None` when that
/// is all of it.
fn others_of<'c>(ctx: &ExecutionContext<'c>, without: &[GraphKey]) -> Option<DataSet<'c>> {
    let dataset = ctx.dataset.filter(|_| !without.is_empty())?;
    Some(dataset.with_default_graphs_where(|graph| {
        let is = |(ledger, g_id): &GraphKey| *ledger == graph.ledger_id && *g_id == graph.g_id;
        !without.iter().any(is)
    }))
}

/// The rows of `window` whose subject `source` supplies what the block reads of.
async fn live_rows(
    ctx: &ExecutionContext<'_>,
    source: &LookupSource,
    attached: &AttachedTo,
    window: &Batch,
) -> Result<Vec<usize>> {
    // What is live is read of one subject, and what comes with its answer.
    let [ask] = &*source.asks else {
        return Err(QueryError::Internal(
            "an attached source is asked about several subjects at once".into(),
        ));
    };
    let snapshot = &attached.graph.snapshot;
    let terms = ctx.term_view();
    let mut subjects: Vec<Option<Arc<str>>> = Vec::with_capacity(window.len());
    let column = match &ask.subject {
        Asked::Iri(iri) => {
            subjects.resize(window.len(), Some(Arc::clone(iri)));
            None
        }
        Asked::Var(var) => Some((*var, window.column(*var))),
    };
    if let Some((var, column)) = column {
        for row in 0..window.len() {
            subjects.push(match column.map(|column| &column[row]) {
                None | Some(Binding::Unbound) if !attached.is_certain => None,
                None | Some(Binding::Unbound) => {
                    let name = ctx.vars.try_name(var).unwrap_or("a variable");
                    return Err(QueryError::InvalidQuery(format!(
                        "<{}> is live: its values come from the graph source '{}', which answers \
                         only about subjects the query has already found, and {name} is unbound on \
                         some row that reads it",
                        attached.reads, source.graph_source_id
                    )));
                }
                Some(Binding::Poisoned) => None,
                Some(bound) => {
                    let bound = crate::group_aggregate::materialize_encoded(bound, terms.as_ref())?;
                    iri_of_binding(&bound, Some(ctx.active_snapshot)).map(Arc::from)
                }
            });
        }
    }
    let mut distinct: FxHashMap<Arc<str>, Option<Sid>> = FxHashMap::default();
    for subject in subjects.iter().flatten() {
        if !distinct.contains_key(subject) {
            distinct.insert(Arc::clone(subject), snapshot.encode_iri(subject));
        }
    }
    let mut nodes: Vec<Sid> = distinct.values().flatten().cloned().collect();
    nodes.sort();
    nodes.dedup();
    // As the policy that hides the stored values reads them: whoever cannot see a
    // class is not shown what it hides either.
    let classes =
        fluree_db_policy::lookup_subject_classes(&nodes, attached.graph.as_graph_db_ref())
            .await
            .map_err(|e| QueryError::Policy(e.to_string()))?;
    let is_live = |subject: &Arc<str>| {
        let held = distinct[subject]
            .as_ref()
            .and_then(|node| classes.get(node));
        held.is_some_and(|held| held.iter().any(|class| attached.live.contains(class)))
    };
    let live: FxHashSet<&Arc<str>> = distinct.keys().filter(|subject| is_live(subject)).collect();
    let rows = subjects.iter().enumerate();
    let rows = rows.filter(|(_, subject)| subject.as_ref().is_some_and(|s| live.contains(s)));
    // A link that did not match leaves its variables unbound.
    let links = attached.uncertain_links().iter();
    let linking: Vec<VarId> = links.flat_map(Pattern::referenced_vars).collect();
    let is_bound = |row: usize, var: VarId| {
        let bound = window.get(row, var);
        bound.is_some_and(|bound| !bound.is_unbound_or_poisoned())
    };
    let rows = rows.filter(|(row, _)| linking.iter().all(|var| is_bound(*row, *var)));
    Ok(rows.map(|(row, _)| row).collect())
}

/// The predicates of `source` that the view policy shows on some subject, or
/// `None` when it hides one the block cannot match without.
async fn viewable(
    scope: &ExecutionContext<'_>,
    source: &LookupSource,
    mapping: &CompiledR2rmlMapping,
) -> Result<Option<FxHashSet<Arc<str>>>> {
    let asks = source.asks.iter();
    let asked = asks.flat_map(|ask| ask.predicates.iter().chain(&ask.nested));
    let mut shown: FxHashSet<Arc<str>> = asked.cloned().collect();
    let verdicts = match R2rmlPolicyGate::build(scope, mapping, &source.graph).await? {
        None => None,
        Some(mut gate) => {
            gate.static_verdicts(scope, mapping, POLICY_SUBJECT_CAP)
                .await?
        }
    };
    if let Some(verdicts) = verdicts {
        // A predicate that several maps supply is hidden when all of them are.
        let mut hidden: FxHashMap<&str, bool> = FxHashMap::default();
        for ((_, predicate), verdict) in &verdicts {
            let denied = *verdict == Verdict::Deny;
            *hidden.entry(predicate).or_insert(true) &= denied;
        }
        shown.retain(|p| hidden.get(&**p) != Some(&true));
        if source
            .required
            .iter()
            .any(|p| hidden.get(&**p) == Some(&true))
        {
            return Ok(None);
        }
    }
    Ok(Some(shown))
}

/// What to ask a source about some rows of a window.
#[derive(Default)]
struct AskedOf {
    reads: Vec<LookupRead>,
    /// For each of the rows, the reads about its subjects, by place.
    by_row: Vec<Vec<usize>>,
}

/// What to ask `source` about these rows of the window.
fn reads_of(
    ctx: &ExecutionContext<'_>,
    source: &LookupSource,
    window: &Batch,
    rows: &[usize],
    viewable: &FxHashSet<Arc<str>>,
) -> Result<AskedOf> {
    let mut reads: Vec<LookupRead> = Vec::new();
    let mut by_row: Vec<Vec<usize>> = vec![Vec::new(); rows.len()];
    let mut places: FxHashMap<Arc<str>, usize> = FxHashMap::default();
    let mut read = |subject: &Arc<str>, predicates: &[Arc<str>], nested: &[Arc<str>]| {
        let place = *places.entry(Arc::clone(subject)).or_insert_with(|| {
            reads.push(LookupRead {
                subject: Arc::clone(subject),
                predicates: Vec::new(),
                nested: Vec::new(),
            });
            reads.len() - 1
        });
        let LookupRead {
            predicates: of_it,
            nested: of_nested,
            ..
        } = &mut reads[place];
        for (all, more) in [(of_it, predicates), (of_nested, nested)] {
            for predicate in more {
                if !all.contains(predicate) {
                    all.push(Arc::clone(predicate));
                }
            }
        }
        place
    };
    let terms = ctx.term_view();
    for ask in &source.asks {
        let shown = |predicates: &[Arc<str>]| -> Vec<Arc<str>> {
            let shown = predicates.iter().filter(|p| viewable.contains(*p));
            shown.cloned().collect()
        };
        let (predicates, nested) = (shown(&ask.predicates), shown(&ask.nested));
        match &ask.subject {
            Asked::Iri(iri) => {
                if !predicates.is_empty() {
                    let place = read(iri, &predicates, &nested);
                    by_row.iter_mut().for_each(|asked| asked.push(place));
                }
            }
            Asked::Var(var) => {
                let column = window.column(*var);
                let mut seen: FxHashMap<Arc<str>, usize> = FxHashMap::default();
                for (&row, asked) in rows.iter().zip(&mut by_row) {
                    let bound = match column.map(|column| &column[row]) {
                        None | Some(Binding::Unbound) => {
                            let name = ctx.vars.try_name(*var).unwrap_or("a variable");
                            return Err(QueryError::InvalidQuery(format!(
                                "graph source '{}' answers only about subjects the query has \
                                 already found, and {name} is unbound on some row that reaches \
                                 the GRAPH block over it",
                                source.graph_source_id
                            )));
                        }
                        // A null of a Cypher OPTIONAL MATCH: no subject.
                        Some(Binding::Poisoned) => continue,
                        Some(bound) => bound,
                    };
                    let bound = crate::group_aggregate::materialize_encoded(bound, terms.as_ref())?;
                    // A literal is no subject either.
                    if let Some(iri) = iri_of_binding(&bound, Some(ctx.active_snapshot)) {
                        if predicates.is_empty() {
                            continue;
                        }
                        let iri: Arc<str> = iri.into();
                        let place = match seen.get(&iri) {
                            Some(place) => *place,
                            None => read(&iri, &predicates, &nested),
                        };
                        seen.insert(iri, place);
                        asked.push(place);
                    }
                }
            }
        }
    }
    for asked in &mut by_row {
        asked.sort_unstable();
        asked.dedup();
    }
    Ok(AskedOf { reads, by_row })
}

#[async_trait]
impl Operator for LookupOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    /// The rows wanted, which bound the subjects worth asking about.
    fn set_row_budget(&mut self, budget: usize) {
        self.row_budget = Some(budget);
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }

    fn children_mut(&mut self) -> Vec<&mut BoxedOperator> {
        vec![&mut self.child]
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut details = serde_json::Map::new();
        let sources = self.block.sources.iter().map(|source| {
            let requests = source.description.requests.iter().map(|request| {
                serde_json::json!({
                    "request": request.request,
                    "subject": request.subject,
                    "check": request.check.as_deref().unwrap_or("any subject; the API decides"),
                })
            });
            let requests: Vec<_> = requests.collect();
            match &source.attached {
                None => serde_json::json!({"graph": &*source.graph, "requests": requests}),
                Some(attached) => serde_json::json!({
                    "attached": &*source.graph_source_id,
                    "live": &*attached.reads,
                    "requests": requests,
                }),
            }
        });
        details.insert("sources".into(), sources.collect());
        let mut needs: Vec<String> = self.block.inputs().map(|var| format!("{var:?}")).collect();
        needs.sort();
        needs.dedup();
        details.insert("needs".into(), needs.into());
        details.insert("optional".into(), self.optional.into());
        details
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if !self.state.can_open() {
            return Err(QueryError::OperatorAlreadyOpened);
        }
        if let Some(budget) = self.row_budget.filter(|_| self.optional) {
            if super::optional_budget_enabled() {
                self.child.set_row_budget(budget);
            }
        }
        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        loop {
            ctx.checkpoint()?;
            if let Some(batch) = self.join.next_ready() {
                return Ok(Some(batch));
            }
            if self.state != OperatorState::Open {
                return Ok(None);
            }
            if let Some(mut running) = self.running.take() {
                if self.pull(ctx, &mut running).await? {
                    self.running = Some(running);
                }
                continue;
            }
            let Some(window) = self.window.take() else {
                if !self.next_window(ctx).await? {
                    self.state = OperatorState::Exhausted;
                }
                continue;
            };
            match self.steps.pop_front() {
                Some(Step::Rest) => self.stored_steps(),
                Some(step) => self.running = Some(self.start(ctx, &window, step).await?),
                None => {
                    self.join.settle(&window, ctx)?;
                    continue;
                }
            }
            self.window = Some(window);
        }
    }

    fn close(&mut self) {
        if let Some(mut running) = self.running.take() {
            running.inner.close();
        }
        self.join.clear();
        self.steps.clear();
        self.window = None;
        self.pending = None;
        self.child.close();
        self.state = OperatorState::Closed;
    }
}
