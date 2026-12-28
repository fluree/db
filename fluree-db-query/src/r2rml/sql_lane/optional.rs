//! `OPTIONAL { GRAPH <sql-source> { … } }` as a left join in the lane.
//!
//! The general `OPTIONAL` plans and runs its body once per outer row, so a
//! block over a SQL source sent one statement per row. [`SqlOptionalOperator`]
//! runs the block as [`SqlBlockSource`] does, a keyed statement per outer
//! batch, and emits an outer row that nothing matched once, with the block's
//! own variables unmatched. Whether the graph is a SQL source is only known at
//! run time; for any other it builds the ordinary `OPTIONAL`. Either waits for
//! the first outer row, so with none the source is never asked anything.
//!
//! Two things differ from the inner join. No `LIMIT` goes into a statement: a
//! match it cut off would read as no match. And rows come out in the order of
//! the outer rows, as the ordinary `OPTIONAL` emits them, so an outer batch's
//! matches are held until its last statement has been read.

use std::collections::VecDeque;
use std::sync::Arc;

use fluree_db_core::{MemoryCharge, StatsView};

use super::{heap_bytes, resolve_block, SqlBlockSource};
use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::ir::{GraphName, Pattern};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::optional::{OptionalBuilder, OptionalOperator, PlanTreeOptionalBuilder};
use crate::planner::either_side_may_bind;
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;

/// Routing stamp site for `MustFire` / `MustNotFire` tests.
pub const SQL_OPTIONAL_PUSHDOWN_SITE: &str = "sql_optional_pushdown";

/// The graph of a group that is one `GRAPH <iri>` block the lane could take
/// ([`super::admits`]), beside nothing but `FILTER`s that read their row alone.
pub(crate) fn single_block(group: &[Pattern]) -> Option<&Arc<str>> {
    let mut graph = None;
    for pattern in group {
        match pattern {
            Pattern::Graph {
                name: name @ GraphName::Iri(iri),
                patterns,
            } if graph.is_none() && super::admits(name, patterns) => graph = Some(iri),
            Pattern::Filter(_) if !pattern.reads_dataset() => {}
            _ => return None,
        }
    }
    graph
}

/// The block an `OPTIONAL { group }` over an outer row of `outer` left joins,
/// with the group's `FILTER`s moved into it.
///
/// A `FILTER` beside the block reads the merged row, and one inside it the
/// block's own. They differ on a variable the outer row can bind and the block
/// can leave unbound, so a `FILTER` reading one keeps the group as written.
pub(crate) fn optional_block(
    group: &[Pattern],
    outer: &[VarId],
) -> Option<(Arc<str>, Vec<Pattern>)> {
    let iri = Arc::clone(single_block(group)?);
    let mut block: Vec<Pattern> = Vec::new();
    let mut filters: Vec<Pattern> = Vec::new();
    for pattern in group {
        match pattern {
            Pattern::Graph { patterns, .. } => block.extend(patterns.iter().cloned()),
            filter => filters.push(filter.clone()),
        }
    }
    let reads: Vec<VarId> = filters.iter().flat_map(Pattern::referenced_vars).collect();
    if either_side_may_bind(&block, &reads, |v| outer.contains(&v)) {
        return None;
    }
    block.append(&mut filters);
    Some((iri, block))
}

pub struct SqlOptionalOperator {
    child: Option<BoxedOperator>,
    graph_iri: Arc<str>,
    block: Vec<Pattern>,
    /// Builds the ordinary `OPTIONAL` when the lane does not take the block.
    ordinary: Option<PlanTreeOptionalBuilder>,
    unmatched: Binding,
    /// Outer variables, then those only the block binds.
    combined_schema: Arc<[VarId]>,
    schema: Arc<[VarId]>,
    downstream: Option<Vec<VarId>>,
    row_budget: Option<usize>,
    state: OperatorState,
    /// From the first outer row on: the left join, or the ordinary
    /// `OPTIONAL`.
    chain: Option<BoxedOperator>,
}

impl SqlOptionalOperator {
    /// `group` is the `OPTIONAL`'s body as written, and `(graph_iri, block)`
    /// what [`optional_block`] read from it.
    pub fn new(
        child: BoxedOperator,
        (graph_iri, block): (Arc<str>, Vec<Pattern>),
        group: Vec<Pattern>,
        stats: Option<Arc<StatsView>>,
        planning: PlanningContext,
        downstream: Option<&[VarId]>,
    ) -> Self {
        let outer: Arc<[VarId]> = Arc::from(child.schema());
        let ordinary = PlanTreeOptionalBuilder::new(Arc::clone(&outer), group, stats, planning);
        let combined_schema: Arc<[VarId]> = outer
            .iter()
            .chain(ordinary.optional_only_vars())
            .copied()
            .collect();
        let schema = crate::operator::compute_trimmed_vars(&combined_schema, downstream)
            .unwrap_or_else(|| Arc::clone(&combined_schema));
        Self {
            child: Some(child),
            graph_iri,
            block,
            unmatched: ordinary.unmatched_optional().binding(),
            ordinary: Some(ordinary),
            combined_schema,
            schema,
            downstream: downstream.map(<[VarId]>::to_vec),
            row_budget: None,
            state: OperatorState::Created,
            chain: None,
        }
    }
}

#[async_trait::async_trait]
impl Operator for SqlOptionalOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    /// At least one row per outer row, the estimate the ordinary `OPTIONAL`
    /// gives.
    fn estimated_rows(&self) -> Option<usize> {
        self.child.as_ref()?.estimated_rows()
    }

    /// Every outer row comes out at least once, so the budget bounds the outer
    /// side, as the ordinary `OPTIONAL` has it.
    fn set_row_budget(&mut self, budget: usize) {
        self.row_budget = Some(budget);
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        self.chain
            .iter()
            .chain(&self.child)
            .map(|c| crate::plan_node::PlanChild::child(c.as_ref()))
            .collect()
    }

    fn children_mut(&mut self) -> Vec<&mut BoxedOperator> {
        self.chain.iter_mut().chain(&mut self.child).collect()
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("graph".into(), self.graph_iri.to_string().into());
        m.insert("lane".into(), SQL_OPTIONAL_PUSHDOWN_SITE.into());
        m.insert(
            "note".into(),
            "resolved at the first outer row: runs the OPTIONAL per outer row unless the source is SQL and the block lowers".into(),
        );
        m
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let Some(child) = self.child.as_mut().filter(|_| self.state.can_open()) else {
            return Err(QueryError::OperatorAlreadyOpened);
        };
        if let Some(budget) = self.row_budget {
            if crate::r2rml::optional_budget_enabled() {
                child.set_row_budget(budget);
            }
        }
        child.open(ctx).await?;
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }
        if self.chain.is_none() && !self.start(ctx).await? {
            self.state = OperatorState::Exhausted;
            return Ok(None);
        }
        match &mut self.chain {
            Some(chain) => chain.next_batch(ctx).await,
            None => Ok(None),
        }
    }

    fn close(&mut self) {
        for op in self.children_mut() {
            op.close();
        }
        self.state = OperatorState::Closed;
    }
}

impl SqlOptionalOperator {
    /// Read the first outer rows and build what answers them. `false` when
    /// there are none.
    async fn start(&mut self, ctx: &ExecutionContext<'_>) -> Result<bool> {
        let (Some(mut child), Some(ordinary)) = (self.child.take(), self.ordinary.take()) else {
            return Ok(false);
        };
        let first = loop {
            match child.next_batch(ctx).await? {
                Some(batch) if batch.is_empty() => ctx.checkpoint()?,
                Some(batch) => break batch,
                None => {
                    self.child = Some(child);
                    return Ok(false);
                }
            }
        };
        let child = Box::new(Resumed {
            first: Some(first),
            rest: child,
        });
        let outer: Arc<[VarId]> = Arc::from(child.schema());
        let resolved = resolve_block(ctx, &self.graph_iri, &self.block, &outer, None).await?;
        let outcome = match &resolved {
            Some(_) => FastPathOutcome::Proceed,
            None => FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
        };
        stamp_fast_path(SQL_OPTIONAL_PUSHDOWN_SITE, outcome);
        let mut chain: BoxedOperator = match resolved {
            Some(resolved) => {
                let mut source = SqlBlockSource::new(
                    child,
                    Arc::clone(&self.graph_iri),
                    Arc::clone(&self.combined_schema),
                    resolved,
                    None,
                    None,
                );
                source.outer_goal = self.row_budget;
                source.left = Some(LeftJoin::new(
                    outer.len(),
                    &self.combined_schema,
                    Arc::clone(&self.schema),
                    self.unmatched.clone(),
                ));
                Box::new(source)
            }
            None => {
                let mut op = OptionalOperator::with_builder(child, outer, Box::new(ordinary))
                    .with_out_schema(self.downstream.as_deref());
                if let Some(budget) = self.row_budget {
                    op.set_row_budget(budget);
                }
                Box::new(op)
            }
        };
        chain.open(ctx).await?;
        self.chain = Some(chain);
        Ok(true)
    }
}

/// An open operator whose first batch has been read already.
struct Resumed {
    first: Option<Batch>,
    rest: BoxedOperator,
}

#[async_trait::async_trait]
impl Operator for Resumed {
    fn schema(&self) -> &[VarId] {
        self.rest.schema()
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.rest.as_ref())]
    }

    fn children_mut(&mut self) -> Vec<&mut BoxedOperator> {
        vec![&mut self.rest]
    }

    async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        match self.first.take() {
            Some(batch) => Ok(Some(batch)),
            None => self.rest.next_batch(ctx).await,
        }
    }

    fn close(&mut self) {
        self.first = None;
        self.rest.close();
    }

    fn estimated_rows(&self) -> Option<usize> {
        self.rest.estimated_rows()
    }
}

/// A joined row that passed the block's filters.
struct Match {
    child_row: usize,
    /// Its batch in [`LeftJoin::runs`], and its row there.
    run: usize,
    row: usize,
}

/// What turns [`SqlBlockSource`]'s join into a left join: the matches of the
/// outer batch in flight, and the rows made of them once it is settled.
pub(in crate::r2rml) struct LeftJoin {
    /// How many leading columns of a joined row are the outer row's.
    outer_cols: usize,
    /// The output columns, by their place in a joined row.
    out_cols: Vec<usize>,
    out_schema: Arc<[VarId]>,
    unmatched: Binding,
    keep_unmatched: bool,
    matches: Vec<Match>,
    /// The columns of the batches the matches came in.
    runs: Vec<Vec<Vec<Binding>>>,
    ready: VecDeque<Batch>,
    /// The runs' charge on the query's memory budget. Their rows move into
    /// `ready`, so it is held until that has drained.
    charge: Option<MemoryCharge>,
}

impl LeftJoin {
    pub(in crate::r2rml) fn new(
        outer_cols: usize,
        joined_schema: &[VarId],
        out_schema: Arc<[VarId]>,
        unmatched: Binding,
    ) -> Self {
        let out_cols = joined_schema
            .iter()
            .enumerate()
            .filter(|(_, v)| out_schema.contains(v))
            .map(|(col, _)| col)
            .collect();
        Self {
            outer_cols,
            out_cols,
            out_schema,
            unmatched,
            keep_unmatched: true,
            matches: Vec::new(),
            runs: Vec::new(),
            ready: VecDeque::new(),
            charge: None,
        }
    }

    /// Whether an outer row that nothing matched comes out. Without, this is an
    /// inner join that keeps the outer order.
    pub(in crate::r2rml) fn keep_unmatched(&mut self, keep: bool) {
        self.keep_unmatched = keep;
    }

    /// Drop everything held.
    pub(in crate::r2rml) fn clear(&mut self) {
        self.matches.clear();
        self.runs.clear();
        self.ready.clear();
        self.charge = None;
    }

    /// The next batch of a settled outer batch.
    pub(in crate::r2rml) fn next_ready(&mut self) -> Option<Batch> {
        let batch = self.ready.pop_front();
        if batch.is_none() && self.runs.is_empty() {
            self.charge = None;
        }
        batch
    }

    /// Joined rows that passed the filters, with the outer row each extends.
    pub(in crate::r2rml) fn add(
        &mut self,
        batch: Batch,
        child_rows: impl Iterator<Item = usize>,
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        let run = self.runs.len();
        self.matches
            .extend(child_rows.enumerate().map(|(row, child_row)| Match {
                child_row,
                run,
                row,
            }));
        let (_, columns, len) = batch.into_parts();
        let bytes = columns
            .iter()
            .flatten()
            .map(|b| std::mem::size_of::<Binding>() + heap_bytes(b))
            .sum::<usize>()
            + len * std::mem::size_of::<Match>();
        self.runs.push(columns);
        let charge = self.charge.get_or_insert_with(|| ctx.memory_charge());
        ctx.charge(charge, bytes)
    }

    /// Emit `child`'s rows in order: each with its matches, or once unmatched.
    pub(in crate::r2rml) fn settle(
        &mut self,
        child: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        let mut runs = std::mem::take(&mut self.runs);
        let mut matches = std::mem::take(&mut self.matches);
        // Statements answer in an order of their own. Stable, so one outer
        // row's matches stay in it.
        matches.sort_by_key(|m| m.child_row);
        let mut matches = matches.into_iter().peekable();
        let mut columns: Vec<Vec<Binding>> = vec![Vec::new(); self.out_cols.len()];
        let mut len = 0;
        for row in 0..child.len() {
            let mut current = matches.next_if(|m| m.child_row == row);
            if current.is_none() && !self.keep_unmatched {
                continue;
            }
            loop {
                for (&col, out) in self.out_cols.iter().zip(&mut columns) {
                    let from_block = current
                        .as_ref()
                        .map(|m| std::mem::replace(&mut runs[m.run][col][m.row], Binding::Unbound));
                    out.push(if col >= self.outer_cols {
                        from_block.unwrap_or_else(|| self.unmatched.clone())
                    } else {
                        // The outer row's own value stands, in the form it
                        // came in; one it leaves unbound takes the block's.
                        match (child.get_by_col(row, col), from_block) {
                            (Binding::Unbound, Some(b)) if !b.is_unbound_or_poisoned() => b,
                            (own, _) => own.clone(),
                        }
                    });
                }
                len += 1;
                if len == ctx.batch_size {
                    self.push_ready(&mut columns, &mut len)?;
                    ctx.checkpoint()?;
                }
                current = matches.next_if(|m| m.child_row == row);
                if current.is_none() {
                    break;
                }
            }
        }
        if len > 0 {
            self.push_ready(&mut columns, &mut len)?;
        }
        Ok(())
    }

    fn push_ready(&mut self, columns: &mut Vec<Vec<Binding>>, len: &mut usize) -> Result<()> {
        let full = std::mem::replace(columns, vec![Vec::new(); self.out_cols.len()]);
        self.ready.push_back(
            Batch::from_parts(Arc::clone(&self.out_schema), full, std::mem::take(len))
                .map_err(|e| QueryError::Internal(e.to_string()))?,
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::ir::{Expression, Function};
    use crate::seed::SeedOperator;
    use fluree_db_core::{FlakeValue, Sid};

    const C: VarId = VarId(0);
    const N: VarId = VarId(1);
    const K: VarId = VarId(2);

    fn triple(s: VarId, p: &str, o: VarId) -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Sid(Sid::new(100, p)),
            Term::Var(o),
        ))
    }

    fn block(patterns: Vec<Pattern>) -> Pattern {
        Pattern::Graph {
            name: GraphName::Iri(Arc::from("shop:main")),
            patterns,
        }
    }

    fn filter_on(v: VarId) -> Pattern {
        Pattern::Filter(Expression::Call {
            func: Function::Eq,
            args: vec![
                Expression::Var(v),
                Expression::Const(FlakeValue::String("x".into())),
            ],
        })
    }

    /// `?c name ?n OPTIONAL { ?c country ?k }`: the block binds `?k` on some
    /// rows only.
    fn named_with_country() -> Pattern {
        block(vec![
            triple(C, "name", N),
            Pattern::Optional(vec![triple(C, "country", K)]),
        ])
    }

    #[test]
    fn filters_beside_the_block_move_into_it() {
        let (iri, patterns) =
            optional_block(&[filter_on(N), named_with_country()], &[C]).expect("one block");
        assert_eq!(&*iri, "shop:main");
        assert_eq!(patterns.len(), 3);
        assert!(matches!(patterns[2], Pattern::Filter(_)));
    }

    /// Beside the block the filter reads the outer `?k` where the block left it
    /// unbound; inside, it would read it unbound.
    #[test]
    fn a_filter_on_a_variable_either_side_may_bind_keeps_the_group() {
        let group = [named_with_country(), filter_on(K)];
        assert!(optional_block(&group, &[C, K]).is_none());
        assert!(optional_block(&group, &[C]).is_some());
        // The block binds `?n` on every row, so both read the one value.
        assert!(optional_block(&[named_with_country(), filter_on(N)], &[C, N]).is_some());
    }

    /// The operator stands for any named graph until it runs, so what it leaves
    /// out of a plan is lost to ordinary ones too.
    #[test]
    fn the_outer_sides_row_estimate_is_reported() {
        let group = vec![named_with_country()];
        let seed = SeedOperator::from_row(Arc::from([C]), vec![Binding::Unbound]);
        let op = SqlOptionalOperator::new(
            Box::new(seed),
            optional_block(&group, &[C]).expect("one block"),
            group,
            None,
            PlanningContext::current(),
            None,
        );
        assert_eq!(op.estimated_rows(), Some(1));
    }

    #[test]
    fn only_one_block_and_filters_qualify() {
        let one = || block(vec![triple(C, "name", N)]);
        assert!(single_block(&[one()]).is_some());
        assert!(single_block(&[]).is_none());
        assert!(single_block(&[filter_on(N)]).is_none());
        assert!(single_block(&[one(), one()]).is_none());
        assert!(single_block(&[one(), triple(C, "tier", K)]).is_none());
        assert!(single_block(&[one(), Pattern::Optional(vec![triple(C, "tier", K)])]).is_none());
    }
}
