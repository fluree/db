//! EXISTS and NOT EXISTS operators - subquery existence filters
//!
//! Implements SPARQL EXISTS/NOT EXISTS semantics:
//! - For each input row, execute the EXISTS patterns seeded with current row bindings
//! - EXISTS: keep rows where at least one match is found
//! - NOT EXISTS: keep rows where no match is found
//!
//! Key semantics:
//! - EXISTS/NOT EXISTS executes with **current bindings** (outer scope available/correlated)
//! - Only checks existence (any result = true)
//! - Does NOT add new variables to output solution
//! - Short-circuits on first match for efficiency

use crate::binding::Batch;
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::execute::build_where_operators_seeded;
use crate::ir::pattern::OrderRole;
use crate::ir::Pattern;
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::planner::{must_bind_vars, BindTargets};
use crate::seed::{EmptyOperator, SeedOperator};
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_core::StatsView;
use std::collections::HashSet;
use std::sync::Arc;

/// EXISTS operator - keeps rows where subquery has at least one match
///
/// For each input row, executes the EXISTS patterns seeded with that row's bindings.
/// If any result is produced, the input row is kept; otherwise it's filtered out.
///
/// For NOT EXISTS, the `negated` field is true and the logic is inverted.
pub struct ExistsOperator {
    /// Child operator providing input solutions
    child: BoxedOperator,
    /// EXISTS/NOT EXISTS patterns to execute
    exists_patterns: Vec<Pattern>,
    /// If true, this is NOT EXISTS (invert the check)
    negated: bool,
    /// Output schema (same as child - EXISTS doesn't add variables)
    schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// True if the exists subquery is uncorrelated (shares no vars with input schema)
    uncorrelated: bool,
    /// Cached existence result for uncorrelated EXISTS/NOT EXISTS (computed once in open)
    uncorrelated_has_match: Option<bool>,
    /// Optional stats for nested query optimization (Arc for cheap cloning in nested operators)
    stats: Option<Arc<StatsView>>,
    /// Planning context captured at planner-time. Used for the EXISTS subplan.
    planning: PlanningContext,
}

impl ExistsOperator {
    /// Create a new EXISTS operator
    ///
    /// # Arguments
    ///
    /// * `child` - Input solutions operator
    /// * `exists_patterns` - Patterns to execute for existence check
    /// * `negated` - If true, this is NOT EXISTS (keep rows where NO match found)
    /// * `stats` - Optional stats for nested query optimization (Arc for cheap cloning)
    pub fn new(
        child: BoxedOperator,
        exists_patterns: Vec<Pattern>,
        negated: bool,
        stats: Option<Arc<StatsView>>,
        planning: PlanningContext,
    ) -> Self {
        let schema: Arc<[VarId]> = Arc::from(child.schema().to_vec().into_boxed_slice());

        // Detect correlation: if no vars in patterns intersect the input schema,
        // EXISTS/NOT EXISTS reduces to a global boolean (evaluate once).
        let input_vars: HashSet<VarId> = schema.iter().copied().collect();
        let pattern_vars: HashSet<VarId> = exists_patterns
            .iter()
            .flat_map(super::ir::Pattern::referenced_vars)
            .collect();
        let uncorrelated = pattern_vars.is_disjoint(&input_vars);

        Self {
            child,
            exists_patterns,
            negated,
            schema,
            state: OperatorState::Created,
            uncorrelated,
            uncorrelated_has_match: None,
            stats,
            planning,
        }
    }

    /// Create a NOT EXISTS operator (convenience constructor)
    pub fn not_exists(
        child: BoxedOperator,
        patterns: Vec<Pattern>,
        stats: Option<Arc<StatsView>>,
        planning: PlanningContext,
    ) -> Self {
        Self::new(child, patterns, true, stats, planning)
    }

    /// Check if the EXISTS subquery produces any results for a given input row
    async fn has_match(
        &self,
        ctx: &ExecutionContext<'_>,
        input_batch: &Batch,
        row_idx: usize,
    ) -> Result<bool> {
        if self.uncorrelated {
            // Safe because we fill this in open() before next_batch can be called.
            return Ok(self.uncorrelated_has_match.unwrap_or(false));
        }

        // Seed with current row bindings (correlated subquery)
        let seed = SeedOperator::from_batch_row(input_batch, row_idx);
        any_solution(
            Box::new(seed),
            &self.exists_patterns,
            0,
            self.stats.clone(),
            &self.planning,
            ctx,
        )
        .await
    }
}

/// True if `patterns`, run over `seed`, produce at least one solution. Stops
/// at the first non-empty batch.
pub(crate) async fn any_solution(
    seed: BoxedOperator,
    patterns: &[Pattern],
    slot: u32,
    stats: Option<Arc<StatsView>>,
    planning: &PlanningContext,
    ctx: &ExecutionContext<'_>,
) -> Result<bool> {
    let mut op = crate::analyze::adopt(
        build_where_operators_seeded(Some(seed), patterns, stats, None, planning)?,
        slot,
    );
    op.open(ctx).await?;
    let found = loop {
        match op.next_batch(ctx).await? {
            Some(batch) if !batch.is_empty() => break true,
            Some(_) => continue,
            None => break false,
        }
    };
    op.close();
    Ok(found)
}

/// Variables that a solution of `pattern` always has a value for.
fn always_bound(pattern: &Pattern) -> HashSet<VarId> {
    must_bind_vars(pattern, BindTargets::MayBeUnbound)
}

/// The body of an EXISTS without the OPTIONALs that decide nothing. A left join keeps
/// every row it is given, so one that binds only what nothing else in the body reads
/// has no say in whether there is a solution.
pub(crate) fn deciding_patterns(body: &[Pattern]) -> Vec<Pattern> {
    deciding_in_group(body, &HashSet::new())
}

/// [`deciding_patterns`] of one group, `around` being the variables read around it.
fn deciding_in_group(group: &[Pattern], around: &HashSet<VarId>) -> Vec<Pattern> {
    // From the last on: with one gone, one before it can be next.
    let mut kept: Vec<Pattern> = Vec::with_capacity(group.len());
    for (at, pattern) in group.iter().enumerate().rev() {
        let (before, after) = (&group[..at], &group[at + 1..]);
        let read_with = |others: &mut dyn Iterator<Item = &Pattern>| {
            let read = others.flat_map(Pattern::referenced_vars);
            read.chain(around.iter().copied()).collect::<HashSet<_>>()
        };
        kept.push(match pattern {
            Pattern::Optional(_) => {
                // A join or a left join written before it does not see what it binds. The
                // others may: a FILTER is of the whole group, and a BIND waits for its input.
                let waits = |p: &&Pattern| match p {
                    Pattern::Bind { .. } | Pattern::Unwind { .. } => true,
                    p => !matches!(p.order_role(), OrderRole::Join | OrderRole::LeftJoin),
                };
                let read = read_with(&mut before.iter().filter(waits).chain(&kept));
                let bound: HashSet<VarId> = before.iter().flat_map(always_bound).collect();
                let binds = pattern.produced_vars().into_iter();
                if !binds
                    .filter(|v| !bound.contains(v))
                    .any(|v| read.contains(&v))
                {
                    continue;
                }
                pattern.clone()
            }
            Pattern::Union(branches) => {
                let read = read_with(&mut before.iter().chain(after));
                let branches = branches.iter().map(|b| deciding_in_group(b, &read));
                Pattern::Union(branches.collect())
            }
            Pattern::Graph { name, patterns } => {
                let read = read_with(&mut before.iter().chain(after));
                Pattern::Graph {
                    name: name.clone(),
                    patterns: deciding_in_group(patterns, &read),
                }
            }
            other => other.clone(),
        });
    }
    kept.reverse();
    kept
}

/// Whether the body of an EXISTS, run once by itself, has for each outer row the
/// solutions that it has when run from that row: those that agree with it, where a
/// variable that a solution leaves unbound agrees with any value.
///
/// A join does not mind when it learns the row's values. An OPTIONAL, a MINUS and an
/// expression do: one that reads a variable of the row (`outer`) decides otherwise with
/// its value than without, so the body must have bound it by then.
pub(crate) fn runs_alone(body: &[Pattern], outer: &HashSet<VarId>) -> bool {
    group_runs_alone(body, outer, &HashSet::new())
}

/// [`runs_alone`] for one group, `bound` being the variables bound where it starts.
fn group_runs_alone(group: &[Pattern], outer: &HashSet<VarId>, bound: &HashSet<VarId>) -> bool {
    let mut before = bound.clone();
    let mut in_group = bound.clone();
    in_group.extend(group.iter().flat_map(always_bound));
    let has = |bound: &HashSet<VarId>, read: Vec<VarId>| {
        let mut of_row = read.iter().filter(|v| outer.contains(v));
        of_row.all(|v| bound.contains(v))
    };
    for pattern in group {
        let is_same = match pattern {
            Pattern::Optional(_) | Pattern::Minus(_) => has(&before, pattern.referenced_vars()),
            // Of the whole group, wherever it is written.
            Pattern::Filter(_) | Pattern::Exists(_) | Pattern::NotExists(_) => {
                has(&in_group, pattern.referenced_vars())
            }
            // Waits for what the group binds.
            Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
                has(&in_group, expr.referenced_vars())
            }
            Pattern::Union(branches) => branches
                .iter()
                .all(|branch| group_runs_alone(branch, outer, &before)),
            Pattern::Graph { patterns, .. } | Pattern::DefaultGraphSource { patterns } => {
                group_runs_alone(patterns, outer, &before)
            }
            Pattern::Service(service) => group_runs_alone(&service.patterns, outer, &before),
            Pattern::EdgeAnnotation { edge, body, .. } => {
                let mut bound = before.clone();
                bound.extend(edge.produced_vars());
                group_runs_alone(body, outer, &bound)
            }
            // A scope of its own, joined by what it selects. A variable that it selects
            // and reads but does not bind is given to it.
            Pattern::Subquery(sub) => {
                let binds = crate::ir::pattern::produced_vars_of(&sub.patterns);
                let read: HashSet<VarId> = sub
                    .patterns
                    .iter()
                    .flat_map(Pattern::referenced_vars)
                    .collect();
                let given = sub.select.iter().copied();
                let given = given.filter(|v| read.contains(v) && !binds.contains(v));
                has(&before, given.collect())
            }
            Pattern::Triple(_)
            | Pattern::ListView(_)
            | Pattern::Values { .. }
            | Pattern::PropertyPath(_)
            | Pattern::ShortestPath(_)
            | Pattern::TermComponents(_)
            | Pattern::IndexSearch(_)
            | Pattern::VectorSearch(_)
            | Pattern::GeoSearch(_)
            | Pattern::S2Search(_)
            | Pattern::R2rml(_)
            | Pattern::Lookup(_) => true,
        };
        if !is_same {
            return false;
        }
        before.extend(always_bound(pattern));
    }
    true
}

#[async_trait]
impl Operator for ExistsOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if self.uncorrelated {
            // Evaluate once with an empty seed (fresh scope).
            #[allow(clippy::box_default)]
            let seed: BoxedOperator = Box::new(EmptyOperator::new());
            let has_result = any_solution(
                seed,
                &self.exists_patterns,
                0,
                self.stats.clone(),
                &self.planning,
                ctx,
            )
            .await?;
            self.uncorrelated_has_match = Some(has_result);
        }

        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        loop {
            // Get next batch from child
            let input_batch = match self.child.next_batch(ctx).await? {
                Some(b) if !b.is_empty() => b,
                Some(_) => continue, // Skip empty batches
                None => {
                    self.state = OperatorState::Exhausted;
                    return Ok(None);
                }
            };

            // For each input row, check if it should be kept
            let mut keep_rows: Vec<bool> = Vec::with_capacity(input_batch.len());

            for row_idx in 0..input_batch.len() {
                let has_match = self.has_match(ctx, &input_batch, row_idx).await?;

                // EXISTS: keep if match found
                // NOT EXISTS: keep if NO match found
                let keep = if self.negated { !has_match } else { has_match };
                keep_rows.push(keep);
            }

            if let Some(kept) = input_batch.filter_rows(&keep_rows) {
                return Ok(Some(kept));
            }
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Could be 0 to child rows, return child estimate as upper bound
        self.child.estimated_rows()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::ir::{Expression, Function, GraphName};
    use fluree_db_core::Sid;

    const A: VarId = VarId(0);
    const B: VarId = VarId(1);
    /// Of the outer rows.
    const F: VarId = VarId(2);
    const G: VarId = VarId(3);

    fn triple(s: VarId, o: VarId) -> Pattern {
        let p = Ref::Sid(Sid::new(100, "p"));
        Pattern::Triple(TriplePattern::new(Ref::Var(s), p, Term::Var(o)))
    }

    fn reads(var: VarId) -> Pattern {
        Pattern::Filter(Expression::call(
            Function::Bound,
            vec![Expression::Var(var)],
        ))
    }

    fn binds(var: VarId, from: VarId) -> Pattern {
        let expr = Expression::Var(from);
        Pattern::Bind { var, expr }
    }

    /// Only an OPTIONAL that something else in the body depends on stays.
    #[test]
    fn an_optional_that_decides_nothing_is_left_out() {
        let optional = |patterns| Pattern::Optional(patterns);
        let graph = |patterns| Pattern::Graph {
            name: GraphName::Iri("urn:g".into()),
            patterns,
        };
        for (body, optionals) in [
            (vec![triple(F, A), optional(vec![triple(A, B)])], 0),
            (vec![optional(vec![triple(F, A)])], 0),
            // The second reads the first, and nothing reads the second.
            (
                vec![optional(vec![triple(F, A)]), optional(vec![triple(A, B)])],
                0,
            ),
            // Bound without it.
            (
                vec![triple(F, A), optional(vec![triple(F, A)]), reads(A)],
                0,
            ),
            (vec![optional(vec![triple(F, A)]), triple(A, B)], 1),
            (vec![optional(vec![triple(F, A)]), reads(A)], 1),
            // Written before it, and evaluated after.
            (vec![reads(A), optional(vec![triple(F, A)])], 1),
            (vec![binds(B, A), optional(vec![triple(F, A)])], 1),
            (
                vec![graph(vec![triple(F, A), optional(vec![triple(A, B)])])],
                0,
            ),
            (
                vec![
                    graph(vec![triple(F, A), optional(vec![triple(A, B)])]),
                    reads(B),
                ],
                1,
            ),
            (
                vec![Pattern::Union(vec![
                    vec![triple(F, A), optional(vec![triple(A, B)])],
                    vec![triple(F, B)],
                ])],
                0,
            ),
        ] {
            let kept = deciding_patterns(&body);
            let mut count = 0;
            crate::ir::walk::for_each_pattern_in(&kept, &mut |p| {
                count += usize::from(matches!(p, Pattern::Optional(_)));
            });
            assert_eq!(count, optionals, "{body:?}");
        }
    }

    /// A body stays on the single build unless it needs a value that only the row has:
    /// running it from every row is much slower.
    #[test]
    fn a_body_runs_alone_unless_it_needs_the_rows_values() {
        let outer = HashSet::from([F, G]);
        let optional = |patterns| Pattern::Optional(patterns);
        let union = |one, other| Pattern::Union(vec![one, other]);
        for (body, alone) in [
            (vec![triple(F, A), triple(A, G)], true),
            (
                vec![triple(F, A), optional(vec![triple(A, B)]), reads(B)],
                true,
            ),
            (
                vec![triple(F, A), optional(vec![triple(F, B)]), reads(B)],
                true,
            ),
            (vec![triple(F, A), Pattern::Minus(vec![triple(F, B)])], true),
            (vec![reads(F), triple(F, A)], true),
            (vec![binds(B, F), triple(F, A)], true),
            // Each branch binds what it reads.
            (
                vec![union(vec![triple(F, A), reads(F)], vec![triple(G, A)])],
                true,
            ),
            (
                vec![triple(F, A), optional(vec![triple(A, G)]), reads(A)],
                false,
            ),
            (vec![optional(vec![triple(F, B)]), triple(F, A)], false),
            (
                vec![Pattern::Minus(vec![triple(F, B)]), triple(F, A)],
                false,
            ),
            (
                vec![union(vec![triple(F, A)], vec![triple(G, A)]), reads(F)],
                false,
            ),
            (
                vec![union(vec![triple(A, B), reads(F)], vec![triple(F, A)])],
                false,
            ),
            (
                vec![triple(A, B), Pattern::NotExists(vec![triple(A, F)])],
                false,
            ),
            // A BIND whose expression fails binds nothing.
            (vec![triple(F, A), binds(G, A), reads(G)], false),
        ] {
            assert_eq!(runs_alone(&body, &outer), alone, "{body:?}");
        }
    }

    #[test]
    fn test_exists_schema_preserved() {
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        let child: BoxedOperator = Box::new(TestEmptyWithSchema {
            schema: child_schema.clone(),
        });

        let op = ExistsOperator::new(
            child,
            vec![],
            false,
            None,
            crate::temporal_mode::PlanningContext::current(),
        );

        // Output schema should match child schema (EXISTS doesn't add vars)
        assert_eq!(op.schema(), &*child_schema);
    }

    #[test]
    fn test_not_exists_constructor() {
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let child: BoxedOperator = Box::new(TestEmptyWithSchema {
            schema: child_schema,
        });

        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(1)),
        ))];

        let op = ExistsOperator::not_exists(
            child,
            patterns,
            None,
            crate::temporal_mode::PlanningContext::current(),
        );

        assert!(op.negated);
    }

    // Helper struct for testing
    struct TestEmptyWithSchema {
        schema: Arc<[VarId]>,
    }

    #[async_trait]
    impl Operator for TestEmptyWithSchema {
        fn schema(&self) -> &[VarId] {
            &self.schema
        }

        async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
            Ok(())
        }

        async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
            Ok(None)
        }

        fn close(&mut self) {}
    }
}
