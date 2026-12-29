//! GROUP BY and aggregates over one SQL block, as one grouped statement.
//!
//! The block's rows are exactly the SPARQL solutions (the join layer's
//! contract) where its maps prove no row repeats a solution; elsewhere the
//! statement groups the block's distinct solutions instead, a `SELECT
//! DISTINCT` derived table ([`over_distinct_solutions`]). Grouping them in
//! the database is then exact wherever SQL and SPARQL agree on the
//! aggregate; where they differ the plan is patched:
//! `AVG` is pushed as `SUM` + `COUNT` and divided in the engine (databases
//! round a decimal average to the input scale), an empty `SUM` comes back
//! `NULL` and is reported as `0`, and string keys or `MIN`/`MAX` are pushed
//! only when the dialect compares bytes. A `HAVING` comparing `COUNT`,
//! `SUM`, `MIN` or `MAX` outputs with constants goes with the statement;
//! the engine's own HAVING, ORDER BY and LIMIT operators stay above, and a
//! top-k is offered to the statement when no HAVING left in the engine
//! could drop rows afterwards.

use std::collections::HashMap;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use fluree_db_core::{FlakeValue, Sid};
use fluree_db_r2rml::mapping::ObjectMap;
use fluree_db_tabular::plan::{
    CmpOp, ColRef, OrderKey, OutputCol, OutputExpr, Pred, RelNode, RelPlan,
};
use fluree_db_tabular::{Column, ColumnBatch, FieldType};
use fluree_vocab::xsd;
use num_bigint::BigInt;

use super::lower::{source_of_tm, AccessInfo, KeyShape, Lowered, RdfClass, TermSource};
use super::terms::Materializer;
use super::{resolve_block, Resolved};
use crate::aggregate::NumericAcc;
use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::ir::grouping::{AggregateFn, InputSemantics};
use crate::ir::{Expression, GraphName, Pattern, Query};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::sort::SortSpec;
use crate::var_registry::VarId;

/// Routing stamp site for `MustFire` / `MustNotFire` tests.
pub const SQL_AGGREGATE_PUSHDOWN_SITE: &str = "sql_aggregate_pushdown";

/// A grouped query over one `GRAPH <iri>` block, admitted at plan time.
pub struct SqlAggregatePlan {
    graph_iri: Arc<str>,
    inner_patterns: Vec<Pattern>,
    group_by: Vec<VarId>,
    aggregates: Vec<(VarId, AggregateFn)>,
    having: Option<Expression>,
    /// The complete ORDER BY and k when a LIMIT above may be pushed (only
    /// with the HAVING, if any).
    topk: Option<(Vec<SortSpec>, usize)>,
}

/// Structural admission: the fused aggregate's shape (a sole `GRAPH <iri>`
/// block, keys + aggregates projected) over a block the lane could lower.
/// Whether the source is SQL and the mapping admits it is decided at open.
pub fn detect_sql_block_aggregate(query: &Query) -> Option<SqlAggregatePlan> {
    if !super::sql_pushdown_lane_enabled()
        || crate::execute::operator_tree::fast_paths_disabled()
        || !query.order_binds.is_empty()
        || query.post_values.is_some()
    {
        return None;
    }
    let grouping = query.grouping.as_ref()?;
    let group_by: Vec<VarId> = grouping.group_by_vars().collect();
    // Per-group binds run after grouping, with or without an aggregation
    // stage (a dedup-only GROUP BY can carry them); none are pushed down.
    if grouping.binds().next().is_some() {
        return None;
    }
    let aggregates: Vec<(VarId, AggregateFn)> = grouping
        .aggregates()
        .map(|s| (s.output_var, s.function.clone()))
        .collect();
    if !aggregates.iter().all(|(_, f)| {
        matches!(
            f,
            AggregateFn::CountAll
                | AggregateFn::Count(_)
                | AggregateFn::CountDistinct(_)
                | AggregateFn::Sum(..)
                | AggregateFn::Avg(..)
                | AggregateFn::Min(_)
                | AggregateFn::Max(_)
        )
    }) {
        return None;
    }
    let [Pattern::Graph {
        name: GraphName::Iri(iri),
        patterns,
    }] = query.patterns.as_slice()
    else {
        return None;
    };
    if !super::lower::block_is_admissible(patterns) {
        return None;
    }
    let outs: Vec<VarId> = group_by
        .iter()
        .copied()
        .chain(aggregates.iter().map(|(v, _)| *v))
        .collect();
    // An aggregate a HAVING lifted out is an output the projection drops.
    // Nothing applies a DISTINCT over that narrower projection (the fast
    // path returns before the generic tail's Project + Distinct), so one
    // stays with the generic lane; over every output it is a no-op, the
    // groups being distinct on their keys already.
    if let Some(projected) = query.output.projected_vars() {
        if projected.iter().any(|v| !outs.contains(v)) {
            return None;
        }
        if query.output.is_distinct() && projected.len() != outs.len() {
            return None;
        }
    }
    if query.ordering.iter().any(|s| !outs.contains(&s.var)) {
        return None;
    }
    let topk = match query.limit {
        Some(limit) if !query.ordering.is_empty() => Some((
            query.ordering.clone(),
            limit.saturating_add(query.offset.unwrap_or(0)),
        )),
        _ => None,
    };
    Some(SqlAggregatePlan {
        graph_iri: Arc::clone(iri),
        inner_patterns: patterns.clone(),
        group_by,
        aggregates,
        having: grouping.having().cloned(),
        topk,
    })
}

/// How one output of the grouped statement becomes a binding.
pub(super) enum Decode {
    /// A key or a `MIN`/`MAX`: the `idx`-th term the materializer builds.
    Term { idx: usize },
    /// `COUNT`: the named integer output.
    Count { name: String },
    /// `SUM` / `AVG`: the named sum and count outputs, typed by `rr:datatype`.
    Numeric {
        sum: String,
        count: String,
        kind: NumKind,
        avg: bool,
    },
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum NumKind {
    Integer,
    Decimal,
    Double,
}

struct AggLowered {
    plan: RelPlan,
    materializer: Materializer,
    /// Aligned with the operator's schema (keys, then aggregate outputs).
    decodes: Vec<Decode>,
}

/// A grouped plan over a lowered block: keys, aggregate outputs, the terms
/// and accesses that decode them, and a top-k. What [`lower_aggregate`]
/// runs as a statement and a subquery embeds as a derived table.
pub(super) struct Grouped {
    pub plan: RelPlan,
    /// Aligned with `decodes`' `Term` indices.
    pub terms: Vec<(VarId, TermSource)>,
    /// Mapping columns each access must carry, by alias.
    pub access_columns: HashMap<String, Vec<String>>,
    /// Per-extreme materialization aliases (see `MIN`/`MAX` below).
    pub extremes: Vec<AccessInfo>,
    /// Keys, then aggregates, in `group_by` / `aggregates` order.
    pub decodes: Vec<Decode>,
}

/// The grouped statement for a lowered block, or `None` (a reason) when the
/// aggregates cannot be pushed exactly.
fn lower_aggregate(
    plan: &SqlAggregatePlan,
    resolved: &Resolved,
    lowered: &Lowered,
    snapshot: &fluree_db_core::LedgerSnapshot,
) -> std::result::Result<AggLowered, &'static str> {
    if !lowered.residual_filters.is_empty() {
        return Err("residual filter under an aggregate");
    }
    let mut grouped = group_plan(
        &plan.group_by,
        &plan.aggregates,
        plan.having.as_ref(),
        plan.topk.as_ref(),
        lowered,
        &resolved.mapping,
        &resolved.caps,
        &resolved.schemas,
    )?;
    let mut for_terms = lowered.clone();
    for_terms.outputs = grouped.plan.output.clone();
    for_terms.terms = grouped.terms;
    for a in &mut for_terms.accesses {
        a.columns = grouped.access_columns.remove(&a.alias).unwrap_or_default();
    }
    for_terms.accesses.extend(grouped.extremes);
    let materializer =
        Materializer::new(&for_terms, &resolved.mapping, snapshot).map_err(|_| "materializer")?;
    // The materializer reads outputs by name, which the rewrite keeps.
    let plan = if lowered.dedupes {
        over_distinct_solutions(&grouped.plan, lowered)
            .ok_or("aggregate over columns outside the solutions")?
    } else {
        grouped.plan
    };
    Ok(AggLowered {
        plan,
        materializer,
        decodes: grouped.decodes,
    })
}

/// Alias of the derived table holding a block's distinct solutions.
const SOLUTIONS_ALIAS: &str = "s";

/// `plan`, a grouped statement over `lowered`'s join, read instead from the
/// block's distinct solutions: `lowered`'s statement as a `SELECT DISTINCT`
/// over every block variable's columns, in a derived table, with every column
/// the grouped statement reads renamed to the output carrying it. Its groups
/// and aggregates then count solutions, not rows. Output names are kept, so a
/// materializer built for `plan` decodes the result. `None` when `plan` reads
/// a column the solutions do not carry.
pub(super) fn over_distinct_solutions(plan: &RelPlan, lowered: &Lowered) -> Option<RelPlan> {
    let solution = |c: &ColRef| -> Option<ColRef> {
        lowered
            .outputs
            .iter()
            .find(|o| matches!(&o.expr, OutputExpr::Col(k) if k == c))
            .map(|o| ColRef::new(SOLUTIONS_ALIAS, &o.name))
    };
    let output = plan
        .output
        .iter()
        .map(|o| {
            let expr = match &o.expr {
                OutputExpr::Col(c) => OutputExpr::Col(solution(c)?),
                OutputExpr::Min(c) => OutputExpr::Min(solution(c)?),
                OutputExpr::Max(c) => OutputExpr::Max(solution(c)?),
                OutputExpr::Count { col, distinct } => OutputExpr::Count {
                    col: solution(col)?,
                    distinct: *distinct,
                },
                OutputExpr::Sum { col, distinct } => OutputExpr::Sum {
                    col: solution(col)?,
                    distinct: *distinct,
                },
                other @ (OutputExpr::CountRows | OutputExpr::Tag(_) | OutputExpr::Null) => {
                    other.clone()
                }
            };
            Some(OutputCol {
                expr,
                name: o.name.clone(),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let group_by = plan
        .group_by
        .iter()
        .map(solution)
        .collect::<Option<Vec<_>>>()?;
    let order_by = plan
        .order_by
        .iter()
        .map(|(key, asc)| {
            let key = match key {
                OrderKey::Col(c) => OrderKey::Col(solution(c)?),
                OrderKey::Output(name) => OrderKey::Output(name.clone()),
                OrderKey::Expr(_) => return None,
            };
            Some((key, *asc))
        })
        .collect::<Option<Vec<_>>>()?;
    if plan.having.as_ref().is_some_and(reads_columns) {
        return None;
    }
    Some(RelPlan {
        root: RelNode::Derived {
            alias: SOLUTIONS_ALIAS.into(),
            plan: Box::new(RelPlan {
                root: lowered.root.clone(),
                output: lowered.outputs.clone(),
                group_by: Vec::new(),
                distinct: true,
                order_by: Vec::new(),
                limit: None,
                having: None,
            }),
        },
        output,
        group_by,
        distinct: plan.distinct,
        order_by,
        limit: plan.limit,
        having: plan.having.clone(),
    })
}

/// Whether a predicate reads a column (rather than only grouped outputs).
fn reads_columns(pred: &Pred) -> bool {
    match pred {
        Pred::OutputCmp { .. } => false,
        Pred::And(ps) | Pred::Or(ps) => ps.iter().any(reads_columns),
        Pred::Not(p) => reads_columns(p),
        _ => true,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn group_plan(
    group_by: &[VarId],
    aggregates: &[(VarId, AggregateFn)],
    having: Option<&Expression>,
    topk: Option<&(Vec<SortSpec>, usize)>,
    lowered: &Lowered,
    mapping: &fluree_db_r2rml::mapping::CompiledR2rmlMapping,
    caps: &fluree_db_tabular::plan::PushdownCapabilities,
    schemas: &HashMap<fluree_db_tabular::plan::RelSource, Arc<fluree_db_tabular::BatchSchema>>,
) -> std::result::Result<Grouped, &'static str> {
    if lowered
        .terms
        .iter()
        .any(|(_, t)| matches!(t, TermSource::Union { .. }))
    {
        return Err("aggregate over a union entity");
    }
    let field_type = |col: &ColRef| -> Option<FieldType> {
        let tm_iri = lowered
            .accesses
            .iter()
            .find(|a| a.alias == col.alias)
            .map(|a| a.tm_iri.as_str())?;
        let tm = mapping.get(tm_iri)?;
        schemas
            .get(&source_of_tm(tm))?
            .field_by_name(&col.column)
            .map(|f| f.field_type)
    };
    let object_map = |term: &TermSource| -> Option<ObjectMap> {
        let TermSource::Object { tm_iri, pom, .. } = term else {
            return None;
        };
        let tm = mapping.get(tm_iri)?;
        Some(tm.predicate_object_maps.get(*pom)?.object_map.clone())
    };
    let var_of =
        |v: VarId| -> std::result::Result<(&super::lower::VarSource, &Vec<ColRef>), &'static str> {
            match (lowered.vars.get(&v), lowered.var_columns.get(&v)) {
                (Some(src), Some(cols)) if !cols.is_empty() => Ok((src, cols)),
                _ => Err("aggregate over a variable without columns"),
            }
        };

    let mut outputs: Vec<OutputCol> = Vec::new();
    let mut group_cols: Vec<ColRef> = Vec::new();
    let mut key_decodes: Vec<Decode> = Vec::new();
    let mut agg_decodes: Vec<Option<Decode>> = (0..aggregates.len()).map(|_| None).collect();
    let mut terms: Vec<(VarId, TermSource)> = Vec::new();
    let mut access_columns: HashMap<String, Vec<String>> = HashMap::new();
    let mut claimed: std::collections::HashSet<(String, String)> = Default::default();
    let name = |outputs: &Vec<OutputCol>| format!("c{}", outputs.len());

    // Keys: every column the key's term reads, grouped and projected.
    for v in group_by {
        let (src, cols) = var_of(*v)?;
        if !database_eq_is_exact(src) {
            return Err("key the database groups apart from its rendering");
        }
        for col in cols {
            if field_type(col) == Some(FieldType::String) && !caps.string_distinct_is_binary {
                return Err("string key under a collating dialect");
            }
            if !claimed.insert((col.alias.clone(), col.column.clone())) {
                return Err("column shared by two keys");
            }
            access_columns
                .entry(col.alias.clone())
                .or_default()
                .push(col.column.clone());
            group_cols.push(col.clone());
            let n = name(&outputs);
            outputs.push(OutputCol::column(col.clone(), n));
        }
        key_decodes.push(Decode::Term { idx: terms.len() });
        terms.push((*v, src.term.clone()));
    }

    // Each extreme reads its column through its own materialization alias,
    // so MIN and MAX of one column, or of a key, are distinct outputs.
    let mut extremes: Vec<AccessInfo> = Vec::new();
    for (pos, (out, f)) in aggregates.iter().enumerate() {
        agg_decodes[pos] = Some(match f {
            AggregateFn::Min(v) | AggregateFn::Max(v) => {
                let (src, cols) = var_of(*v)?;
                let [col] = cols.as_slice() else {
                    return Err("MIN/MAX over a template");
                };
                let TermSource::Object { tm_iri, pom, .. } = &src.term else {
                    return Err("MIN/MAX over a subject");
                };
                let orderable = match &src.key {
                    Some(KeyShape::Column { class, .. }) => {
                        super::lower::orders_as(class, field_type(col), caps)
                    }
                    _ => false,
                };
                if !orderable {
                    return Err("MIN/MAX over a value the database orders differently");
                }
                let n = name(&outputs);
                let expr = if matches!(f, AggregateFn::Min(_)) {
                    OutputExpr::Min(col.clone())
                } else {
                    OutputExpr::Max(col.clone())
                };
                outputs.push(OutputCol {
                    expr,
                    name: n.clone(),
                });
                let alias = format!("{}.{n}", col.alias);
                let access_tm = lowered
                    .accesses
                    .iter()
                    .find(|a| a.alias == col.alias)
                    .map(|a| a.tm_iri.clone())
                    .ok_or("MIN/MAX column without an access")?;
                extremes.push(AccessInfo {
                    alias: alias.clone(),
                    tm_iri: access_tm,
                    columns: vec![col.column.clone()],
                    output_names: Some(vec![n]),
                });
                let idx = terms.len();
                terms.push((
                    *out,
                    TermSource::Object {
                        alias,
                        tm_iri: tm_iri.clone(),
                        pom: *pom,
                    },
                ));
                Decode::Term { idx }
            }
            AggregateFn::CountAll => {
                let n = name(&outputs);
                outputs.push(OutputCol {
                    expr: OutputExpr::CountRows,
                    name: n.clone(),
                });
                Decode::Count { name: n }
            }
            AggregateFn::Count(v) | AggregateFn::CountDistinct(v) => {
                let distinct = matches!(f, AggregateFn::CountDistinct(_));
                let (src, cols) = var_of(*v)?;
                if distinct && !database_eq_is_exact(src) {
                    return Err("COUNT DISTINCT the database counts apart from its rendering");
                }
                let col = if distinct {
                    let [col] = cols.as_slice() else {
                        return Err("COUNT DISTINCT over a template");
                    };
                    if field_type(col) == Some(FieldType::String) && !caps.string_distinct_is_binary
                    {
                        return Err("COUNT DISTINCT of strings under a collating dialect");
                    }
                    col
                } else {
                    // A template's columns are null together, so any one
                    // counts the bound rows.
                    &cols[0]
                };
                let n = name(&outputs);
                outputs.push(OutputCol {
                    expr: OutputExpr::Count {
                        col: col.clone(),
                        distinct,
                    },
                    name: n.clone(),
                });
                Decode::Count { name: n }
            }
            AggregateFn::Sum(v, sem) | AggregateFn::Avg(v, sem) => {
                let (src, cols) = var_of(*v)?;
                let [col] = cols.as_slice() else {
                    return Err("SUM/AVG over a template");
                };
                let Some(ObjectMap::Column { datatype, .. }) = object_map(&src.term) else {
                    return Err("SUM/AVG over a non-column value");
                };
                let kind = match datatype.as_deref() {
                    Some(xsd::DECIMAL) => NumKind::Decimal,
                    Some(xsd::DOUBLE | xsd::FLOAT) => NumKind::Double,
                    Some(dt)
                        if super::lower::class_of(
                            Some(dt),
                            None,
                            fluree_db_r2rml::mapping::TermType::Literal,
                        ) == RdfClass::Numeric =>
                    {
                        NumKind::Integer
                    }
                    _ => return Err("SUM/AVG over a non-numeric datatype"),
                };
                let physical_ok = matches!(
                    (kind, field_type(col)),
                    (NumKind::Integer, Some(FieldType::Int32 | FieldType::Int64))
                        | (
                            NumKind::Decimal,
                            Some(FieldType::Decimal { .. } | FieldType::Int32 | FieldType::Int64)
                        )
                        | (
                            NumKind::Double,
                            Some(FieldType::Float32 | FieldType::Float64)
                        )
                );
                if !physical_ok {
                    return Err("SUM/AVG column type differs from its datatype");
                }
                let distinct = matches!(sem, InputSemantics::Set);
                let sum = name(&outputs);
                outputs.push(OutputCol {
                    expr: OutputExpr::Sum {
                        col: col.clone(),
                        distinct,
                    },
                    name: sum.clone(),
                });
                let count = name(&outputs);
                outputs.push(OutputCol {
                    expr: OutputExpr::Count {
                        col: col.clone(),
                        distinct,
                    },
                    name: count.clone(),
                });
                Decode::Numeric {
                    sum,
                    count,
                    kind,
                    avg: matches!(f, AggregateFn::Avg(..)),
                }
            }
            _ => return Err("unsupported aggregate"),
        });
    }
    if outputs.is_empty() {
        return Err("nothing to project");
    }
    let decodes: Vec<Decode> = key_decodes
        .into_iter()
        .chain(
            agg_decodes
                .into_iter()
                .map(|d| d.expect("every aggregate decoded")),
        )
        .collect();

    // The HAVING goes with the statement when every comparison in it is
    // over an output the database evaluates as the engine does; otherwise
    // the engine's HAVING keeps it, and no top-k can be pushed below it.
    let having_pred = having.and_then(|h| lower_having(h, group_by, aggregates, &decodes, lowered));
    let topk = if having.is_some() && having_pred.is_none() {
        None
    } else {
        topk
    };

    // A top-k over aggregate outputs and required scalar keys. The statement
    // answers exactly k groups, so the LIMIT goes only with the whole ORDER BY.
    let mut order_by = Vec::new();
    let mut limit = None;
    if let Some((ordering, k)) = topk {
        let keys: Option<Vec<(OrderKey, bool)>> = ordering
            .iter()
            .map(|s| {
                let key = if group_by.contains(&s.var) {
                    let (col, _) = lowered.order_columns.get(&s.var)?;
                    OrderKey::Col(col.clone())
                } else {
                    let i = aggregates.iter().position(|(v, _)| *v == s.var)?;
                    match &decodes[group_by.len() + i] {
                        Decode::Count { name } => OrderKey::Output(name.clone()),
                        Decode::Numeric {
                            sum, avg: false, ..
                        } => {
                            // The database applies `ORDER BY … LIMIT` before the
                            // engine maps a NULL sum to SPARQL's empty-sum
                            // identity of 0, and every dialect sorts NULL at one
                            // end (NULLS LAST on ASC for Postgres and Trino,
                            // NULLS FIRST for MySQL and SQLite), so a group whose
                            // summed column is NULL throughout ranks at an
                            // extreme instead of among the zeroes and the wrong k
                            // groups come back. A required member carries an
                            // IS NOT NULL, so only a nullable one can sum to
                            // NULL; that ordering stays in the engine.
                            let nullable = match &aggregates[i].1 {
                                AggregateFn::Sum(v, _) => {
                                    lowered.vars.get(v).is_none_or(|src| src.nullable)
                                }
                                _ => true,
                            };
                            if nullable {
                                return None;
                            }
                            OrderKey::Output(sum.clone())
                        }
                        _ => return None,
                    }
                };
                Some((key, s.ascending()))
            })
            .collect();
        if let Some(keys) = keys {
            order_by = keys;
            limit = Some(*k as u64);
        }
    }

    let plan = RelPlan {
        root: lowered.root.clone(),
        output: outputs,
        distinct: aggregates.is_empty(),
        group_by: if aggregates.is_empty() {
            Vec::new()
        } else {
            group_cols
        },
        order_by,
        limit,
        having: having_pred,
    };
    Ok(Grouped {
        plan,
        terms,
        access_columns,
        extremes,
        decodes,
    })
}

/// Whether the database's `=` on the variable's column groups as its terms do
/// (see [`RdfClass::database_eq_is_exact`]); a template's columns always do.
fn database_eq_is_exact(src: &super::lower::VarSource) -> bool {
    match &src.key {
        Some(KeyShape::Column { class, .. }) => class.database_eq_is_exact(),
        _ => true,
    }
}

/// The `HAVING` as a predicate over the grouped outputs: `AND`/`OR`/`NOT`
/// of comparisons between an aggregate output and a numeric constant.
/// `COUNT`s and `SUM`s of exact numbers compare as in the engine; an
/// `AVG` (divided in the engine), a `MIN`/`MAX` (a term, not a number the
/// database holds natively) or a key does not. Nor does a `SUM` over a
/// nullable member: a group NULL throughout sums to NULL, which no SQL
/// comparison keeps, where SPARQL's empty sum is 0 and may.
fn lower_having(
    expr: &Expression,
    group_by: &[VarId],
    aggregates: &[(VarId, AggregateFn)],
    decodes: &[Decode],
    lowered: &Lowered,
) -> Option<Pred> {
    use crate::ir::expression::Function;
    let Expression::Call { func, args } = expr else {
        return None;
    };
    let cmp = |v: VarId, op: CmpOp, c: &FlakeValue| -> Option<Pred> {
        let i = aggregates.iter().position(|(out, _)| *out == v)?;
        let (value, RdfClass::Numeric) = super::lower::literal_of(c, None)? else {
            return None;
        };
        let output = match &decodes[group_by.len() + i] {
            Decode::Count { name } => name.clone(),
            Decode::Numeric {
                sum,
                avg: false,
                kind: NumKind::Integer | NumKind::Decimal,
                ..
            } => {
                let nullable = match &aggregates[i].1 {
                    AggregateFn::Sum(v, _) => lowered.vars.get(v).is_none_or(|src| src.nullable),
                    _ => true,
                };
                if nullable {
                    return None;
                }
                sum.clone()
            }
            _ => return None,
        };
        Some(Pred::OutputCmp { output, op, value })
    };
    let lower = |a: &Expression| lower_having(a, group_by, aggregates, decodes, lowered);
    match func {
        Function::And => {
            let parts: Option<Vec<Pred>> = args.iter().map(lower).collect();
            Some(Pred::And(parts?))
        }
        Function::Or => {
            let parts: Option<Vec<Pred>> = args.iter().map(lower).collect();
            Some(Pred::Or(parts?))
        }
        Function::Not => {
            let [a] = args.as_slice() else {
                return None;
            };
            Some(Pred::Not(Box::new(lower(a)?)))
        }
        Function::Eq | Function::Ne | Function::Lt | Function::Le | Function::Gt | Function::Ge => {
            let (v, c, reversed) = match args.as_slice() {
                [Expression::Var(v), Expression::Const(c)] => (*v, c, false),
                [Expression::Const(c), Expression::Var(v)] => (*v, c, true),
                _ => return None,
            };
            let op = match (func, reversed) {
                (Function::Eq, _) => CmpOp::Eq,
                (Function::Ne, _) => CmpOp::NotEq,
                (Function::Lt, false) | (Function::Gt, true) => CmpOp::Lt,
                (Function::Le, false) | (Function::Ge, true) => CmpOp::LtEq,
                (Function::Gt, false) | (Function::Lt, true) => CmpOp::Gt,
                (Function::Ge, false) | (Function::Le, true) => CmpOp::GtEq,
                _ => return None,
            };
            cmp(v, op, c)
        }
        _ => None,
    }
}

/// The grouped-query operator: one statement at open, rows decoded into
/// keys + aggregate outputs; streams the fallback when the lane declines.
pub struct SqlAggregateOperator {
    plan: SqlAggregatePlan,
    schema: Arc<[VarId]>,
    fallback: Option<BoxedOperator>,
    chain: Option<BoxedOperator>,
    state: OperatorState,
}

impl SqlAggregateOperator {
    pub fn new(plan: SqlAggregatePlan, fallback: BoxedOperator) -> Self {
        let schema: Arc<[VarId]> = plan
            .group_by
            .iter()
            .copied()
            .chain(plan.aggregates.iter().map(|(v, _)| *v))
            .collect();
        Self {
            plan,
            schema,
            fallback: Some(fallback),
            chain: None,
            state: OperatorState::Created,
        }
    }
}

#[async_trait::async_trait]
impl Operator for SqlAggregateOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        match (&self.chain, &self.fallback) {
            (Some(c), _) => vec![crate::plan_node::PlanChild::child(c.as_ref())],
            (None, Some(f)) => vec![crate::plan_node::PlanChild::fallback(f.as_ref())],
            _ => Vec::new(),
        }
    }

    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        match (&mut self.chain, &mut self.fallback) {
            (Some(c), _) => vec![c],
            (None, Some(f)) => vec![f],
            _ => Vec::new(),
        }
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("graph".into(), self.plan.graph_iri.to_string().into());
        m.insert("lane".into(), "sql_aggregate_pushdown".into());
        m
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let fallback = self
            .fallback
            .take()
            .ok_or_else(|| QueryError::Internal("SqlAggregateOperator opened twice".into()))?;
        let resolved = resolve_block(
            ctx,
            &self.plan.graph_iri,
            &self.plan.inner_patterns,
            &[],
            None,
        )
        .await?;
        let lowered = resolved.as_ref().and_then(|r| {
            // A UNION is several statements; grouping across them stays with
            // the engine. An empty block has nothing to group either.
            let single = match r.branches.as_slice() {
                [b] => Ok(&b.lowered),
                [] => Err("block yields no rows"),
                _ => Err("UNION under an aggregate"),
            };
            match single.and_then(|l| lower_aggregate(&self.plan, r, l, ctx.active_snapshot)) {
                Ok(al) => Some(al),
                Err(why) => {
                    tracing::debug!(graph = %self.plan.graph_iri, why, "sql aggregate pushdown declined");
                    None
                }
            }
        });
        let mut chain: BoxedOperator = match lowered {
            None => {
                stamp_fast_path(
                    SQL_AGGREGATE_PUSHDOWN_SITE,
                    FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
                );
                fallback
            }
            Some(al) => {
                stamp_fast_path(SQL_AGGREGATE_PUSHDOWN_SITE, FastPathOutcome::Proceed);
                Box::new(GroupedSource {
                    graph_iri: Arc::clone(&self.plan.graph_iri),
                    schema: Arc::clone(&self.schema),
                    lowered: al,
                    stream: None,
                    drained: false,
                    pending: Vec::new(),
                    state: OperatorState::Created,
                })
            }
        };
        chain.open(ctx).await?;
        self.chain = Some(chain);
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        let Some(chain) = self.chain.as_mut() else {
            return Ok(None);
        };
        let Some(batch) = chain.next_batch(ctx).await? else {
            return Ok(None);
        };
        if batch.schema() == self.schema.as_ref() {
            return Ok(Some(batch));
        }
        // Unlike `SqlBlockOperator`, this permute is real rather than an
        // ordering accident: the fallback is a fused or generic aggregate tree
        // whose schema follows the query's projection, while this operator
        // declares `group_by` then `aggregates`. It stays a copy, and is bounded
        // by the number of groups (each batch here is already aggregated), not
        // by the row stream.
        let mut columns: Vec<Vec<Binding>> = Vec::with_capacity(self.schema.len());
        for var in self.schema.iter() {
            columns.push(match batch.column(*var) {
                Some(col) => col.to_vec(),
                None => vec![Binding::Unbound; batch.len()],
            });
        }
        Batch::new(Arc::clone(&self.schema), columns)
            .map(Some)
            .map_err(|e| QueryError::Internal(e.to_string()))
    }

    fn close(&mut self) {
        if let Some(c) = self.chain.as_mut() {
            c.close();
        }
        if let Some(f) = self.fallback.as_mut() {
            f.close();
        }
        self.state = OperatorState::Closed;
    }
}

struct GroupedSource {
    graph_iri: Arc<str>,
    schema: Arc<[VarId]>,
    lowered: AggLowered,
    stream: Option<crate::r2rml::ColumnBatchStream>,
    /// The statement ran to completion; only `pending` is left to emit.
    drained: bool,
    pending: Vec<Vec<Binding>>,
    state: OperatorState,
}

impl GroupedSource {
    fn decode_page(
        &self,
        page: ColumnBatch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Vec<Vec<Binding>>> {
        let num_rows = page.num_rows;
        let by_name: HashMap<String, Column> = page
            .schema
            .fields
            .iter()
            .map(|f| f.name.clone())
            .zip(page.columns.iter().cloned())
            .collect();
        let batches = self
            .lowered
            .materializer
            .split_page(page, &self.lowered.plan.output)?;
        let mut rows = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            ctx.tracker.consume_fuel(1)?;
            let terms = self.lowered.materializer.row(&batches, i)?;
            let mut row = Vec::with_capacity(self.schema.len());
            for d in &self.lowered.decodes {
                row.push(match d {
                    Decode::Term { idx } => terms
                        .get(*idx)
                        .map(|(_, b)| b.clone())
                        .unwrap_or(Binding::Unbound),
                    Decode::Count { name } => Binding::lit(
                        FlakeValue::Long(int_at(column(&by_name, name)?, name, i)?),
                        Sid::xsd_integer(),
                    ),
                    Decode::Numeric {
                        sum,
                        count,
                        kind,
                        avg,
                    } => {
                        let count = int_at(column(&by_name, count)?, count, i)? as u64;
                        let acc = match kind {
                            NumKind::Double => NumericAcc::from_double_total(
                                double_at(column(&by_name, sum)?, sum, i)?,
                                count,
                            ),
                            NumKind::Integer | NumKind::Decimal => NumericAcc::from_exact_total(
                                exact_at(column(&by_name, sum)?, sum, i)?,
                                count,
                                matches!(kind, NumKind::Decimal),
                            ),
                        };
                        if *avg {
                            acc.finalize_avg()
                        } else {
                            acc.finalize_sum()
                        }
                    }
                });
            }
            rows.push(row);
        }
        Ok(rows)
    }

    fn take_batch(&mut self, ctx: &ExecutionContext<'_>, all: bool) -> Result<Option<Batch>> {
        if self.pending.is_empty() || (!all && self.pending.len() < ctx.batch_size) {
            return Ok(None);
        }
        let n = self.pending.len().min(ctx.batch_size);
        let mut columns: Vec<Vec<Binding>> = (0..self.schema.len())
            .map(|_| Vec::with_capacity(n))
            .collect();
        for row in self.pending.drain(..n) {
            for (i, b) in row.into_iter().enumerate() {
                columns[i].push(b);
            }
        }
        let batch = Batch::new(Arc::clone(&self.schema), columns)
            .map_err(|e| QueryError::Internal(e.to_string()))?;
        // As `SqlBlockOperator` stamps its rows: not into a scope that holds
        // the primary ledger's own terms.
        let stamp_ledger_id = match ctx.dataset {
            Some(ds) if ds.spans_multiple_ledgers() && !ctx.holds_primary_terms() => ds
                .named_graph(self.graph_iri.as_ref())
                .map(|g| Arc::clone(&g.ledger_id)),
            _ => None,
        };
        Ok(Some(match stamp_ledger_id {
            Some(ledger_id) => crate::dataset_operator::stamp_provenance(batch, &ledger_id, ctx)?,
            None => batch,
        }))
    }
}

/// An aggregate output of a derived table, read from the batch holding it.
pub(super) fn decode_aggregate(
    batch: &ColumnBatch,
    kind: &super::lower::AggTerm,
    i: usize,
) -> Result<Binding> {
    let col = |name: &str| {
        batch.column_by_name(name).ok_or_else(|| {
            QueryError::Internal(format!("derived table lacks aggregate output '{name}'"))
        })
    };
    Ok(match kind {
        super::lower::AggTerm::Count { column } => Binding::lit(
            FlakeValue::Long(int_at(col(column)?, column, i)?),
            Sid::xsd_integer(),
        ),
        super::lower::AggTerm::Numeric {
            sum,
            count,
            kind,
            avg,
        } => {
            let n = int_at(col(count)?, count, i)? as u64;
            let acc = match kind {
                NumKind::Double => NumericAcc::from_double_total(double_at(col(sum)?, sum, i)?, n),
                NumKind::Integer | NumKind::Decimal => NumericAcc::from_exact_total(
                    exact_at(col(sum)?, sum, i)?,
                    n,
                    matches!(kind, NumKind::Decimal),
                ),
            };
            if *avg {
                acc.finalize_avg()
            } else {
                acc.finalize_sum()
            }
        }
    })
}

fn column<'a>(by_name: &'a HashMap<String, Column>, name: &str) -> Result<&'a Column> {
    by_name
        .get(name)
        .ok_or_else(|| QueryError::Internal(format!("grouped statement lacks output '{name}'")))
}

fn int_at(col: &Column, name: &str, i: usize) -> Result<i64> {
    Ok(match col {
        Column::Int64(v) => v.get(i).copied().flatten().unwrap_or(0),
        Column::Int32(v) => v.get(i).copied().flatten().map(i64::from).unwrap_or(0),
        Column::Decimal { values, scale, .. } if *scale == 0 => values
            .get(i)
            .copied()
            .flatten()
            .and_then(|v| i64::try_from(v).ok())
            .unwrap_or(0),
        other => {
            return Err(QueryError::Internal(format!(
                "count output '{name}' is not an integer column ({:?})",
                other.field_type()
            )))
        }
    })
}

fn double_at(col: &Column, name: &str, i: usize) -> Result<f64> {
    Ok(match col {
        Column::Float64(v) => v.get(i).copied().flatten().unwrap_or(0.0),
        Column::Float32(v) => v.get(i).copied().flatten().map(f64::from).unwrap_or(0.0),
        Column::Int64(v) => v.get(i).copied().flatten().unwrap_or(0) as f64,
        Column::Decimal { values, scale, .. } => values
            .get(i)
            .copied()
            .flatten()
            .map(|v| v as f64 / 10f64.powi(i32::from(*scale)))
            .unwrap_or(0.0),
        other => {
            return Err(QueryError::Internal(format!(
                "sum output '{name}' is not a floating column ({:?})",
                other.field_type()
            )))
        }
    })
}

fn exact_at(col: &Column, name: &str, i: usize) -> Result<BigDecimal> {
    Ok(match col {
        Column::Decimal { values, scale, .. } => values
            .get(i)
            .copied()
            .flatten()
            .map(|v| BigDecimal::new(BigInt::from(v), i64::from(*scale)))
            .unwrap_or_default(),
        Column::Int64(v) => BigDecimal::from(v.get(i).copied().flatten().unwrap_or(0)),
        Column::Int32(v) => BigDecimal::from(v.get(i).copied().flatten().unwrap_or(0)),
        other => {
            return Err(QueryError::Internal(format!(
                "sum output '{name}' is not an exact numeric column ({:?})",
                other.field_type()
            )))
        }
    })
}

#[async_trait::async_trait]
impl Operator for GroupedSource {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("graph".into(), self.graph_iri.to_string().into());
        m.insert("lane".into(), "sql_aggregate_pushdown".into());
        m
    }

    async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state == OperatorState::Exhausted {
            return Ok(None);
        }
        let graph_ctx = ctx.with_active_graph(Arc::clone(&self.graph_iri));
        if self.drained {
            if let Some(batch) = self.take_batch(&graph_ctx, true)? {
                return Ok(Some(batch));
            }
            self.state = OperatorState::Exhausted;
            return Ok(None);
        }
        if self.stream.is_none() {
            let table_provider = graph_ctx.r2rml_table_provider.ok_or_else(|| {
                QueryError::InvalidQuery("R2RML table provider not configured".into())
            })?;
            let (sql, stream) = table_provider
                .execute_plan(
                    &graph_ctx.source_id_for(&self.graph_iri),
                    &self.lowered.plan,
                )
                .await?;
            graph_ctx.tracker.record_statement(&self.graph_iri, &sql);
            self.stream = Some(stream);
        }
        loop {
            graph_ctx.checkpoint()?;
            if let Some(batch) = self.take_batch(&graph_ctx, false)? {
                return Ok(Some(batch));
            }
            use futures::StreamExt;
            let next = match self.stream.as_mut() {
                Some(s) => s.next().await,
                None => None,
            };
            match next {
                Some(page) => {
                    let rows = self.decode_page(page?, &graph_ctx)?;
                    self.pending.extend(rows);
                }
                None => {
                    self.stream = None;
                    self.drained = true;
                    if let Some(batch) = self.take_batch(&graph_ctx, true)? {
                        return Ok(Some(batch));
                    }
                    self.state = OperatorState::Exhausted;
                    return Ok(None);
                }
            }
        }
    }

    fn close(&mut self) {
        self.stream = None;
        self.pending.clear();
        self.state = OperatorState::Closed;
    }
}
