//! The SQL pushdown lane: one statement per `GRAPH <sql-source> { … }` block.
//!
//! [`SqlBlockOperator`] stands where the planner would put a `GraphOperator`
//! for a block whose shape the lowering could accept. Whether the graph is a
//! SQL-backed source, and whether the mapping and policy admit the block, is
//! only known at `open`, so the operator resolves then and otherwise builds
//! the ordinary `GraphOperator` and streams it — the same fallback discipline
//! as the fused aggregate. When it proceeds, bindings the outer query already
//! holds are sent into the statement as a key set (chunked to the provider's
//! limits), each returned page is joined to the outer rows in memory, and
//! residual filters run in the engine over the returned rows. A `UNION`
//! runs one statement per branch combination, each with its own residuals.
//!
//! An `OPTIONAL` around such a block takes the same path as a left join
//! ([`SqlOptionalOperator`]), and a `UNION` branch that is one runs over a
//! whole batch of outer rows ([`single_block`]), so neither sends a statement
//! per outer row. Outer rows are gathered into full batches first, since the
//! operators below may hand them on a few at a time.

mod aggregate;
mod lower;
pub(in crate::r2rml) mod optional;
pub(in crate::r2rml) mod terms;
mod union;

pub use aggregate::{
    detect_sql_block_aggregate, SqlAggregateOperator, SQL_AGGREGATE_PUSHDOWN_SITE,
};
pub(crate) use optional::{optional_block, single_block};
pub use optional::{SqlOptionalOperator, SQL_OPTIONAL_PUSHDOWN_SITE};

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use fluree_db_tabular::plan::{
    ColRef, KeySet, Literal, OrderKey, OutputCol, OutputExpr, Pred, RelNode, RelPlan, RelSource,
};
use fluree_db_tabular::{BatchSchema, Column, ColumnBatch};

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::eval::PreparedBoolExpression;
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::group_aggregate::TryCollectVec;
use crate::group_aggregate::{binding_to_group_key_normalized, GroupKeyOwned};
use crate::ir::{GraphName, Pattern};
use crate::operator::flush::pull_window;
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::r2rml::policy::{R2rmlPolicyGate, Verdict};
use crate::r2rml::{ColumnBatchStream, PushdownCapabilities};
use crate::sort::SortSpec;
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;
use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use fluree_db_r2rml::TableKeys;

use lower::{block_is_admissible, literal_len, lower_block, Decline, LowerInput, Lowered};
use optional::LeftJoin;
use terms::{seed_values, Materializer};
use union::{UnionLayout, UNION_ALIAS};

/// A seed key-set row, hashed for de-duplication.
///
/// Two keys the database finds equal must be one: a table row equal to both
/// would come back twice, and join its outer rows twice. So numbers compare by
/// value, whichever literal they were written as. The outer rows themselves
/// are told apart later, by the join on terms.
///
/// `Literal` cannot derive `Eq`/`Hash` in any case, because it carries an
/// `f64`; a double hashes by its bits, and two NaNs are one key.
#[derive(Clone)]
pub(super) struct SeedKey(pub(super) Vec<Literal>);

/// The integers a double holds exactly: past it, integers a database tells
/// apart share one double.
const EXACT_IN_DOUBLE: f64 = 9_007_199_254_740_992.0;

/// The double nearest a numeric literal, which every way of writing one number
/// shares.
fn nearest_double(l: &Literal) -> Option<f64> {
    let d = match l {
        Literal::Int(i) => *i as f64,
        Literal::Double(d) => *d,
        Literal::Decimal { unscaled, scale } => {
            format!("{unscaled}e{}", -i32::from(*scale)).parse().ok()?
        }
        _ => return None,
    };
    // Folds -0 into 0.
    Some(d + 0.0)
}

/// An integer or decimal as digits and a power of ten, without trailing zeros.
fn exact_number(l: &Literal) -> Option<(i128, i32)> {
    let (mut digits, mut exponent) = match l {
        Literal::Int(i) => (i128::from(*i), 0),
        Literal::Decimal { unscaled, scale } => (*unscaled, -i32::from(*scale)),
        _ => return None,
    };
    if digits == 0 {
        return Some((0, 0));
    }
    while digits % 10 == 0 {
        digits /= 10;
        exponent += 1;
    }
    Some((digits, exponent))
}

impl SeedKey {
    fn hash_literal<H: std::hash::Hasher>(l: &Literal, state: &mut H) {
        use std::hash::Hash;
        if let Some(d) = nearest_double(l) {
            return d.to_bits().hash(state);
        }
        std::mem::discriminant(l).hash(state);
        match l {
            Literal::Bool(b) => b.hash(state),
            Literal::Str(s) | Literal::TemplateKey(s) => s.hash(state),
            Literal::Date(d) => d.hash(state),
            Literal::Timestamp { micros, tz } => {
                micros.hash(state);
                tz.hash(state);
            }
            Literal::Set(items) => {
                items.len().hash(state);
                for i in items {
                    Self::hash_literal(i, state);
                }
            }
            // Hashed as numbers above; one with no double is told apart by
            // equality alone.
            Literal::Int(_) | Literal::Double(_) | Literal::Decimal { .. } => {}
        }
    }

    fn eq_literal(a: &Literal, b: &Literal) -> bool {
        if let (Some(x), Some(y)) = (nearest_double(a), nearest_double(b)) {
            return match (exact_number(a), exact_number(b)) {
                (Some(p), Some(q)) => p == q,
                (None, None) => x.to_bits() == y.to_bits(),
                // A database compares the two as doubles, or exactly; below
                // the bound both find what this does.
                _ => x == y && x.abs() < EXACT_IN_DOUBLE,
            };
        }
        match (a, b) {
            (Literal::Set(x), Literal::Set(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(l, r)| Self::eq_literal(l, r))
            }
            _ => a == b,
        }
    }
}

impl PartialEq for SeedKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(a, b)| Self::eq_literal(a, b))
    }
}

impl Eq for SeedKey {}

impl std::hash::Hash for SeedKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for l in &self.0 {
            Self::hash_literal(l, state);
        }
    }
}

/// Routing stamp site for `MustFire` / `MustNotFire` tests.
pub const SQL_BLOCK_PUSHDOWN_SITE: &str = "sql_block_pushdown";

/// `FLUREE_SQL_PUSHDOWN_LANE=0` keeps every SQL block on the per-scan lane.
pub(crate) fn sql_pushdown_lane_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_SQL_PUSHDOWN_LANE"))
}

/// Rows a block may hold in memory to answer every outer batch from one
/// unseeded statement instead of a seeded statement per batch.
/// `FLUREE_SQL_PUSHDOWN_CACHE_ROWS` overrides; `0` keeps every batch seeded.
const BLOCK_CACHE_MAX_ROWS: usize = 100_000;

/// Bytes a cached block may hold, estimated from its materialized rows: the
/// row cap alone leaves wide text columns unbounded. The join index adds a
/// copy of every key on top. `FLUREE_SQL_PUSHDOWN_CACHE_BYTES` overrides.
const BLOCK_CACHE_MAX_BYTES: usize = 64 << 20;

/// Block rows per outer row above which seeding stays cheaper than fetching
/// the block whole. On the 1M-row Postgres probe a seeded key costs ~7.6µs
/// and a fetched row ~1.4µs, so the break-even is near five; four keeps the
/// wrong call on the side that only costs what it costs today.
const CACHE_ROWS_PER_OUTER_ROW: usize = 4;

/// Alias of the bounded fetch the size probe counts.
const PROBE_ALIAS: &str = "p";

fn block_cache_max_rows() -> usize {
    std::env::var("FLUREE_SQL_PUSHDOWN_CACHE_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(BLOCK_CACHE_MAX_ROWS)
}

fn block_cache_max_bytes() -> usize {
    std::env::var("FLUREE_SQL_PUSHDOWN_CACHE_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(BLOCK_CACHE_MAX_BYTES)
}

/// The heap a binding's string owns. Encoded and numeric bindings own
/// nothing.
fn heap_bytes(b: &Binding) -> usize {
    match b {
        Binding::Iri(s) | Binding::IriMatch { iri: s, .. } => s.len(),
        Binding::Lit {
            val: fluree_db_core::FlakeValue::String(s),
            ..
        } => s.len(),
        _ => 0,
    }
}

/// A row's footprint in the block cache: the bindings plus the heap their
/// strings own.
fn row_bytes(row: &[(VarId, Binding)]) -> usize {
    row.iter()
        .map(|(_, b)| std::mem::size_of::<(VarId, Binding)>() + heap_bytes(b))
        .sum()
}

/// A cached row's footprint in the join index, as an entry of its own: its
/// key, a copy of its join values, and its row number. An estimate: rows
/// that share a key share the entry, and the table's spare room is left out.
fn index_entry_bytes(row: &[(VarId, Binding)], join_vars: &[VarId]) -> usize {
    let key: usize = row
        .iter()
        .filter(|(v, _)| join_vars.contains(v))
        .map(|(_, b)| std::mem::size_of::<GroupKeyOwned>() + heap_bytes(b))
        .sum();
    std::mem::size_of::<(Vec<GroupKeyOwned>, Vec<usize>)>() + key + std::mem::size_of::<usize>()
}

/// Whether the planner should route this GRAPH block through the lane.
pub fn admits(name: &GraphName, patterns: &[Pattern]) -> bool {
    matches!(name, GraphName::Iri(_))
        && sql_pushdown_lane_enabled()
        && !crate::execute::operator_tree::fast_paths_disabled()
        && block_is_admissible(patterns)
}

pub struct SqlBlockOperator {
    child: Option<BoxedOperator>,
    graph_iri: Arc<str>,
    inner_patterns: Vec<Pattern>,
    planning: PlanningContext,
    schema: Arc<[VarId]>,
    state: OperatorState,
    row_budget: Option<usize>,
    topk: Option<(Vec<SortSpec>, usize)>,
    /// The variables a `DISTINCT` directly above reads.
    distinct: Option<Vec<VarId>>,
    /// After open: the source, or the fallback.
    chain: Option<BoxedOperator>,
}

impl SqlBlockOperator {
    pub fn new(
        child: BoxedOperator,
        graph_iri: Arc<str>,
        inner_patterns: Vec<Pattern>,
        planning: PlanningContext,
    ) -> Self {
        let mut schema: Vec<VarId> = child.schema().to_vec();
        for p in &inner_patterns {
            for v in p.produced_vars() {
                if !schema.contains(&v) {
                    schema.push(v);
                }
            }
        }
        Self {
            child: Some(child),
            graph_iri,
            inner_patterns,
            planning,
            schema: schema.into(),
            state: OperatorState::Created,
            row_budget: None,
            topk: None,
            distinct: None,
            chain: None,
        }
    }

    fn fallback(&mut self, child: BoxedOperator) -> BoxedOperator {
        let mut op = crate::graph::GraphOperator::new(
            child,
            GraphName::Iri(Arc::clone(&self.graph_iri)),
            self.inner_patterns.clone(),
            self.planning,
        );
        if let Some(b) = self.row_budget {
            op.set_row_budget(b);
        }
        if let Some((ordering, k)) = &self.topk {
            op.set_topk(ordering, *k);
        }
        Box::new(op)
    }

    async fn resolve(
        &self,
        ctx: &ExecutionContext<'_>,
        child_vars: &[VarId],
    ) -> Result<Option<Resolved>> {
        resolve_block(
            ctx,
            &self.graph_iri,
            &self.inner_patterns,
            child_vars,
            self.distinct.as_deref(),
        )
        .await
    }
}

/// What the source behind `GRAPH <iri>` can run, when it is one that takes
/// whole statements; `None` for every other graph.
pub(crate) async fn source_capabilities(
    ctx: &ExecutionContext<'_>,
    iri: &Arc<str>,
) -> Result<Option<PushdownCapabilities>> {
    match ctx.explicit_dataset() {
        // Dataset mode reaches the lane: a `FROM <sql-source>` query builds a
        // dataset in which the source is a named graph, and the lane serves it.
        // The membership test is also what keeps a non-member name from
        // reaching the capability lookup below (a nameservice round trip), so
        // this is already the cheap order — it returns before the lookup for
        // exactly the names the lane could not serve.
        Some(ds) => {
            if !ds.has_named_graph(iri) {
                return Ok(None);
            }
        }
        None => {
            // A ledger's own named graph is never a source. The source's
            // own id can equal the view's ledger id (a `query_from` on the
            // source), so that is not excluded; the capability check below
            // decides.
            if ctx.single_db_user_graph_id(iri).is_some() {
                return Ok(None);
            }
        }
    }
    // A graph the caller loaded as a ledger graph is never a source, so the
    // lane declines it without a capability lookup.
    if ctx.graph_is_native(iri) {
        return Ok(None);
    }
    let (Some(_), Some(table_provider)) = (ctx.r2rml_provider, ctx.r2rml_table_provider) else {
        return Ok(None);
    };
    // The source is read by its own id, whatever name the graph scope gave it
    // (`ExecutionContext::source_id_for`).
    table_provider
        .pushdown_capabilities(&ctx.source_id_for(iri))
        .await
}

/// Everything that must be true of the graph, the provider, the mapping and
/// the policy before a block is lowered; `None` means fall back.
pub(super) async fn resolve_block(
    ctx: &ExecutionContext<'_>,
    graph_iri: &Arc<str>,
    patterns: &[Pattern],
    child_vars: &[VarId],
    projection: Option<&[VarId]>,
) -> Result<Option<Resolved>> {
    let iri = graph_iri;
    let source = ctx.source_id_for(iri);
    let Some(caps) = source_capabilities(ctx, iri).await? else {
        return Ok(None);
    };
    let (Some(provider), Some(table_provider)) = (ctx.r2rml_provider, ctx.r2rml_table_provider)
    else {
        return Ok(None);
    };
    let as_of_t = if ctx.explicit_dataset().is_some() {
        None
    } else {
        Some(ctx.to_t)
    };
    let mapping = provider.compiled_mapping(&source, as_of_t).await?;
    let graph_ctx = ctx.with_active_graph(Arc::clone(iri));
    let verdicts = match R2rmlPolicyGate::build(&graph_ctx, &mapping, &source).await? {
        None => None,
        Some(mut gate) => match gate
            .static_verdicts(&graph_ctx, &mapping, caps.keyset_max_rows)
            .await
            .inspect_err(|e| {
                // The lane decided the block, and the decision is a refusal.
                tracing::debug!(graph = %iri, error = %e, "sql pushdown refused: policy");
            })? {
            Some(v) => Some(v),
            None => {
                tracing::debug!(graph = %iri, "sql pushdown declined: policy is not static");
                return Ok(None);
            }
        },
    };
    let mut verdict =
        |tm: &fluree_db_r2rml::mapping::TriplesMap, pred: &str| -> Result<Option<Verdict>> {
            Ok(match &verdicts {
                None => Some(Verdict::Allow),
                Some(v) => v.get(&(tm.iri.clone(), pred.to_string())).cloned(),
            })
        };
    let mut schemas: HashMap<RelSource, Arc<BatchSchema>> = HashMap::new();
    let sources = lower::candidate_sources(patterns, ctx.active_snapshot, &mapping);
    for src in &sources {
        if let Some(schema) = table_provider.source_schema(&source, src).await? {
            schemas.insert(src.clone(), schema);
        }
    }
    // What proves a map's rows cannot repeat a subject: each reachable
    // table's keys, declared and reported. A key the source refuses (one its
    // table cannot hold) fails the query rather than being trusted.
    let mut keys: HashMap<String, TableKeys> = HashMap::new();
    let mut maps: Vec<&fluree_db_r2rml::mapping::TriplesMap> =
        mapping.triples_maps.values().collect();
    maps.sort_by(|a, b| a.iri.cmp(&b.iri));
    for tm in maps {
        let Some(table) = tm.table_name() else {
            continue;
        };
        if keys.contains_key(table) || !sources.contains(&lower::source_of_tm(tm)) {
            continue;
        }
        let table_keys =
            crate::r2rml::effective_table_keys(table_provider, &mapping, &source, table, as_of_t)
                .await?;
        keys.insert(table.to_string(), table_keys);
    }
    let lowered = lower_block(LowerInput {
        patterns,
        mapping: &mapping,
        snapshot: ctx.active_snapshot,
        caps: &caps,
        child_vars,
        policy: verdicts.is_some().then_some(&mut verdict),
        schemas: &schemas,
        projection,
        keys: &keys,
    })?;
    let lowered = match lowered {
        Err(Decline(why)) => {
            tracing::debug!(graph = %iri, why, "sql pushdown declined");
            return Ok(None);
        }
        Ok(l) => l,
    };
    let union = UnionLayout::new(&lowered, &caps, &mapping, &schemas);
    let mut branches = Vec::with_capacity(lowered.len());
    for lowered in lowered {
        tracing::debug!(
            graph = %iri,
            seeds = lowered.seeds.len(),
            child_vars = ?child_vars,
            block_vars = ?lowered.block_vars,
            distinct = lowered.distinct,
            "sql pushdown lowered"
        );
        let materializer = Materializer::new(&lowered, &mapping, ctx.active_snapshot)?;
        let residuals = lowered
            .residual_filters
            .iter()
            .map(|f| PreparedBoolExpression::new(f.clone()))
            .collect();
        branches.push(Branch {
            lowered,
            materializer,
            residuals,
        });
    }
    Ok(Some(Resolved {
        branches,
        union,
        caps,
        mapping,
        schemas,
        cache_max_rows: block_cache_max_rows(),
        cache_max_bytes: block_cache_max_bytes(),
    }))
}

/// One statement of a resolved block: a `UNION` contributes one per branch
/// combination, everything else exactly one.
pub(super) struct Branch {
    pub lowered: Lowered,
    pub materializer: Materializer,
    /// The branch's residual filters, run over its rows in the engine.
    residuals: Vec<PreparedBoolExpression>,
}

pub(super) struct Resolved {
    /// Empty: the block provably yields no rows.
    pub branches: Vec<Branch>,
    /// How the branches share one statement, when they can.
    pub union: Option<UnionLayout>,
    pub caps: PushdownCapabilities,
    pub mapping: Arc<CompiledR2rmlMapping>,
    /// Probed schemas of the relations the block can reach.
    pub schemas: HashMap<RelSource, Arc<BatchSchema>>,
    /// See [`BLOCK_CACHE_MAX_ROWS`].
    pub cache_max_rows: usize,
    /// See [`BLOCK_CACHE_MAX_BYTES`].
    pub cache_max_bytes: usize,
}

#[async_trait::async_trait]
impl Operator for SqlBlockOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn set_row_budget(&mut self, budget: usize) {
        self.row_budget = Some(budget);
    }

    fn set_topk(&mut self, ordering: &[SortSpec], k: usize) {
        self.topk = Some((ordering.to_vec(), k));
    }

    fn set_distinct(&mut self, vars: &[VarId]) {
        self.distinct = Some(vars.to_vec());
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        match (&self.chain, &self.child) {
            (Some(c), _) | (None, Some(c)) => vec![crate::plan_node::PlanChild::child(c.as_ref())],
            _ => Vec::new(),
        }
    }

    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        match (&mut self.chain, &mut self.child) {
            (Some(c), _) | (None, Some(c)) => vec![c],
            _ => Vec::new(),
        }
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("graph".into(), self.graph_iri.to_string().into());
        m.insert("lane".into(), "sql_block_pushdown".into());
        m.insert(
            "note".into(),
            "resolved at open: falls back to GraphOperator unless the source is SQL and the block lowers".into(),
        );
        m
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let child = self
            .child
            .take()
            .ok_or_else(|| QueryError::Internal("SqlBlockOperator opened twice".into()))?;
        let child_vars: Vec<VarId> = child.schema().to_vec();
        let resolved = self.resolve(ctx, &child_vars).await?;
        let mut chain: BoxedOperator = match resolved {
            None => {
                stamp_fast_path(
                    SQL_BLOCK_PUSHDOWN_SITE,
                    FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
                );
                self.fallback(child)
            }
            Some(resolved) => {
                stamp_fast_path(SQL_BLOCK_PUSHDOWN_SITE, FastPathOutcome::Proceed);
                Box::new(SqlBlockSource::new(
                    child,
                    Arc::clone(&self.graph_iri),
                    Arc::clone(&self.schema),
                    resolved,
                    self.row_budget,
                    self.topk.clone(),
                ))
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
        if batch.schema() != self.schema.as_ref() {
            // Both the lane and the fallback `GraphOperator` declare their
            // schema in pattern order, so this cannot differ. Permuting here
            // instead would rebuild every batch of every declined block — the
            // common path on a native ledger, where `admits` is shape-only — and
            // the fallback has to be free for the wrap to be acceptable there.
            return Err(QueryError::Internal(format!(
                "sql lane fallback changed the block's schema: declared {:?}, got {:?}",
                self.schema.as_ref(),
                batch.schema()
            )));
        }
        Ok(Some(batch))
    }

    fn close(&mut self) {
        if let Some(c) = self.chain.as_mut() {
            c.close();
        }
        if let Some(c) = self.child.as_mut() {
            c.close();
        }
        self.state = OperatorState::Closed;
    }
}

/// How one child batch joins the rows a statement returns.
enum JoinPlan {
    Cross,
    Hash {
        join_vars: Vec<VarId>,
        /// Whether the block may leave each join variable unbound (an
        /// `OPTIONAL` one): a row that does meets any outer value there.
        optional: Vec<bool>,
        full_index: JoinIndex,
        /// `full_index` on fewer join variables, by their positions: what a
        /// row that leaves the others unbound looks its matches up in.
        /// Built when a row first needs one.
        by_bound: HashMap<Vec<usize>, JoinIndex>,
        partial_rows: Vec<(usize, Vec<Option<GroupKeyOwned>>)>,
    },
}

/// Row numbers by join key.
type JoinIndex = HashMap<Vec<GroupKeyOwned>, Vec<usize>>;

/// A joined row waiting to be batched.
struct PendingRow {
    /// The branch that produced it, so the branch's `BIND`s and residual
    /// filters run over a homogeneous batch.
    branch: usize,
    /// The outer row it extends, by its place in the child batch.
    child_row: usize,
    values: Vec<Binding>,
    /// The outer values, by column, of the variables the block left unbound.
    /// The block's `BIND`s and residual filters see those variables unbound,
    /// as its statement does, so the values go in after them.
    outer: Vec<(usize, Binding)>,
}

/// Pending rows of one branch taken as a batch, its `BIND`s computed and its
/// residual filters still to run.
struct Run {
    branch: usize,
    batch: Batch,
    /// Each row's [`PendingRow::child_row`].
    child_rows: Vec<usize>,
    /// Each row's [`PendingRow::outer`], as `(row, column, value)`.
    outer: Vec<(usize, usize, Binding)>,
}

/// A branch's rows, fetched once and joined to every outer batch in memory.
struct CachedBlock {
    rows: Vec<Vec<(VarId, Binding)>>,
    /// The outer variables the join meets on, in key order.
    join_vars: Vec<VarId>,
    /// Rows bound on every join variable, by key.
    index: HashMap<Vec<GroupKeyOwned>, Vec<usize>>,
    /// `(row, key)` of rows with an unbound join variable, which agree with
    /// any outer value there.
    partial: Vec<(usize, Vec<Option<GroupKeyOwned>>)>,
    /// The rows' and their index's charge on the query's memory budget,
    /// returned when the cache drops.
    _charge: fluree_db_core::MemoryCharge,
}

/// Whether a branch answers outer batches from a cache or from seeded
/// statements.
enum BlockCache {
    /// The outer side has not yet outgrown one key set.
    Untried,
    /// Counted and small enough to hold, but not yet worth fetching for
    /// the outer rows seen so far.
    Counted(usize),
    /// Too large to hold (or its size unreadable): every batch is seeded.
    Seeded,
    Rows(CachedBlock),
}

struct InFlight {
    child_batch: Batch,
    /// One join plan per branch (a branch binds its own subset of the
    /// shared variables).
    joins: Vec<JoinPlan>,
    /// Branches answered from their cached rows, still to join.
    cached: VecDeque<usize>,
    /// `(branches, key-set chunk)` statements still to run: one branch,
    /// or the grouped branches of a `UNION` sharing one statement.
    chunks: VecDeque<(Vec<usize>, Option<KeySet>)>,
    stream: Option<(Vec<usize>, ColumnBatchStream)>,
    /// The join being emitted.
    emitting: Option<Emitting>,
}

/// A join emitted into `pending` one output batch at a time: a statement
/// page's rows joined to the child batch, or the child batch joined to a
/// cached branch. Either can join to far more rows than it holds (each row
/// meets every row of the other side that shares its key), so emitting it
/// whole staged them all before the next checkpoint. It stops once
/// `pending` holds an output batch and resumes on the next pull.
enum Emitting {
    /// A page's rows, each with the branch that produced it.
    Page {
        rows: Vec<(usize, Vec<(VarId, Binding)>)>,
        cursor: EmitCursor,
    },
    /// The child batch's rows against `branch`'s cached rows.
    Cached { branch: usize, cursor: EmitCursor },
}

/// Where an emission stopped.
#[derive(Default)]
struct EmitCursor {
    /// The next row not yet started.
    next: usize,
    /// The row the output batch filled in the middle of: its index, the
    /// rows of the other side it meets, and how many of those are emitted.
    current: Option<(usize, Meets, usize)>,
}

/// The rows of the other side of a join one row meets.
enum Meets {
    /// The first `n`: every row, for a cross product.
    Every(usize),
    Rows(Vec<usize>),
}

impl Meets {
    fn get(&self, i: usize) -> Option<usize> {
        match self {
            Meets::Every(n) => (i < *n).then_some(i),
            Meets::Rows(rows) => rows.get(i).copied(),
        }
    }
}

/// The source proper: executes each branch's plan per child batch and
/// merges rows.
struct SqlBlockSource {
    child: BoxedOperator,
    graph_iri: Arc<str>,
    schema: Arc<[VarId]>,
    resolved: Resolved,
    row_budget: Option<usize>,
    topk: Option<(Vec<SortSpec>, usize)>,
    state: OperatorState,
    pending: VecDeque<PendingRow>,
    inflight: Option<InFlight>,
    child_done: bool,
    out_pos: HashMap<VarId, usize>,
    /// Outer rows seen so far, the statistic behind [`BlockCache`].
    outer_rows: usize,
    /// How many outer rows are worth gathering when a `LIMIT` above needs no
    /// more of them.
    outer_goal: Option<usize>,
    caches: Vec<BlockCache>,
    /// The branches run as one statement (see [`UnionLayout`]).
    grouped: bool,
    /// Set when every outer row comes out, matched or not.
    left: Option<LeftJoin>,
}

impl SqlBlockSource {
    fn new(
        child: BoxedOperator,
        graph_iri: Arc<str>,
        schema: Arc<[VarId]>,
        resolved: Resolved,
        row_budget: Option<usize>,
        topk: Option<(Vec<SortSpec>, usize)>,
    ) -> Self {
        let out_pos = schema.iter().enumerate().map(|(i, v)| (*v, i)).collect();
        let caches = (0..resolved.branches.len())
            .map(|_| BlockCache::Untried)
            .collect();
        // A top-k the union cannot order on stays one statement per branch,
        // where each still pushes its own LIMIT.
        let grouped = match (&resolved.union, &topk) {
            (Some(u), Some((ordering, _))) => !u.limit_is_exact || u.order_keys(ordering).is_some(),
            (Some(_), None) => true,
            (None, _) => false,
        };
        Self {
            child,
            graph_iri,
            schema,
            resolved,
            row_budget,
            topk,
            state: OperatorState::Created,
            pending: VecDeque::new(),
            inflight: None,
            child_done: false,
            out_pos,
            outer_rows: 0,
            outer_goal: None,
            caches,
            grouped,
            left: None,
        }
    }

    fn lowered(&self, branch: usize) -> &Lowered {
        &self.resolved.branches[branch].lowered
    }

    /// Whether a `LIMIT` may go into a statement for `branch`: each row it
    /// returns must then join an outer row. A block that takes keys may be
    /// sent without them (an outer row left one unbound, or one was too
    /// long), and the rows the limit kept need not be the ones that join.
    fn limit_holds(&self, branch: usize, keyset: Option<&KeySet>) -> bool {
        let lowered = self.lowered(branch);
        lowered.limit_is_exact && (keyset.is_some() || lowered.seeds.is_empty())
    }

    /// The statement for a group of branches and a key-set chunk (or
    /// none): one branch's own statement, or the branches `UNION ALL`ed
    /// under the layout's slots, with the modifiers the engine's LIMIT /
    /// top-k channels allow.
    fn plan_for_group(&self, branches: &[usize], keyset: Option<KeySet>) -> RelPlan {
        let [branch] = branches else {
            return self.union_plan(branches, keyset);
        };
        self.plan_for(*branch, keyset)
    }

    fn union_plan(&self, branches: &[usize], keyset: Option<KeySet>) -> RelPlan {
        let layout = self
            .resolved
            .union
            .as_ref()
            .expect("grouped branches have a layout");
        // Grouped branches seed alike and agree on whether a limit is exact.
        let limit_holds = self.limit_holds(branches[0], keyset.as_ref());
        // The branches go unseeded; the key set joins the union once, on
        // the slots the seeds' columns share (the grouping precondition).
        let plans = branches
            .iter()
            .map(|&b| RelPlan {
                root: self.seeded_root(b, None),
                output: layout.branch_outputs[b].clone(),
                group_by: Vec::new(),
                distinct: self.lowered(b).distinct,
                order_by: Vec::new(),
                limit: None,
                having: None,
            })
            .collect();
        let mut root = RelNode::UnionAll {
            alias: UNION_ALIAS.into(),
            branches: plans,
        };
        if let Some(mut ks) = keyset {
            let on: Vec<Pred> = layout
                .seed_slots
                .iter()
                .zip(ks.columns.iter_mut())
                .map(|((slot, ty), (name, col_ty))| {
                    col_ty.get_or_insert(*ty);
                    Pred::ColEq {
                        left: ColRef::new(&ks.alias, name.as_str()),
                        right: ColRef::new(UNION_ALIAS, &layout.slots[*slot]),
                    }
                })
                .collect();
            root = RelNode::Join {
                left: Box::new(root),
                right: Box::new(RelNode::KeySet(ks)),
                on: Pred::and(on).expect("a key set has columns"),
            };
        }
        let mut order_by = Vec::new();
        let mut limit = None;
        if limit_holds {
            match &self.topk {
                Some((ordering, k)) => {
                    if let Some(keys) = layout.order_keys(ordering) {
                        order_by = keys;
                        limit = Some(*k as u64);
                    }
                }
                None => {
                    if let Some(b) = self.row_budget {
                        limit = Some(b as u64);
                    }
                }
            }
        }
        RelPlan {
            root,
            output: layout.outputs(),
            group_by: Vec::new(),
            distinct: false,
            order_by,
            limit,
            having: None,
        }
    }

    /// A branch's plan tree joined to its key-set chunk, when there is one.
    fn seeded_root(&self, branch: usize, keyset: Option<KeySet>) -> RelNode {
        let lowered = self.lowered(branch);
        let mut root = lowered.root.clone();
        if let Some(ks) = keyset {
            let on: Vec<Pred> = lowered
                .seeds
                .iter()
                .flat_map(|s| match &s.shape {
                    lower::KeyShape::Template { cols, .. } => cols.clone(),
                    lower::KeyShape::Column { col, .. } => vec![col.clone()],
                })
                .enumerate()
                .map(|(i, col)| Pred::ColEq {
                    left: ColRef::new(&ks.alias, &ks.columns[i].0),
                    right: col,
                })
                .collect();
            root = RelNode::Join {
                left: Box::new(root),
                right: Box::new(RelNode::KeySet(ks)),
                on: Pred::and(on).expect("a key set has columns"),
            };
        }
        root
    }

    /// The statement for one branch and key-set chunk (or none), with the
    /// modifiers the engine's LIMIT / top-k channels allow.
    fn plan_for(&self, branch: usize, keyset: Option<KeySet>) -> RelPlan {
        let lowered = self.lowered(branch);
        let limit_holds = self.limit_holds(branch, keyset.as_ref());
        let root = self.seeded_root(branch, keyset);
        let mut order_by = Vec::new();
        let mut limit = None;
        if limit_holds {
            match &self.topk {
                // The statement answers exactly k rows, so the LIMIT goes only
                // with the whole ORDER BY: a prefix of the keys would pick a
                // different k among ties on the primary key.
                Some((ordering, k)) => {
                    let keys: Option<Vec<(OrderKey, bool)>> = ordering
                        .iter()
                        .map(|s| {
                            let key = match lowered.order_columns.get(&s.var) {
                                Some((col, _)) => OrderKey::Col(col.clone()),
                                None => OrderKey::Expr(lowered.order_exprs.get(&s.var)?.clone()),
                            };
                            Some((key, s.ascending()))
                        })
                        .collect();
                    // A statement removing repeated solutions is a SELECT
                    // DISTINCT, which orders only by what it selects.
                    let selected = |keys: &[(OrderKey, bool)]| {
                        !lowered.dedupes
                            || !keys.iter().any(|(k, _)| matches!(k, OrderKey::Expr(_)))
                    };
                    if let Some(keys) = keys.filter(|k| selected(k)) {
                        order_by = keys;
                        limit = Some(*k as u64);
                    }
                }
                None => {
                    if let Some(b) = self.row_budget {
                        limit = Some(b as u64);
                    }
                }
            }
        }
        RelPlan {
            root,
            output: lowered.outputs.clone(),
            group_by: Vec::new(),
            distinct: lowered.distinct,
            order_by,
            limit,
            having: None,
        }
    }

    /// The branch's whole answer, to be joined in the engine: no key set and
    /// no modifiers, since every outer batch reads from it.
    fn plan_for_cache(&self, branch: usize) -> RelPlan {
        let lowered = self.lowered(branch);
        RelPlan {
            root: lowered.root.clone(),
            output: lowered.outputs.clone(),
            group_by: Vec::new(),
            distinct: lowered.distinct,
            order_by: Vec::new(),
            limit: None,
            having: None,
        }
    }

    /// Once the outer side has outgrown one key set, a branch is counted;
    /// one small enough to hold, and to be cheaper fetched whole than
    /// seeded for the outer rows seen, is fetched once and joined in memory
    /// in place of a seeded statement per outer batch (or, for a branch
    /// nothing seeds, a re-run per batch).
    async fn count_block(&self, branch: usize, ctx: &ExecutionContext<'_>) -> Result<BlockCache> {
        let max_rows = self.resolved.cache_max_rows;
        if max_rows == 0 {
            return Ok(BlockCache::Seeded);
        }
        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".into())
        })?;
        use futures::StreamExt;
        // Counted through the fetch statement bounded at the cap plus one:
        // the answer past the cap is only "too large", so the probe never
        // scans further than a fetch would.
        let mut probe = self.plan_for_cache(branch);
        probe.limit = Some(max_rows as u64 + 1);
        let count_plan = RelPlan {
            root: RelNode::Derived {
                alias: PROBE_ALIAS.into(),
                plan: Box::new(probe),
            },
            output: vec![OutputCol {
                expr: OutputExpr::CountRows,
                name: "n".into(),
            }],
            group_by: Vec::new(),
            distinct: false,
            order_by: Vec::new(),
            limit: None,
            having: None,
        };
        // The count is an optimization: a provider that cannot run it, or a
        // transient failure, leaves the branch seeded rather than failing a
        // query the seeded path answers.
        let (sql, mut stream) = match table_provider
            .execute_plan(&ctx.source_id_for(&self.graph_iri), &count_plan)
            .await
        {
            Ok(started) => started,
            Err(e) => {
                tracing::debug!(branch, error = %e, "sql pushdown: block count failed, staying seeded");
                return Ok(BlockCache::Seeded);
            }
        };
        ctx.tracker.record_statement(&self.graph_iri, &sql);
        let mut count: Option<i64> = None;
        while let Some(page) = stream.next().await {
            let page = match page {
                Ok(page) => page,
                Err(e) => {
                    tracing::debug!(branch, error = %e, "sql pushdown: block count failed, staying seeded");
                    return Ok(BlockCache::Seeded);
                }
            };
            count = match page.columns.first() {
                Some(Column::Int64(v)) => v.first().copied().flatten(),
                Some(Column::Int32(v)) => v.first().copied().flatten().map(i64::from),
                Some(Column::Decimal {
                    values, scale: 0, ..
                }) => values
                    .first()
                    .copied()
                    .flatten()
                    .and_then(|v| i64::try_from(v).ok()),
                _ => None,
            };
        }
        let Some(count) = count.and_then(|n| usize::try_from(n).ok()) else {
            tracing::debug!(
                branch,
                "sql pushdown: block count unreadable, staying seeded"
            );
            return Ok(BlockCache::Seeded);
        };
        if count > max_rows {
            tracing::debug!(
                branch,
                count,
                max_rows,
                "sql pushdown: block too large to cache"
            );
            return Ok(BlockCache::Seeded);
        }
        Ok(BlockCache::Counted(count))
    }

    /// Whether a counted branch is now cheaper fetched whole than seeded.
    fn worth_fetching(&self, count: usize) -> bool {
        count <= self.outer_rows.saturating_mul(CACHE_ROWS_PER_OUTER_ROW)
    }

    async fn fetch_block(
        &self,
        branch: usize,
        count: usize,
        child_batch: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<BlockCache> {
        let max_rows = self.resolved.cache_max_rows;
        let max_bytes = self.resolved.cache_max_bytes;
        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".into())
        })?;
        use futures::StreamExt;
        let lowered = self.lowered(branch);
        let plan = self.plan_for_cache(branch);
        let (sql, mut stream) = match table_provider
            .execute_plan(&ctx.source_id_for(&self.graph_iri), &plan)
            .await
        {
            Ok(started) => started,
            Err(e) => {
                tracing::debug!(branch, error = %e, "sql pushdown: block fetch failed, staying seeded");
                return Ok(BlockCache::Seeded);
            }
        };
        ctx.tracker.record_statement(&self.graph_iri, &sql);
        let b = &self.resolved.branches[branch];
        let join_vars: Vec<VarId> = child_batch
            .schema()
            .iter()
            .copied()
            .filter(|v| lowered.block_vars.contains(v))
            .collect();
        let mut rows: Vec<Vec<(VarId, Binding)>> = Vec::with_capacity(count);
        let mut bytes = 0usize;
        let mut charge = ctx.memory_charge();
        while let Some(page) = stream.next().await {
            ctx.checkpoint()?;
            let page = match page {
                Ok(page) => page,
                Err(e) => {
                    tracing::debug!(branch, error = %e, "sql pushdown: block fetch failed, staying seeded");
                    return Ok(BlockCache::Seeded);
                }
            };
            let batches = b.materializer.split_page(page, &b.lowered.outputs)?;
            let num_rows = batches.values().next().map(|b| b.num_rows).unwrap_or(0);
            let mut page_bytes = 0usize;
            for i in 0..num_rows {
                let row = b.materializer.row(&batches, i)?;
                let row_size = row_bytes(&row);
                bytes += row_size;
                page_bytes += row_size + index_entry_bytes(&row, &join_vars);
                rows.push(row);
            }
            if rows.len() > max_rows {
                tracing::debug!(branch, max_rows, "sql pushdown: block outgrew its count");
                return Ok(BlockCache::Seeded);
            }
            if bytes > max_bytes {
                tracing::debug!(
                    branch,
                    bytes,
                    max_bytes,
                    "sql pushdown: block outgrew the cache budget"
                );
                return Ok(BlockCache::Seeded);
            }
            // A page past either cap leaves the block seeded, and its rows
            // go: only rows the cache keeps count against the query.
            ctx.charge(&mut charge, page_bytes)?;
        }
        let mut index: HashMap<Vec<GroupKeyOwned>, Vec<usize>> = HashMap::new();
        let mut partial = Vec::new();
        for (row_idx, row) in rows.iter().enumerate() {
            let key: Vec<Option<GroupKeyOwned>> = join_vars
                .iter()
                .map(|jv| {
                    row.iter()
                        .find(|(v, b)| v == jv && b.is_bound())
                        .map(|(_, b)| join_key(b, ctx))
                        .transpose()
                })
                .try_collect_vec()?;
            if key.iter().all(Option::is_some) {
                index
                    .entry(key.into_iter().map(Option::unwrap).collect())
                    .or_default()
                    .push(row_idx);
            } else {
                partial.push((row_idx, key));
            }
        }
        tracing::debug!(branch, rows = rows.len(), "sql pushdown: block cached");
        Ok(BlockCache::Rows(CachedBlock {
            rows,
            join_vars,
            index,
            partial,
            _charge: charge,
        }))
    }

    /// Emit `inflight`'s join into `pending` until `pending` holds an output
    /// batch or the join is through, then let it go once it is.
    fn emit_some(&mut self, inflight: &mut InFlight, ctx: &ExecutionContext<'_>) -> Result<()> {
        let InFlight {
            child_batch,
            joins,
            emitting,
            ..
        } = inflight;
        let through = match emitting {
            None => true,
            Some(Emitting::Page { rows, cursor }) => loop {
                let (item, matches, mut done) = match cursor.current.take() {
                    Some(current) => current,
                    None => {
                        let Some((branch, prod)) = rows.get(cursor.next) else {
                            break true;
                        };
                        let item = cursor.next;
                        cursor.next += 1;
                        match page_matches(&mut joins[*branch], child_batch.len(), prod, ctx)? {
                            Some(matches) => (item, matches, 0),
                            None => continue,
                        }
                    }
                };
                let (branch, prod) = &rows[item];
                while let Some(child_row_idx) = matches.get(done) {
                    if self.pending.len() >= ctx.batch_size {
                        cursor.current = Some((item, matches, done));
                        return Ok(());
                    }
                    self.emit_row(*branch, child_batch, child_row_idx, prod, ctx)?;
                    done += 1;
                }
            },
            Some(Emitting::Cached { branch, cursor }) => {
                let branch = *branch;
                // The cache is read while rows are pushed to `pending`.
                let cache = std::mem::replace(&mut self.caches[branch], BlockCache::Untried);
                let emitted = match &cache {
                    BlockCache::Rows(cached) => {
                        self.emit_cached_some(branch, child_batch, cached, cursor, ctx)
                    }
                    _ => Err(QueryError::Internal(
                        "sql pushdown: a cached branch lost its rows".to_string(),
                    )),
                };
                self.caches[branch] = cache;
                emitted?
            }
        };
        if through {
            *emitting = None;
        }
        Ok(())
    }

    /// [`Self::emit_some`] for the child batch against a cached branch:
    /// `true` once every child row's matches are emitted.
    fn emit_cached_some(
        &mut self,
        branch: usize,
        child_batch: &Batch,
        cache: &CachedBlock,
        cursor: &mut EmitCursor,
        ctx: &ExecutionContext<'_>,
    ) -> Result<bool> {
        let child_schema = child_batch.schema();
        let positions: Vec<usize> = cache
            .join_vars
            .iter()
            .map(|jv| child_schema.iter().position(|v| v == jv).unwrap())
            .collect();
        loop {
            let (child_row_idx, matches, mut done) = match cursor.current.take() {
                Some(current) => current,
                None => {
                    if cursor.next >= child_batch.len() {
                        return Ok(true);
                    }
                    let child_row_idx = cursor.next;
                    cursor.next += 1;
                    match cached_matches(cache, &positions, child_batch, child_row_idx, ctx)? {
                        Some(matches) => (child_row_idx, Meets::Rows(matches), 0),
                        None => continue,
                    }
                }
            };
            while let Some(i) = matches.get(done) {
                if self.pending.len() >= ctx.batch_size {
                    cursor.current = Some((child_row_idx, matches, done));
                    return Ok(false);
                }
                self.emit_row(branch, child_batch, child_row_idx, &cache.rows[i], ctx)?;
                done += 1;
            }
        }
    }

    /// Key-set chunks for a child batch on one branch: `[None]` when nothing
    /// can be seeded (the statement runs once, unconstrained, and the
    /// in-memory join does the rest), empty when no outer row can match.
    /// A grouped page split by its tag into each branch's rows; one
    /// branch's page is its own.
    fn group_pages(&self, group: &[usize], page: ColumnBatch) -> Result<Vec<(usize, ColumnBatch)>> {
        let [branch] = group else {
            let layout = self
                .resolved
                .union
                .as_ref()
                .expect("grouped branches have a layout");
            let tag = page.schema.index_by_name(&layout.tag).ok_or_else(|| {
                QueryError::Internal(format!("grouped page lacks its tag '{}'", layout.tag))
            })?;
            let col = &page.columns[tag];
            let mut indices: Vec<Vec<usize>> = vec![Vec::new(); self.resolved.branches.len()];
            for row in 0..page.num_rows {
                let b = col
                    .get_i64(row)
                    .or_else(|| col.get_i32(row).map(i64::from))
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| group.contains(n))
                    .ok_or_else(|| {
                        QueryError::Internal("grouped page row without a branch tag".into())
                    })?;
                indices[b].push(row);
            }
            return Ok(group
                .iter()
                .filter(|b| !indices[**b].is_empty())
                .map(|b| (*b, page.filter_by_indices(&indices[*b])))
                .collect());
        };
        Ok(vec![(*branch, page)])
    }

    fn keysets_for(
        &self,
        branch: usize,
        child_batch: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Vec<Option<KeySet>>> {
        let lowered = self.lowered(branch);
        if lowered.seeds.is_empty() {
            return Ok(vec![None]);
        }
        let gv = ctx.term_view();
        let child_schema = child_batch.schema();
        // Resolved once per batch, not once per seed per row.
        let mut seed_positions: Vec<usize> = Vec::with_capacity(lowered.seeds.len());
        for seed in &lowered.seeds {
            let Some(pos) = child_schema.iter().position(|v| *v == seed.var) else {
                return Ok(vec![None]);
            };
            seed_positions.push(pos);
        }
        let mut rows: Vec<Vec<Literal>> = Vec::new();
        // Keyed on the literals themselves rather than their `Debug` rendering,
        // which allocated and formatted a string per outer row per batch.
        let mut seen: std::collections::HashSet<SeedKey> = std::collections::HashSet::new();
        for row_idx in 0..child_batch.len() {
            let mut key: Vec<Literal> = Vec::new();
            for (seed, pos) in lowered.seeds.iter().zip(&seed_positions) {
                let b = &child_batch.column_by_idx(*pos).unwrap()[row_idx];
                if !b.is_bound() {
                    // An unbound outer value joins with everything: no seeding.
                    tracing::debug!(var = ?seed.var, "sql pushdown: unbound outer value, no key set");
                    return Ok(vec![None]);
                }
                let materialized = if b.is_encoded() {
                    crate::group_aggregate::materialize_encoded(b, gv.as_ref())?
                } else {
                    b.clone()
                };
                match seed_values(&materialized, &seed.shape, Some(ctx.active_snapshot)) {
                    Some(vals) => key.extend(vals),
                    // This outer row can match nothing; leave it out.
                    None => {
                        key.clear();
                        break;
                    }
                }
            }
            if key.is_empty() {
                continue;
            }
            if seen.insert(SeedKey(key.clone())) {
                rows.push(key);
            }
        }
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let width = rows[0].len();
        let columns: Vec<(String, Option<fluree_db_tabular::FieldType>)> =
            (0..width).map(|i| (format!("k{i}"), None)).collect();
        let max_rows = self.resolved.caps.keyset_max_rows.max(1);
        let byte_budget = self.resolved.caps.statement_max_bytes / 2;
        let mut chunks = Vec::new();
        let mut current: Vec<Vec<Literal>> = Vec::new();
        let mut bytes = 0usize;
        for row in rows {
            let row_bytes: usize = row.iter().map(|l| literal_len(l) + 4).sum();
            if row_bytes > byte_budget {
                // One key the statement cannot carry: run the block unseeded
                // and let the join filter it.
                tracing::debug!(
                    row_bytes,
                    "sql pushdown: outer key over the byte budget, no key set"
                );
                return Ok(vec![None]);
            }
            if !current.is_empty() && (current.len() >= max_rows || bytes + row_bytes > byte_budget)
            {
                chunks.push(Some(KeySet {
                    alias: "k".into(),
                    columns: columns.clone(),
                    rows: std::mem::take(&mut current),
                }));
                bytes = 0;
            }
            bytes += row_bytes;
            current.push(row);
        }
        if !current.is_empty() {
            chunks.push(Some(KeySet {
                alias: "k".into(),
                columns,
                rows: current,
            }));
        }
        Ok(chunks)
    }

    /// `batch`, the next outer rows, with the IRIs the block joins on decoded:
    /// a row read through the store binds them by their ids. The key sets and
    /// every branch's join read them from here, so each is decoded once, and
    /// a row that meets the block takes the block's own term in its place.
    fn decode_join_iris(&self, batch: Batch, ctx: &ExecutionContext<'_>) -> Result<Batch> {
        let (schema, mut columns, len) = batch.into_parts();
        let mut view = None;
        for (var, column) in schema.iter().zip(&mut columns) {
            let branches = &self.resolved.branches;
            if !branches.iter().any(|b| b.lowered.block_vars.contains(var)) {
                continue;
            }
            for b in column {
                if matches!(b, Binding::EncodedSid { .. } | Binding::EncodedPid { .. }) {
                    let view = view.get_or_insert_with(|| ctx.term_view());
                    *b = crate::group_aggregate::materialize_encoded(b, view.as_ref())?;
                }
            }
        }
        Batch::from_parts(schema, columns, len).map_err(|e| QueryError::Internal(e.to_string()))
    }

    fn build_join_plan(
        &self,
        branch: usize,
        child_batch: &Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<JoinPlan> {
        let child_schema = child_batch.schema();
        // Carry each join variable's column position, which is just its index
        // in the child schema, instead of re-scanning the schema for it once
        // per variable per row.
        let positioned: Vec<(VarId, usize)> = child_schema
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, v)| self.lowered(branch).block_vars.contains(v))
            .map(|(pos, v)| (v, pos))
            .collect();
        if positioned.is_empty() {
            return Ok(JoinPlan::Cross);
        }
        let join_vars: Vec<VarId> = positioned.iter().map(|(v, _)| *v).collect();
        let vars = &self.lowered(branch).vars;
        let optional = join_vars
            .iter()
            .map(|v| vars.get(v).is_some_and(|src| src.nullable))
            .collect();
        let mut full_index = JoinIndex::new();
        let mut partial_rows: Vec<(usize, Vec<Option<GroupKeyOwned>>)> = Vec::new();
        for row_idx in 0..child_batch.len() {
            let mut key: Vec<Option<GroupKeyOwned>> = Vec::with_capacity(join_vars.len());
            let mut all_bound = true;
            let mut poisoned = false;
            for &(_, pos) in &positioned {
                let b = &child_batch.column_by_idx(pos).unwrap()[row_idx];
                if b.is_poisoned() {
                    poisoned = true;
                    break;
                }
                if b.is_bound() {
                    key.push(Some(join_key(b, ctx)?));
                } else {
                    all_bound = false;
                    key.push(None);
                }
            }
            if poisoned {
                continue;
            }
            if all_bound {
                full_index
                    .entry(key.into_iter().map(Option::unwrap).collect())
                    .or_default()
                    .push(row_idx);
            } else {
                partial_rows.push((row_idx, key));
            }
        }
        Ok(JoinPlan::Hash {
            join_vars,
            optional,
            full_index,
            by_bound: HashMap::new(),
            partial_rows,
        })
    }

    fn emit_row(
        &mut self,
        branch: usize,
        child_batch: &Batch,
        child_row_idx: usize,
        prod: &[(VarId, Binding)],
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        ctx.tracker.consume_fuel(1)?;
        let mut row: Vec<Binding> = vec![Binding::Unbound; self.schema.len()];
        for (col_idx, var) in child_batch.schema().iter().enumerate() {
            if let Some(&pos) = self.out_pos.get(var) {
                row[pos] = child_batch.column_by_idx(col_idx).unwrap()[child_row_idx].clone();
            }
        }
        let mut outer = Vec::new();
        for (var, b) in prod {
            if let Some(&pos) = self.out_pos.get(var) {
                let outer_value = std::mem::replace(&mut row[pos], b.clone());
                if !b.is_bound() && outer_value.is_bound() {
                    outer.push((pos, outer_value));
                }
            }
        }
        self.pending.push_back(PendingRow {
            branch,
            child_row: child_row_idx,
            values: row,
            outer,
        });
        Ok(())
    }

    /// The next pending rows, up to a batch of one branch's. `all` takes a
    /// short run; otherwise it waits for a full batch to be pending.
    fn take_run(&mut self, ctx: &ExecutionContext<'_>, all: bool) -> Result<Option<Run>> {
        let Some(&PendingRow { branch, .. }) = self.pending.front() else {
            return Ok(None);
        };
        if !all && self.pending.len() < ctx.batch_size {
            return Ok(None);
        }
        let n = self
            .pending
            .iter()
            .take(ctx.batch_size)
            .take_while(|r| r.branch == branch)
            .count();
        let mut columns: Vec<Vec<Binding>> = (0..self.schema.len())
            .map(|_| Vec::with_capacity(n))
            .collect();
        let mut child_rows = Vec::with_capacity(n);
        let mut outer: Vec<(usize, usize, Binding)> = Vec::new();
        for row_idx in 0..n {
            let row = self.pending.pop_front().unwrap();
            child_rows.push(row.child_row);
            for (i, b) in row.values.into_iter().enumerate() {
                columns[i].push(b);
            }
            outer.extend(row.outer.into_iter().map(|(pos, b)| (row_idx, pos, b)));
        }
        let mut batch = Batch::from_parts(Arc::clone(&self.schema), columns, n)
            .map_err(|e| QueryError::Internal(e.to_string()))?;
        for (var, expr) in &self.lowered(branch).binds {
            let mut computed = Vec::with_capacity(batch.len());
            for row in batch.rows() {
                computed.push(if ctx.strict_bind_errors {
                    expr.try_eval_to_binding(&row, Some(ctx))?
                } else {
                    expr.try_eval_to_binding_non_strict(&row, Some(ctx))?
                });
            }
            let (schema, mut columns, len) = batch.into_parts();
            columns[self.out_pos[var]] = computed;
            batch = Batch::from_parts(schema, columns, len)
                .map_err(|e| QueryError::Internal(e.to_string()))?;
        }
        Ok(Some(Run {
            branch,
            batch,
            child_rows,
            outer,
        }))
    }

    /// `batch` with the source's provenance on the values `branch` bound, where
    /// the scope's bindings are namespace-neutral. The outer row's other
    /// columns are not the source's: read by its namespaces, their IRIs would
    /// be others or none. A scope that holds the primary ledger's own terms
    /// takes the block's as they are, coded in them already.
    fn stamp(&self, branch: usize, batch: Batch, ctx: &ExecutionContext<'_>) -> Result<Batch> {
        if ctx.holds_primary_terms() {
            return Ok(batch);
        }
        let Some(graph) = ctx
            .dataset
            .and_then(|ds| ds.named_graph(self.graph_iri.as_ref()))
        else {
            return Ok(batch);
        };
        let lowered = self.lowered(branch);
        crate::dataset_operator::stamp_bound_columns(batch, &graph.ledger_id, ctx, |var| {
            lowered.block_vars.contains(&var)
                || lowered.binds.iter().any(|(bound, _)| *bound == var)
        })
    }

    /// The next batch of pending rows: one branch's rows at a time, its
    /// residual filters applied. `all` flushes short runs.
    fn take_batch(&mut self, ctx: &ExecutionContext<'_>, all: bool) -> Result<Option<Batch>> {
        while let Some(run) = self.take_run(ctx, all)? {
            let residuals = &self.resolved.branches[run.branch].residuals;
            if run.outer.is_empty() {
                let mut kept = Some(run.batch);
                for f in residuals {
                    let Some(b) = kept.take() else { break };
                    kept = crate::filter::filter_batch(b, f, ctx)?;
                }
                match kept {
                    Some(batch) => return self.stamp(run.branch, batch, ctx).map(Some),
                    None => continue,
                }
            }
            // The outer values go in once the filters have run without them.
            let keep = residual_mask(&run.batch, residuals, ctx)?;
            let (schema, mut columns, len) = self.stamp(run.branch, run.batch, ctx)?.into_parts();
            for (row_idx, pos, value) in run.outer {
                columns[pos][row_idx] = value;
            }
            let batch = Batch::from_parts(schema, columns, len)
                .map_err(|e| QueryError::Internal(e.to_string()))?;
            if let Some(batch) = batch.filter_rows(&keep) {
                return Ok(Some(batch));
            }
        }
        Ok(None)
    }

    /// Hand the pending rows that pass their residual filters to the left
    /// join, by the outer row each extends. `all` as for [`Self::take_run`].
    fn absorb(&mut self, ctx: &ExecutionContext<'_>, all: bool) -> Result<()> {
        while let Some(run) = self.take_run(ctx, all)? {
            // [`Run::outer`] is dropped: the left join takes a variable the
            // outer row binds from the outer row itself.
            let keep = residual_mask(
                &run.batch,
                &self.resolved.branches[run.branch].residuals,
                ctx,
            )?;
            let Some(batch) = run.batch.filter_rows(&keep) else {
                continue;
            };
            let batch = self.stamp(run.branch, batch, ctx)?;
            let child_rows = run
                .child_rows
                .into_iter()
                .zip(keep)
                .filter_map(|(row, kept)| kept.then_some(row));
            if let Some(left) = &mut self.left {
                left.add(batch, child_rows, ctx)?;
            }
        }
        Ok(())
    }

    /// Every statement for `child_batch` has been read. A left join can now
    /// tell which of its rows matched; an inner join has nothing to do.
    fn settle(&mut self, child_batch: &Batch, ctx: &ExecutionContext<'_>) -> Result<()> {
        if self.left.is_none() {
            return Ok(());
        }
        self.absorb(ctx, true)?;
        match &mut self.left {
            Some(left) => left.settle(child_batch, ctx),
            None => Ok(()),
        }
    }
}

/// A join key that meets across representations: an IRI in any form (a
/// ledger `Sid`, an `IriMatch`, a raw `Iri`) keys by its IRI string, so an
/// outer ledger value joins the block's raw IRI; anything else uses the
/// engine's normalized key.
fn join_key(b: &Binding, ctx: &ExecutionContext<'_>) -> Result<GroupKeyOwned> {
    match terms::iri_of_binding(b, Some(ctx.active_snapshot)) {
        Some(iri) => Ok(GroupKeyOwned::MaterializedSid(0, iri.into())),
        None => {
            let gv = ctx.term_view();
            Ok(binding_to_group_key_normalized(
                b,
                crate::object_binding::TermDicts::of(ctx),
                gv.as_ref(),
            )?)
        }
    }
}

/// The rows of `batch` every residual filter keeps.
fn residual_mask(
    batch: &Batch,
    residuals: &[PreparedBoolExpression],
    ctx: &ExecutionContext<'_>,
) -> Result<Vec<bool>> {
    let mut keep = vec![true; batch.len()];
    for f in residuals {
        for (row, keep) in batch.rows().zip(&mut keep) {
            if *keep {
                *keep = f.eval_to_bool_non_strict(&row, Some(ctx))?;
            }
        }
    }
    Ok(keep)
}

/// `full` on the join variables at `positions` only.
fn index_on(full: &JoinIndex, positions: &[usize]) -> JoinIndex {
    let mut index = JoinIndex::new();
    for (key, rows) in full {
        let key = positions.iter().map(|&i| key[i].clone()).collect();
        index.entry(key).or_default().extend(rows);
    }
    // `full` is walked in no particular order.
    for rows in index.values_mut() {
        rows.sort_unstable();
    }
    index
}

/// The child rows a page's row meets under `join`: every row for a cross
/// product, else the rows its key indexes and the rows with an unbound join
/// variable that agree with it. An `OPTIONAL` join variable the page's row
/// leaves unbound agrees with any value. `None` for a row that lacks a join
/// variable altogether, which meets none.
fn page_matches(
    join: &mut JoinPlan,
    child_rows: usize,
    prod: &[(VarId, Binding)],
    ctx: &ExecutionContext<'_>,
) -> Result<Option<Meets>> {
    match join {
        JoinPlan::Cross => Ok(Some(Meets::Every(child_rows))),
        JoinPlan::Hash {
            join_vars,
            optional,
            full_index,
            by_bound,
            partial_rows,
        } => {
            let pkey: Vec<GroupKeyOwned> = join_vars
                .iter()
                .filter_map(|jv| {
                    prod.iter()
                        .find(|(v, _)| v == jv)
                        .map(|(_, b)| join_key(b, ctx))
                })
                .try_collect_vec()?;
            if pkey.len() != join_vars.len() {
                return Ok(None);
            }
            // Only an `OPTIONAL` variable is a wildcard: a required one comes
            // back unbound when its value makes no term, which joins no
            // outer value.
            let any_value = |i: usize| optional[i] && matches!(pkey[i], GroupKeyOwned::Absent);
            let mut matches: Vec<usize> = if (0..pkey.len()).any(any_value) {
                let bound: Vec<usize> = (0..pkey.len()).filter(|&i| !any_value(i)).collect();
                let key: Vec<GroupKeyOwned> = bound.iter().map(|&i| pkey[i].clone()).collect();
                by_bound
                    .entry(bound)
                    .or_insert_with_key(|bound| index_on(full_index, bound))
                    .get(&key)
                    .cloned()
                    .unwrap_or_default()
            } else {
                full_index.get(&pkey).cloned().unwrap_or_default()
            };
            for (child_row_idx, partial) in partial_rows {
                let agrees = partial
                    .iter()
                    .enumerate()
                    .all(|(i, c)| c.as_ref().is_none_or(|c| *c == pkey[i] || any_value(i)));
                if agrees {
                    matches.push(*child_row_idx);
                }
            }
            Ok(Some(Meets::Rows(matches)))
        }
    }
}

/// The cached rows child row `child_row_idx` meets, by the rule of
/// [`page_matches`] with the cache as the indexed side: its join values at
/// `positions` key the cache, and an unbound one meets every cached value.
/// `None` for a row with a poisoned join value, which meets none.
fn cached_matches(
    cache: &CachedBlock,
    positions: &[usize],
    child_batch: &Batch,
    child_row_idx: usize,
    ctx: &ExecutionContext<'_>,
) -> Result<Option<Vec<usize>>> {
    let mut key: Vec<Option<GroupKeyOwned>> = Vec::with_capacity(positions.len());
    for &pos in positions {
        let b = &child_batch.column_by_idx(pos).unwrap()[child_row_idx];
        if b.is_poisoned() {
            return Ok(None);
        }
        key.push(b.is_bound().then(|| join_key(b, ctx)).transpose()?);
    }
    let agrees = |cached: &[Option<GroupKeyOwned>]| {
        cached.iter().zip(key.iter()).all(|(c, k)| match (c, k) {
            (Some(c), Some(k)) => c == k,
            _ => true,
        })
    };
    let mut matches: Vec<usize> = Vec::new();
    if key.iter().all(Option::is_some) {
        let full: Vec<GroupKeyOwned> = key.iter().cloned().map(Option::unwrap).collect();
        matches.extend(cache.index.get(&full).into_iter().flatten().copied());
    } else {
        // An unbound outer value meets every cached value: walk them.
        for (full, rows) in &cache.index {
            let full: Vec<Option<GroupKeyOwned>> = full.iter().cloned().map(Some).collect();
            if agrees(&full) {
                matches.extend(rows.iter().copied());
            }
        }
    }
    matches.extend(
        cache
            .partial
            .iter()
            .filter(|(_, c)| agrees(c))
            .map(|(i, _)| *i),
    );
    Ok(Some(matches))
}

#[async_trait::async_trait]
impl Operator for SqlBlockSource {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }

    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }

    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("graph".into(), self.graph_iri.to_string().into());
        m.insert("lane".into(), "sql_block_pushdown".into());
        m.insert("statements".into(), self.resolved.branches.len().into());
        m
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state == OperatorState::Exhausted {
            return Ok(None);
        }
        if self.resolved.branches.is_empty() && self.left.is_none() {
            self.state = OperatorState::Exhausted;
            return Ok(None);
        }
        // The rows joined here are the outer scope's. One that holds the primary
        // ledger's own terms can bind them by their store ids, which only it can
        // decode: the source's scope reads another ledger, and has no view. A
        // namespace-neutral outer scope hands its rows on decoded.
        let source_ctx;
        let rows_ctx = if ctx.takes_neutral_terms_home() {
            ctx
        } else {
            source_ctx = ctx.with_active_graph(Arc::clone(&self.graph_iri));
            &source_ctx
        };
        loop {
            rows_ctx.checkpoint()?;
            if let Some(left) = &mut self.left {
                if let Some(batch) = left.next_ready() {
                    return Ok(Some(batch));
                }
                self.absorb(rows_ctx, false)?;
            } else if let Some(batch) = self.take_batch(rows_ctx, false)? {
                return Ok(Some(batch));
            }
            if let Some(mut inflight) = self.inflight.take() {
                // A join part emitted goes on before anything else is read,
                // and stops at each output batch, which this loop hands on
                // after its checkpoint.
                if inflight.emitting.is_some() {
                    self.emit_some(&mut inflight, rows_ctx)?;
                    self.inflight = Some(inflight);
                    continue;
                }
                if let Some(branch) = inflight.cached.pop_front() {
                    inflight.emitting = Some(Emitting::Cached {
                        branch,
                        cursor: EmitCursor::default(),
                    });
                    self.inflight = Some(inflight);
                    continue;
                }
                if let Some((group, stream)) = inflight.stream.as_mut() {
                    use futures::StreamExt;
                    match stream.next().await {
                        Some(page) => {
                            let page = page?;
                            let group = group.clone();
                            let mut rows: Vec<(usize, Vec<(VarId, Binding)>)> = Vec::new();
                            for (branch, page) in self.group_pages(&group, page)? {
                                let b = &self.resolved.branches[branch];
                                let outputs = match &self.resolved.union {
                                    Some(u) if group.len() > 1 => &u.renamed[branch],
                                    _ => &b.lowered.outputs,
                                };
                                let batches = b.materializer.split_page(page, outputs)?;
                                let num_rows =
                                    batches.values().next().map(|b| b.num_rows).unwrap_or(0);
                                rows.reserve(num_rows);
                                for i in 0..num_rows {
                                    rows.push((branch, b.materializer.row(&batches, i)?));
                                }
                            }
                            inflight.emitting = Some(Emitting::Page {
                                rows,
                                cursor: EmitCursor::default(),
                            });
                            self.inflight = Some(inflight);
                            continue;
                        }
                        None => {
                            inflight.stream = None;
                        }
                    }
                }
                if let Some((group, keyset)) = inflight.chunks.pop_front() {
                    let plan = self.plan_for_group(&group, keyset);
                    let table_provider = rows_ctx.r2rml_table_provider.ok_or_else(|| {
                        QueryError::InvalidQuery("R2RML table provider not configured".into())
                    })?;
                    let (sql, stream) = table_provider
                        .execute_plan(&rows_ctx.source_id_for(&self.graph_iri), &plan)
                        .await?;
                    rows_ctx.tracker.record_statement(&self.graph_iri, &sql);
                    inflight.stream = Some((group, stream));
                    self.inflight = Some(inflight);
                } else {
                    self.settle(&inflight.child_batch, rows_ctx)?;
                }
                continue;
            }
            if self.child_done {
                if let Some(batch) = self.take_batch(rows_ctx, true)? {
                    return Ok(Some(batch));
                }
                self.state = OperatorState::Exhausted;
                return Ok(None);
            }
            // A join below can hand on a row at a time, and each of its
            // batches would be a statement.
            let window = self
                .outer_goal
                .map_or(ctx.batch_size, |goal| goal.clamp(1, ctx.batch_size));
            match pull_window(&mut self.child, &mut None, window, false, ctx).await? {
                Some(child_batch) => {
                    let child_batch = self.decode_join_iris(child_batch, rows_ctx)?;
                    self.outer_rows += child_batch.len();
                    let outgrown = self.outer_rows > self.resolved.caps.keyset_max_rows;
                    let mut chunks: VecDeque<(Vec<usize>, Option<KeySet>)> = VecDeque::new();
                    let mut joins = Vec::with_capacity(self.resolved.branches.len());
                    let mut seeded: Vec<usize> = Vec::new();
                    let mut cached: VecDeque<usize> = VecDeque::new();
                    for branch in 0..self.resolved.branches.len() {
                        if outgrown && matches!(self.caches[branch], BlockCache::Untried) {
                            self.caches[branch] = self.count_block(branch, rows_ctx).await?;
                        }
                        if let BlockCache::Counted(n) = self.caches[branch] {
                            if self.worth_fetching(n) {
                                self.caches[branch] =
                                    self.fetch_block(branch, n, &child_batch, rows_ctx).await?;
                            }
                        }
                        if let BlockCache::Rows(_) = self.caches[branch] {
                            cached.push_back(branch);
                            joins.push(JoinPlan::Cross);
                            continue;
                        }
                        seeded.push(branch);
                        joins.push(self.build_join_plan(branch, &child_batch, rows_ctx)?);
                    }
                    // Grouped branches seed alike, so one branch's key sets
                    // are the group's, joined to the union once. A branch
                    // no outer row can match contributes nothing.
                    if self.grouped && seeded.len() > 1 {
                        for ks in self.keysets_for(seeded[0], &child_batch, rows_ctx)? {
                            chunks.push_back((seeded.clone(), ks));
                        }
                    } else {
                        for branch in seeded {
                            for ks in self.keysets_for(branch, &child_batch, rows_ctx)? {
                                chunks.push_back((vec![branch], ks));
                            }
                        }
                    }
                    if chunks.is_empty() && cached.is_empty() {
                        self.settle(&child_batch, rows_ctx)?;
                        continue;
                    }
                    self.inflight = Some(InFlight {
                        child_batch,
                        joins,
                        cached,
                        chunks,
                        stream: None,
                        emitting: None,
                    });
                }
                None => self.child_done = true,
            }
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.inflight = None;
        self.pending.clear();
        if let Some(left) = &mut self.left {
            left.clear();
        }
        self.caches
            .iter_mut()
            .for_each(|c| *c = BlockCache::Untried);
        self.state = OperatorState::Closed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn distinct(keys: &[Literal]) -> usize {
        keys.iter()
            .map(|l| SeedKey(vec![l.clone()]))
            .collect::<std::collections::HashSet<_>>()
            .len()
    }

    fn decimal(unscaled: i128, scale: i8) -> Literal {
        Literal::Decimal { unscaled, scale }
    }

    #[test]
    fn one_number_is_one_key_however_it_is_written() {
        assert_eq!(
            distinct(&[
                Literal::Int(420),
                decimal(420, 0),
                decimal(42, -1),
                decimal(42_000, 2),
                Literal::Double(420.0),
            ]),
            1
        );
        assert_eq!(distinct(&[decimal(1, 1), Literal::Double(0.1)]), 1);
        assert_eq!(
            distinct(&[Literal::Int(0), decimal(0, 2), Literal::Double(-0.0)]),
            1
        );
    }

    #[test]
    fn different_values_stay_different_keys() {
        assert_eq!(distinct(&[decimal(1, 1), decimal(11, 2)]), 2);
        // One double, three integers.
        let big = 1i64 << 53;
        assert_eq!(
            distinct(&[
                Literal::Int(big),
                Literal::Int(big + 1),
                Literal::Double(big as f64),
            ]),
            3
        );
        // A template key is text: `1` and `01` are two rows' keys.
        let key = |s: &str| Literal::TemplateKey(s.into());
        assert_eq!(distinct(&[key("1"), key("01"), Literal::Int(1)]), 3);
    }
}
