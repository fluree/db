//! `EXPLAIN ANALYZE`: run a query and measure the operator tree that executes.
//!
//! A [`QueryProfile`] is armed for one query by running the query's future
//! under [`QueryProfile::scope`]. While it is armed:
//!
//! - prepare wraps the operator tree it builds ([`instrument_prepared`]),
//!   once, in [`ProfiledOperator`]s, and records its own elapsed time
//!   (reasoning preparation, rewrites and planning);
//! - an operator that builds an inner tree while it runs (a subquery's body,
//!   a branch, a correlated inner plan) wraps that tree through [`adopt`], so
//!   the measurements are of the inner operators that run, not of a tree
//!   rebuilt for display;
//! - a fast-path stamp is counted on the node whose call made it.
//!
//! Unarmed, none of this runs: the query's operators are its own, with no
//! timer or counter in a batch loop. The one cost is a relaxed load of
//! [`ACTIVE`] where a tree is built and where a fast path stamps.
//!
//! Each node accumulates rows, batches, call counts and **inclusive** elapsed
//! time: a parent's time includes the time it waits on its children. A node
//! is keyed by its parent, its place under it and its operator, so an inner
//! tree rebuilt per input batch accumulates into one node, with
//! `instances` counting the builds. A wrapper keeps its counts locally and
//! merges them into the profile when it is dropped.
//!
//! The scope is carried by the future, re-entered on every poll, so it
//! follows the query across threads; work handed to another task does not
//! carry it, and is folded into the node that awaits it.

use crate::binding::Batch;
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::operator::{BoxedOperator, CountGroup, Operator, RowFact};
use crate::plan_node::{PlanEdgeRel, PlanNode};
use crate::sort::SortSpec;
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_core::clock::Instant;
use serde_json::{json, Map, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

/// Profiles armed in this process. Zero keeps every check here to one load.
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static SCOPE: RefCell<Option<Scope>> = const { RefCell::new(None) };
}

/// A node of a profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeId(u32);

/// Where a node sits under its parent: a child the planner built, or a tree
/// the parent built while it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Edge {
    Planned(PlanEdgeRel),
    Runtime,
}

impl Edge {
    fn label(self) -> &'static str {
        match self {
            Edge::Planned(PlanEdgeRel::Child) => "child",
            Edge::Planned(PlanEdgeRel::Fallback) => "fallback",
            Edge::Planned(PlanEdgeRel::Conditional) => "conditional",
            Edge::Runtime => "runtime",
        }
    }
}

#[derive(Clone)]
struct Scope {
    profile: Arc<QueryProfile>,
    node: Option<NodeId>,
}

fn current_scope() -> Option<Scope> {
    if ACTIVE.load(Ordering::Relaxed) == 0 {
        return None;
    }
    SCOPE.with(|s| s.borrow().clone())
}

/// A future run with `scope` entered on every poll.
struct Scoped<F> {
    scope: Option<Scope>,
    fut: F,
}

impl<F: Future + Unpin> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        struct Restore(Option<Scope>);
        impl Drop for Restore {
            fn drop(&mut self) {
                let previous = self.0.take();
                SCOPE.with(|s| *s.borrow_mut() = previous);
            }
        }
        let this = &mut *self;
        let entered = this.scope.clone();
        let _restore = Restore(SCOPE.with(|s| s.replace(entered)));
        Pin::new(&mut this.fut).poll(cx)
    }
}

/// Per-node measurements. Times are inclusive of children.
#[derive(Debug, Default, Clone, Copy)]
struct NodeStats {
    opens: u64,
    open: Duration,
    next_calls: u64,
    next: Duration,
    batches: u64,
    rows: u64,
    count_drains: u64,
    count_drained: u64,
    grouped_drains: u64,
    groups: u64,
    drain: Duration,
    drained_rows: u64,
}

impl NodeStats {
    fn add(&mut self, o: &NodeStats) {
        self.opens += o.opens;
        self.open += o.open;
        self.next_calls += o.next_calls;
        self.next += o.next;
        self.batches += o.batches;
        self.rows += o.rows;
        self.count_drains += o.count_drains;
        self.count_drained += o.count_drained;
        self.grouped_drains += o.grouped_drains;
        self.groups += o.groups;
        self.drain += o.drain;
        self.drained_rows += o.drained_rows;
    }
}

struct NodeRecord {
    parent: Option<NodeId>,
    edge: Edge,
    op: String,
    est_rows: Option<usize>,
    details: Map<String, Value>,
    runtime_details: Option<Map<String, Value>>,
    instances: u64,
    stats: NodeStats,
    fast_paths: BTreeMap<(&'static str, &'static str), u64>,
}

#[derive(Default)]
struct Registry {
    nodes: Vec<NodeRecord>,
    index: HashMap<(Option<NodeId>, u32, Edge, String), NodeId>,
    prepare: Duration,
    prepares: u64,
    /// Stamps made outside any node: by the planner's gates.
    prepare_fast_paths: BTreeMap<(&'static str, &'static str), u64>,
}

/// The measurements of one query's execution. See the [module docs](self).
pub struct QueryProfile {
    registry: Mutex<Registry>,
}

impl QueryProfile {
    /// A profile, armed until it is dropped.
    pub fn new() -> Arc<Self> {
        ACTIVE.fetch_add(1, Ordering::Relaxed);
        Arc::new(Self {
            registry: Mutex::new(Registry::default()),
        })
    }

    /// Run `fut` with this profile armed.
    pub async fn scope<F: Future>(self: &Arc<Self>, fut: F) -> F::Output {
        Scoped {
            scope: Some(Scope {
                profile: Arc::clone(self),
                node: None,
            }),
            fut: Box::pin(fut),
        }
        .await
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The node `op` measures into, and whether `op` is its first instance.
    fn node(
        &self,
        parent: Option<NodeId>,
        slot: u32,
        edge: Edge,
        op: &dyn Operator,
    ) -> (NodeId, bool) {
        let name = op.op_name();
        let mut reg = self.lock();
        let key = (parent, slot, edge, name);
        if let Some(&id) = reg.index.get(&key) {
            reg.nodes[id.0 as usize].instances += 1;
            return (id, false);
        }
        let id = NodeId(reg.nodes.len() as u32);
        reg.nodes.push(NodeRecord {
            parent,
            edge,
            op: key.3.clone(),
            est_rows: op.estimated_rows(),
            details: op.plan_details(),
            runtime_details: None,
            instances: 1,
            stats: NodeStats::default(),
            fast_paths: BTreeMap::new(),
        });
        reg.index.insert(key, id);
        (id, true)
    }

    fn merge(&self, id: NodeId, stats: &NodeStats, runtime_details: Option<Map<String, Value>>) {
        let mut reg = self.lock();
        let node = &mut reg.nodes[id.0 as usize];
        node.stats.add(stats);
        if runtime_details.is_some() {
            node.runtime_details = runtime_details;
        }
    }

    fn record_prepare(&self, elapsed: Duration) {
        let mut reg = self.lock();
        reg.prepare += elapsed;
        reg.prepares += 1;
    }

    /// The time the query's top-level prepares took.
    pub fn prepare(&self) -> Duration {
        self.lock().prepare
    }

    /// The measured tree, roots first: one per prepare run under the profile
    /// at the top, and trees a prepare built inside a running operator under
    /// that operator.
    pub fn report(&self) -> Value {
        let reg = self.lock();
        let mut children: HashMap<Option<NodeId>, Vec<usize>> = HashMap::new();
        for (i, n) in reg.nodes.iter().enumerate() {
            children.entry(n.parent).or_default().push(i);
        }
        fn render(
            reg: &Registry,
            children: &HashMap<Option<NodeId>, Vec<usize>>,
            i: usize,
        ) -> Value {
            let n = &reg.nodes[i];
            let s = &n.stats;
            let mut node = Map::new();
            node.insert("id".into(), json!(i));
            node.insert("op".into(), json!(n.op));
            node.insert("edge".into(), json!(n.edge.label()));
            // The operator's own heuristic; the planner's step estimate is
            // `details.estimate`.
            if let Some(est) = n.est_rows {
                node.insert("operator-est-rows".into(), json!(est));
            }
            if !n.details.is_empty() {
                node.insert("details".into(), Value::Object(n.details.clone()));
            }
            if let Some(rt) = &n.runtime_details {
                node.insert("runtime-details".into(), Value::Object(rt.clone()));
            }
            node.insert("instances".into(), json!(n.instances));
            node.insert("executed".into(), json!(s.opens > 0));
            let ms = |d: Duration| (d.as_secs_f64() * 1e6).round() / 1e3;
            let mut actual = Map::new();
            actual.insert(
                "counts".into(),
                json!("cumulative over opens and instances"),
            );
            actual.insert("rows".into(), json!(s.rows + s.drained_rows));
            if s.opens > 1 {
                actual.insert(
                    "rows-per-open".into(),
                    json!(
                        ((s.rows + s.drained_rows) as f64 / s.opens as f64 * 10.0).round() / 10.0
                    ),
                );
            }
            actual.insert("batches".into(), json!(s.batches));
            actual.insert("opens".into(), json!(s.opens));
            actual.insert("next-calls".into(), json!(s.next_calls));
            if s.count_drains > 0 {
                actual.insert(
                    "count-drains".into(),
                    json!({"calls": s.count_drains, "answered": s.count_drained}),
                );
            }
            if s.grouped_drains > 0 {
                actual.insert(
                    "grouped-count-drains".into(),
                    json!({"calls": s.grouped_drains, "groups": s.groups}),
                );
            }
            actual.insert(
                "inclusive-ms".into(),
                json!({
                    "open": ms(s.open),
                    "next": ms(s.next),
                    "drain": ms(s.drain),
                    "total": ms(s.open + s.next + s.drain),
                }),
            );
            node.insert("actual".into(), Value::Object(actual));
            if !n.fast_paths.is_empty() {
                node.insert("fast-paths".into(), fast_paths_json(&n.fast_paths));
            }
            if let Some(kids) = children.get(&Some(NodeId(i as u32))) {
                node.insert(
                    "children".into(),
                    Value::Array(kids.iter().map(|&k| render(reg, children, k)).collect()),
                );
            }
            Value::Object(node)
        }
        let roots: Vec<Value> = children
            .get(&None)
            .map(|r| r.iter().map(|&i| render(&reg, &children, i)).collect())
            .unwrap_or_default();
        let mut out = json!({
            "prepare-ms": (reg.prepare.as_secs_f64() * 1e6).round() / 1e3,
            "prepares": reg.prepares,
            "roots": roots,
        });
        if !reg.prepare_fast_paths.is_empty() {
            out["prepare-fast-paths"] = fast_paths_json(&reg.prepare_fast_paths);
        }
        out
    }
}

fn fast_paths_json(counts: &BTreeMap<(&'static str, &'static str), u64>) -> Value {
    Value::Array(
        counts
            .iter()
            .map(|((site, outcome), count)| json!({"site": site, "outcome": outcome, "count": count}))
            .collect(),
    )
}

impl Drop for QueryProfile {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Wrap `op` and, recursively, every child it exposes through
/// [`Operator::children_mut`].
fn instrument(
    mut op: BoxedOperator,
    profile: &Arc<QueryProfile>,
    parent: Option<NodeId>,
    slot: u32,
    edge: Edge,
) -> BoxedOperator {
    // A tree a running operator adopted while it was built is measured where
    // that operator put it.
    if op.is_profiled() {
        return op;
    }
    let (id, first) = profile.node(parent, slot, edge, op.as_ref());
    // Each child's edge is the one `plan_children` gives that same object,
    // matched by address rather than by position, so the two lists cannot
    // drift apart unnoticed.
    let rels: Vec<(*const (), PlanEdgeRel)> = op
        .plan_children()
        .iter()
        .map(|c| (operator_addr(c.op), c.rel))
        .collect();
    // A repeat instance measures into the node its first one described.
    let planned = first.then(|| op.plan_details());
    // Named for the assertion below, which a release build still compiles.
    let op_name = if cfg!(debug_assertions) {
        op.op_name()
    } else {
        String::new()
    };
    for (i, child) in op.children_mut().into_iter().enumerate() {
        let addr = operator_addr(child.as_ref());
        let rel = rels.iter().find(|(a, _)| *a == addr).map(|(_, rel)| *rel);
        // An operator that describes itself without `plan_children` lists
        // none; one that lists some must list every child it hands out.
        debug_assert!(
            rel.is_some() || rels.is_empty(),
            "{op_name}: child {i} of children_mut is not in plan_children"
        );
        let edge = Edge::Planned(rel.unwrap_or(PlanEdgeRel::Child));
        let taken = std::mem::replace(child, Box::new(crate::seed::EmptyOperator::new()));
        *child = instrument(taken, profile, Some(id), i as u32, edge);
    }
    Box::new(ProfiledOperator {
        inner: op,
        id,
        profile: Arc::clone(profile),
        planned,
        runtime_details: None,
        stats: NodeStats::default(),
    })
}

/// The address of the operator object, for matching one operator reached
/// through two lists.
fn operator_addr(op: &dyn Operator) -> *const () {
    op as *const dyn Operator as *const ()
}

/// Slots for the subquery clauses (`EXISTS`, pattern comprehensions) of one
/// expression, numbered in the order a walk of it reaches them: the inner
/// trees two clauses build stay two nodes even when their roots are the same
/// operator, and one clause rebuilt per row stays one node. The top bits keep
/// them apart from the small fixed slots (a branch index, 0) and from each
/// other's kind.
pub(crate) struct ClauseSlots {
    next: AtomicU32,
    tag: u32,
}

impl ClauseSlots {
    const TAGS: u32 = 0b11 << 30;

    /// For the clauses an expression resolves once per row.
    pub(crate) fn per_row() -> Self {
        Self {
            next: AtomicU32::new(0),
            tag: 0b10 << 30,
        }
    }

    /// For the clauses an expression resolves once per batch.
    pub(crate) fn per_batch() -> Self {
        Self {
            next: AtomicU32::new(0),
            tag: Self::TAGS,
        }
    }

    /// The next clause's slot.
    pub(crate) fn next(&self) -> u32 {
        self.tag | (self.next.fetch_add(1, Ordering::Relaxed) & !Self::TAGS)
    }
}

/// Prepare's hook: when a profile is armed, record how long a top-level
/// prepare took and wrap the tree it built. Unarmed, `op` is returned as
/// built.
pub(crate) fn instrument_prepared(op: BoxedOperator, elapsed: Duration) -> BoxedOperator {
    let Some(scope) = current_scope() else {
        return op;
    };
    if scope.node.is_none() {
        scope.profile.record_prepare(elapsed);
    }
    let slot = scope.node.map_or(0, |_| u32::MAX);
    let edge = if scope.node.is_some() {
        Edge::Runtime
    } else {
        Edge::Planned(PlanEdgeRel::Child)
    };
    instrument(op, &scope.profile, scope.node, slot, edge)
}

/// An inner tree an operator built while it runs, for the operator's place
/// `slot` (a branch index, or 0): wrapped under that operator when a profile
/// is armed and the build runs inside a measured operator, returned as built
/// otherwise.
pub(crate) fn adopt(op: BoxedOperator, slot: u32) -> BoxedOperator {
    match current_scope() {
        Some(Scope {
            profile,
            node: Some(node),
        }) => instrument(op, &profile, Some(node), slot, Edge::Runtime),
        _ => op,
    }
}

/// Count a fast-path stamp on the node whose call made it, or on the
/// profile's prepare when no node's call did.
#[inline]
pub(crate) fn note_fast_path(site: &'static str, outcome: &'static str) {
    if ACTIVE.load(Ordering::Relaxed) == 0 {
        return;
    }
    if let Some(Scope { profile, node }) = current_scope() {
        let mut reg = profile.lock();
        let counts = match node {
            Some(id) => &mut reg.nodes[id.0 as usize].fast_paths,
            None => &mut reg.prepare_fast_paths,
        };
        *counts.entry((site, outcome)).or_default() += 1;
    }
}

/// An operator measured for a [`QueryProfile`]. Transparent: every call is
/// forwarded to the operator it wraps, which plans, describes and drains as
/// it would unwrapped.
struct ProfiledOperator {
    inner: BoxedOperator,
    id: NodeId,
    profile: Arc<QueryProfile>,
    /// What the operator planned, kept by its node's first instance only:
    /// a repeat instance reports into the node that one described.
    planned: Option<Map<String, Value>>,
    runtime_details: Option<Map<String, Value>>,
    stats: NodeStats,
}

impl ProfiledOperator {
    fn scope(&self) -> Option<Scope> {
        Some(Scope {
            profile: Arc::clone(&self.profile),
            node: Some(self.id),
        })
    }

    /// What the operator reports once it has decided at `open()`, when that
    /// differs from what it planned.
    fn capture_runtime_details(&mut self) {
        let Some(planned) = self.planned.take() else {
            return;
        };
        let now = self.inner.plan_details();
        if now != planned {
            self.runtime_details = Some(now);
        }
    }
}

impl Drop for ProfiledOperator {
    fn drop(&mut self) {
        self.profile
            .merge(self.id, &self.stats, self.runtime_details.take());
    }
}

// A method left to its default here would differ from the wrapped operator's
// only when a profile is armed, so every one is forwarded, and a new one is a
// lint error until it is.
#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl Operator for ProfiledOperator {
    fn schema(&self) -> &[VarId] {
        self.inner.schema()
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let start = Instant::now();
        let scope = self.scope();
        let result = Scoped {
            scope,
            fut: self.inner.open(ctx),
        }
        .await;
        self.stats.opens += 1;
        self.stats.open += start.elapsed();
        if result.is_ok() {
            self.capture_runtime_details();
        }
        result
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        let start = Instant::now();
        let scope = self.scope();
        let result = Scoped {
            scope,
            fut: self.inner.next_batch(ctx),
        }
        .await;
        self.stats.next_calls += 1;
        self.stats.next += start.elapsed();
        if let Ok(Some(batch)) = &result {
            self.stats.batches += 1;
            self.stats.rows += batch.len() as u64;
        }
        result
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn estimated_rows(&self) -> Option<usize> {
        self.inner.estimated_rows()
    }

    fn is_identity_seed(&self) -> bool {
        self.inner.is_identity_seed()
    }

    fn bound_in_every_row(&self) -> Option<Vec<VarId>> {
        self.inner.bound_in_every_row()
    }

    fn take_distinct_input(&mut self) -> Option<BoxedOperator> {
        self.inner.take_distinct_input()
    }

    async fn drain_count(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<u64>> {
        let start = Instant::now();
        let scope = self.scope();
        let result = Scoped {
            scope,
            fut: self.inner.drain_count(ctx),
        }
        .await;
        self.stats.count_drains += 1;
        self.stats.drain += start.elapsed();
        if let Ok(Some(n)) = &result {
            self.stats.count_drained += 1;
            self.stats.drained_rows += n;
        }
        result
    }

    async fn drain_grouped_count(
        &mut self,
        ctx: &ExecutionContext<'_>,
        group_vars: &[VarId],
        bound_vars: &[VarId],
    ) -> Result<Option<Vec<CountGroup>>> {
        let start = Instant::now();
        let scope = self.scope();
        let result = Scoped {
            scope,
            fut: self.inner.drain_grouped_count(ctx, group_vars, bound_vars),
        }
        .await;
        self.stats.grouped_drains += 1;
        self.stats.drain += start.elapsed();
        if let Ok(Some(groups)) = &result {
            self.stats.groups += groups.len() as u64;
            self.stats.drained_rows += groups.iter().map(|g| g.count).sum::<u64>();
        }
        result
    }

    fn set_row_budget(&mut self, budget: usize) {
        self.inner.set_row_budget(budget);
    }

    fn set_topk(&mut self, ordering: &[SortSpec], k: usize) {
        self.inner.set_topk(ordering, k);
    }

    fn set_distinct(&mut self, vars: &[VarId]) {
        self.inner.set_distinct(vars);
    }

    fn record_row_facts(&mut self) -> bool {
        self.inner.record_row_facts()
    }

    fn take_row_facts(&mut self) -> Option<Vec<RowFact>> {
        self.inner.take_row_facts()
    }

    fn op_name(&self) -> String {
        self.inner.op_name()
    }

    fn plan_details(&self) -> Map<String, Value> {
        self.inner.plan_details()
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        self.inner.plan_children()
    }

    fn children_mut(&mut self) -> Vec<&mut BoxedOperator> {
        self.inner.children_mut()
    }

    fn describe(&self) -> PlanNode {
        self.inner.describe()
    }

    fn is_profiled(&self) -> bool {
        true
    }

    fn set_step_estimate(&mut self, estimate: crate::plan_node::StepEstimate) -> bool {
        self.inner.set_step_estimate(estimate)
    }
}
