//! Temporal mode for query planning.
//!
//! [`TemporalMode`] captures whether a query is asking about *current state*
//! (the snapshot at `to_t`, with retracts already applied) or *history*
//! (the full event stream of asserts and retracts in `[from_t, to_t]`).
//!
//! This is a **planning input**, not a runtime flag. The mode is detected
//! at the dataset/view layer (see `view::dataset::is_history_mode`) and
//! threaded into the planner via [`PlanningContext`]. The planner picks
//! mode-specific operators at construction time; operators do not branch
//! on temporal mode at runtime.
//!
//! Two source-of-truth sites for the underlying decision stay where they
//! are:
//! - `view/dataset.rs::is_history_mode()` — derives the mode from the
//!   dataset spec (two endpoints to the same ledger with explicit times).
//! - `core/query_bounds.rs::QueryBounds::history_mode` and
//!   `RangeOptions::history_mode` — published parameters for the
//!   `range_with_overlay` core API, below the planner.

use crate::binding::UnmatchedOptional;
use crate::index_scope::ScopeKind;

/// Whether a query is evaluating current state or full history.
///
/// History queries return the merged stream of assert + retract events
/// across `[from_t, to_t]` with explicit `op` on each emitted binding.
/// Current-state queries collapse retracts and emit only the live state
/// at `to_t`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub enum TemporalMode {
    /// Snapshot query at `to_t`. Retracts are applied; emitted bindings
    /// have no `op`. This is the default for all non-history queries.
    #[default]
    Current,
    /// Full history range `[from_t, to_t]`. Asserts and retracts are
    /// preserved with explicit `op` on each emitted binding.
    History,
}

impl TemporalMode {
    /// Returns `true` for [`TemporalMode::History`].
    #[inline]
    pub const fn is_history(self) -> bool {
        matches!(self, TemporalMode::History)
    }

    /// Returns `true` for [`TemporalMode::Current`].
    #[inline]
    pub const fn is_current(self) -> bool {
        matches!(self, TemporalMode::Current)
    }
}

/// Planning-time context threaded through the operator-tree builder.
///
/// Carries decisions that must be made once at planning and captured at
/// operator construction — never read again at runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub struct PlanningContext {
    /// Temporal mode for this query.
    pub mode: TemporalMode,
    /// Whether the prepare caller has vouched that *semantic* stats-based
    /// rewrites (e.g. eliding a provably-redundant `rdf:type` filter) are sound
    /// for this execution. It is **only** set when the caller knows the query is
    /// current-state, against a single stats domain (one ledger — not a
    /// multi-ledger dataset), and under root policy (no visibility layer that
    /// could hide `rdf:type` differently than the predicate it is proven
    /// redundant against). Defaults to `false`, so any path that does not
    /// explicitly opt in is safe. Folded into `StatsView::class_coverage_trustworthy`
    /// and the stats-cache key so a trusted view is never reused for a
    /// non-vouched (policy / dataset) execution at the same overlay epoch.
    pub allow_semantic_elision: bool,
    /// Whether the query runs against a dataset whose default graph is the
    /// union of **two or more** graphs (a SPARQL `FROM`-derived default union).
    /// When set, the default union is an RDF merge (a *set*), not a bag
    /// (SPARQL §13.2): the [`DatasetOperator`](crate::dataset_operator)
    /// deduplicates emitted triples across members, and the planner both forces
    /// `EmitMask::ALL` on the first scan (so a pruned column can't collapse
    /// distinct triples) and declines the fused count/aggregate fast paths
    /// (which assume bag cardinality over the union). Only ever `true` in
    /// current mode — history datasets keep per-event (assert/retract) rows.
    pub multi_default_graph: bool,
    /// Whether the default graph is a union of two or more graphs, in any mode
    /// (unlike [`Self::multi_default_graph`]). An annotated edge then reads its
    /// base edge and its link one member at a time, so the two come from the
    /// same graph.
    pub default_graph_union: bool,
    /// How many graphs the query's default graph reads ([`ScopeKind::of`]):
    /// the planner's twin of [`ExecutionContext::scope_kind`], from the same
    /// definition. A plan choice that reads one graph (the fused fast paths,
    /// the partitioned GROUP BY) is made only under [`ScopeKind::One`], and
    /// each has a runtime gate on the same definition that falls back. A
    /// choice that also needs the graph's binary index and has no fallback
    /// (the geo index search) gates on [`Self::reads_one_graph_index`].
    ///
    /// [`ScopeKind::None`] when the planner was never given its scope
    /// ([`Self::with_dataset_scope`]), so such a plan reads no index.
    ///
    /// [`ExecutionContext::scope_kind`]: crate::context::ExecutionContext::scope_kind
    pub index_scope_kind: ScopeKind,
    /// What the query's default graph is made of ([`DefaultGraphShape::of`]),
    /// for a reader that runs over one graph: datalog rules.
    pub default_graph: DefaultGraphShape,
    /// Whether the query's dataset spans ledgers. Such a dataset reads every
    /// scope over another ledger than the primary through the range scan, and
    /// [`Self::reads_one_graph_index`] is false whatever its default graph:
    /// the lane that asks (the geo search) has no fallback, and its rewrite
    /// reaches `GRAPH` bodies.
    pub spans_ledgers: bool,
    /// What an unmatched OPTIONAL binds its optional-only variables to — the
    /// surface language's null semantics. Folded in from `Query` at the plan
    /// root; defaults to SPARQL's `Unbound`.
    pub unmatched_optional: UnmatchedOptional,
    /// Desired output prefix of a streaming join block. This is a startup-cost
    /// hint, never a cap on input or output rows. Unlike a source row budget,
    /// it remains useful through DISTINCT and FILTER. Blocking query modifiers
    /// must clear it because they need the complete input.
    pub row_goal: Option<usize>,
    /// The row order this query's graph-source table scans owe it. Deterministic
    /// unless the query root has shown that no LIMIT or OFFSET anywhere in the
    /// query can observe scan order (see `build_operator_tree`).
    pub scan_order: crate::r2rml::ScanOrder,
}

/// What a query's default graph is made of, for a reader that runs over one
/// graph of one ledger (datalog rules), which can read it faithfully only when
/// it is [`One`](Self::One).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub enum DefaultGraphShape {
    /// One graph: the ledger's own default graph, or a dataset's single
    /// default-graph member.
    #[default]
    One,
    /// Two or more graphs merged: several ledgers or graphs in `from`, or a
    /// ledger's union default graph.
    Several,
    /// No default graph: the dataset names only named graphs, this many.
    OnlyNamed(usize),
}

impl DefaultGraphShape {
    /// Whether rules that run over one graph read this default graph whole:
    /// it is one graph, or there is none and at most one named graph, which
    /// the rules run over and the query reads under `GRAPH`.
    pub fn rules_read_it_whole(self) -> bool {
        matches!(self, Self::One | Self::OnlyNamed(0 | 1))
    }

    /// The shape of the default graph a query over `dataset` reads (`None`:
    /// the ledger's own default graph).
    pub fn of(dataset: Option<&crate::dataset::DataSet<'_>>) -> Self {
        let Some(dataset) = dataset else {
            return Self::One;
        };
        match dataset.default_graphs().len() {
            0 => Self::OnlyNamed(dataset.named_graph_count()),
            1 => Self::One,
            _ => Self::Several,
        }
    }
}

impl PlanningContext {
    /// Construct a planning context for a current-state query.
    #[inline]
    pub const fn current() -> Self {
        Self {
            mode: TemporalMode::Current,
            allow_semantic_elision: false,
            multi_default_graph: false,
            default_graph_union: false,
            index_scope_kind: ScopeKind::None,
            default_graph: DefaultGraphShape::One,
            spans_ledgers: false,
            unmatched_optional: UnmatchedOptional::Unbound,
            row_goal: None,
            scan_order: crate::r2rml::ScanOrder::Deterministic,
        }
    }

    /// Construct a planning context for a history-range query.
    #[inline]
    pub const fn history() -> Self {
        Self {
            mode: TemporalMode::History,
            allow_semantic_elision: false,
            multi_default_graph: false,
            default_graph_union: false,
            index_scope_kind: ScopeKind::None,
            default_graph: DefaultGraphShape::One,
            spans_ledgers: false,
            unmatched_optional: UnmatchedOptional::Unbound,
            row_goal: None,
            scan_order: crate::r2rml::ScanOrder::Deterministic,
        }
    }

    /// Vouch (or not) that semantic stats-based rewrites are sound for this
    /// execution. See [`Self::allow_semantic_elision`]. History plans never
    /// allow it regardless, so this is a no-op in history mode.
    #[inline]
    pub const fn with_semantic_elision(mut self, allow: bool) -> Self {
        self.allow_semantic_elision = allow && self.mode.is_current();
        self
    }

    /// Record that the default graph is a `>= 2`-member union (see
    /// [`Self::multi_default_graph`]). No-op in history mode, which keeps the
    /// multi-`FROM` default union a BAG — the one place it is not a set:
    /// history rows carry per-event assert/retract provenance the dedup key
    /// deliberately ignores, so a triple present in two members yields one row
    /// per member's event stream (user-facing corollary: `COUNT(*)` over a
    /// multi-`FROM` history query counts per member, not per merged triple).
    #[inline]
    pub const fn with_multi_default_graph(mut self, multi: bool) -> Self {
        self.multi_default_graph = multi && self.mode.is_current();
        self.default_graph_union = multi;
        self
    }

    /// Plan for the query's default graph over `dataset` (`None`: the
    /// ledger's own default graph): [`Self::multi_default_graph`] when it has
    /// two or more members, and [`Self::index_scope_kind`] by the one
    /// definition the runtime uses. Every entry point that runs a query over a
    /// dataset plans through this.
    pub fn with_dataset_scope(self, dataset: Option<&crate::dataset::DataSet<'_>>) -> Self {
        let mut planning =
            self.with_multi_default_graph(dataset.is_some_and(|ds| ds.default_graphs().len() >= 2));
        planning.index_scope_kind = ScopeKind::of(&crate::dataset::ActiveGraph::Default, dataset);
        planning.default_graph = DefaultGraphShape::of(dataset);
        planning.spans_ledgers =
            dataset.is_some_and(crate::dataset::DataSet::spans_multiple_ledgers);
        planning
    }

    /// Whether a plan choice that reads one graph's binary index and has no
    /// fallback without it may be made: the default graph is one graph, the
    /// dataset does not span ledgers, and the query runs with a store
    /// (`has_store`, the store the planner was given). The same definition as
    /// the runtime's [`ExecutionContext::has_binary_store`]
    /// ([`ScopeKind::reads_one_graph_index`]), so such a lane is planned only
    /// where it can run.
    ///
    /// [`ExecutionContext::has_binary_store`]: crate::context::ExecutionContext::has_binary_store
    pub fn reads_one_graph_index(&self, has_store: bool) -> bool {
        // A dataset that spans ledgers keeps the geo search off in every
        // scope: its rewrite reaches `GRAPH` bodies over other ledgers.
        self.index_scope_kind.reads_one_graph_index(
            has_store,
            crate::index_scope::ScopeTerms::of(!self.spans_ledgers),
        )
    }

    /// Set the surface language's OPTIONAL null semantics (see
    /// [`Self::unmatched_optional`]).
    #[inline]
    pub const fn with_unmatched_optional(mut self, unmatched: UnmatchedOptional) -> Self {
        self.unmatched_optional = unmatched;
        self
    }

    pub(crate) const fn with_row_goal(mut self, goal: Option<usize>) -> Self {
        self.row_goal = goal;
        self
    }

    pub(crate) const fn with_scan_order(mut self, order: crate::r2rml::ScanOrder) -> Self {
        self.scan_order = order;
        self
    }

    /// Returns the temporal mode.
    #[inline]
    pub const fn mode(self) -> TemporalMode {
        self.mode
    }

    /// Returns `true` if this is a history-mode plan.
    #[inline]
    pub const fn is_history(self) -> bool {
        self.mode.is_history()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A plan that was never given its scope reads no index; the scope of a
    /// ledger's own default graph is one graph.
    #[test]
    fn a_plan_without_its_scope_reads_no_index() {
        for planning in [PlanningContext::current(), PlanningContext::history()] {
            assert_eq!(planning.index_scope_kind, ScopeKind::None);
            assert!(!planning.reads_one_graph_index(true));
            let scoped = planning.with_dataset_scope(None);
            assert_eq!(scoped.index_scope_kind, ScopeKind::One);
            assert!(scoped.reads_one_graph_index(true));
        }
    }
}
