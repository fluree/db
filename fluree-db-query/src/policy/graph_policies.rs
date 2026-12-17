//! The view policies of one ledger's graphs.

use std::sync::Arc;

use fluree_db_core::GraphId;

use super::QueryPolicyEnforcer;

/// The view policy that governs each graph of one ledger, for a query on a
/// view of that ledger whose config governs some of its graphs apart from the
/// view's own.
///
/// A graph the ledger governs apart is listed with its own policy, `None`
/// where it has none and is read unfiltered. Every other graph is read under
/// the view's. One table per query, so a `GRAPH` scope resolves its policy
/// from the query's view however deeply it is nested.
#[derive(Clone)]
pub struct GraphPolicies {
    view: Option<Arc<QueryPolicyEnforcer>>,
    own: Vec<(GraphId, Option<Arc<QueryPolicyEnforcer>>)>,
}

impl GraphPolicies {
    /// Policies for a ledger whose view runs under `view`.
    pub fn of_view(view: Option<Arc<QueryPolicyEnforcer>>) -> Self {
        Self {
            view,
            own: Vec::new(),
        }
    }

    /// Read graph `g_id` under `enforcer`, its own policy.
    pub fn with_graph(mut self, g_id: GraphId, enforcer: Option<Arc<QueryPolicyEnforcer>>) -> Self {
        match self.own.iter_mut().find(|(g, _)| *g == g_id) {
            Some(entry) => entry.1 = enforcer,
            None => self.own.push((g_id, enforcer)),
        }
        self
    }

    /// Whether every graph is read under the view's policy.
    pub fn is_uniform(&self) -> bool {
        self.own.is_empty()
    }

    /// The policy that governs a read of graph `g_id`.
    pub fn of(&self, g_id: GraphId) -> Option<&Arc<QueryPolicyEnforcer>> {
        match self.own.iter().find(|(g, _)| *g == g_id) {
            Some((_, own)) => own.as_ref(),
            None => self.view.as_ref(),
        }
    }

    /// The own policy of each graph the ledger governs apart.
    pub fn own(&self) -> impl Iterator<Item = Option<&Arc<QueryPolicyEnforcer>>> {
        self.own.iter().map(|(_, enforcer)| enforcer.as_ref())
    }

    /// Whether a policy that filters governs any of these graphs.
    pub fn restricts(&self) -> bool {
        std::iter::once(self.view.as_ref())
            .chain(self.own())
            .flatten()
            .any(|enforcer| !enforcer.is_root())
    }

    /// These policies for a query that reads reasoned facts
    /// ([`QueryPolicyEnforcer::for_reasoned_view`]).
    pub fn for_reasoned_view(&self) -> Self {
        let reasoned = |enforcer: &Arc<QueryPolicyEnforcer>| Arc::new(enforcer.for_reasoned_view());
        Self {
            view: self.view.as_ref().map(reasoned),
            own: self
                .own
                .iter()
                .map(|(g_id, enforcer)| (*g_id, enforcer.as_ref().map(reasoned)))
                .collect(),
        }
    }
}

impl std::fmt::Debug for GraphPolicies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphPolicies")
            .field("view", &self.view.is_some())
            .field(
                "own",
                &self.own.iter().map(|(g_id, _)| *g_id).collect::<Vec<_>>(),
            )
            .finish()
    }
}
