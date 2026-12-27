//! The policy that governs each graph of a view's ledger.
//!
//! A view is built for one graph and carries that graph's policy. A ledger's
//! config can govern another graph apart from it (`f:graphOverrides`), so a
//! reader that moves a view to another graph of its ledger cannot take the
//! view's policy along. Every such reader asks here: a `FROM` within a view,
//! a `GRAPH` scope, a graph variable, the union default graph, and the raw
//! graph-source entry points.

use std::borrow::Cow;
use std::sync::Arc;

use fluree_db_core::ledger_config::LedgerConfig;
use fluree_db_core::{GraphId, LedgerSnapshot, DEFAULT_GRAPH_ID};
use fluree_db_query::context::{single_ledger_graph, SingleLedgerGraph};
use fluree_db_query::ir::{GraphReads, Query};
use fluree_db_query::{GraphPolicies, QueryPolicyEnforcer};

use crate::config_resolver::policy_override_of;
use crate::view::{DataSetDb, GraphDb};
use crate::{Fluree, Result};

/// The name a ledger's config knows graph `g_id` by: `None` for the default
/// graph.
pub(crate) fn config_graph_iri(snapshot: &LedgerSnapshot, g_id: GraphId) -> Option<&str> {
    if g_id == DEFAULT_GRAPH_ID {
        None
    } else {
        snapshot.graph_registry.iri_for_graph_id(g_id)
    }
}

/// Which graphs of a view's ledger a reader moves the view to.
#[derive(Clone, Copy)]
pub(crate) enum LedgerGraphs<'q> {
    /// Those `query` can read: each `GRAPH <iri>` it names, or every user
    /// graph when it reads one no name lists or reads the union default
    /// graph.
    ReadBy(&'q Query),
    /// Every user graph.
    All,
}

fn governs_a_graph_apart(config: &LedgerConfig) -> bool {
    config
        .graph_overrides
        .iter()
        .any(|graph| graph.policy.is_some() || graph.reasoning.is_some() || graph.live.is_some())
}

/// Whether `view` already shows that one policy, its own, governs every
/// graph of its ledger: a view no policy was applied to, one a caller set a
/// policy on directly, a graph source, or a ledger whose attached config
/// governs no graph apart.
///
/// Every query asks this, so it reads only what the view holds. The work
/// behind it is boxed where it is awaited, which keeps it out of the future
/// of a query that never needs it.
fn governed_alike(view: &GraphDb) -> bool {
    view.governance().is_none()
        || view.graph_source_id.is_some()
        || view.over_graph_source
        || (view.config_is_resolved()
            && !view
                .ledger_config
                .as_deref()
                .is_some_and(governs_a_graph_apart))
}

impl Fluree {
    /// `view` with its ledger's config attached, when a request's policy was
    /// applied to it and that config governs some graph apart from the rest.
    /// `None` when one policy governs every graph of the ledger
    /// ([`governed_alike`]).
    async fn governed_apart<'v>(
        &self,
        view: &'v GraphDb,
    ) -> Result<Option<(Cow<'v, GraphDb>, Arc<LedgerConfig>)>> {
        if governed_alike(view) {
            return Ok(None);
        }
        let view = if view.config_is_resolved() {
            Cow::Borrowed(view)
        } else {
            Cow::Owned(Box::pin(self.resolve_and_attach_config(view.clone())).await?)
        };
        let config = view
            .ledger_config
            .as_ref()
            .filter(|config| governs_a_graph_apart(config));
        Ok(config.cloned().map(|config| (view, config)))
    }

    /// `view` moved to graph `g_id` of its ledger, under the policy that
    /// governs that graph for the request that built `view`.
    ///
    /// Where the ledger governs both graphs alike the view's policy moves
    /// with it. Where it governs them apart, the request's policy is applied
    /// to the graph as it was to `view`'s
    /// ([`ViewGovernance`](crate::view::ViewGovernance)), so its config's
    /// defaults and override control decide, as for a view loaded on that
    /// graph.
    pub(crate) async fn ledger_graph_view(&self, view: &GraphDb, g_id: GraphId) -> Result<GraphDb> {
        if g_id == view.graph_id {
            return Ok(view.clone());
        }
        let Some((view, config)) = self.governed_apart(view).await? else {
            return Self::select_graph_id(view.clone(), g_id);
        };
        self.governed_graph_view(&view, &config, g_id).await
    }

    async fn governed_graph_view(
        &self,
        view: &GraphDb,
        config: &LedgerConfig,
        g_id: GraphId,
    ) -> Result<GraphDb> {
        let graph = Self::select_graph_id(view.clone(), g_id)?;
        let policy_of = |g_id| policy_override_of(config, config_graph_iri(&view.snapshot, g_id));
        match view.governance() {
            Some(governance) if policy_of(g_id) != policy_of(view.graph_id) => {
                Box::pin(self.wrap_policy_as(graph.without_policy(), governance)).await
            }
            _ => Ok(graph),
        }
    }

    /// The policy of each graph in `graphs` that `view`'s ledger governs
    /// apart from `view`'s own graph, for the engine to apply where a scope
    /// reads that graph. `None` when it governs them all alike.
    pub(crate) async fn ledger_graph_policies(
        &self,
        view: &GraphDb,
        graphs: LedgerGraphs<'_>,
    ) -> Result<Option<Arc<GraphPolicies>>> {
        let Some((view, config)) = self.governed_apart(view).await? else {
            return Ok(None);
        };
        let policy_of = |g_id| policy_override_of(&config, config_graph_iri(&view.snapshot, g_id));
        let own = policy_of(view.graph_id);

        let every_user_graph = || {
            super::union_graph::user_graphs(&view)
                .map(|(g_id, _)| g_id)
                .collect::<Vec<_>>()
        };
        let read = match graphs {
            LedgerGraphs::All => every_user_graph(),
            LedgerGraphs::ReadBy(query) => {
                let reads = GraphReads::of(query);
                if reads.any
                    || Box::pin(self.reads_union_default_graph(&view, query.union_default_graph))
                        .await?
                {
                    every_user_graph()
                } else {
                    reads
                        .named
                        .iter()
                        .filter_map(|name| {
                            match single_ledger_graph(&view.snapshot, view.t, name) {
                                SingleLedgerGraph::User(g_id) => Some(g_id),
                                _ => None,
                            }
                        })
                        .collect()
                }
            }
        };

        // Graphs under one override share its policy: build each once.
        let mut built: Vec<(Option<usize>, Option<Arc<QueryPolicyEnforcer>>)> = Vec::new();
        let mut policies = GraphPolicies::of_view(view.policy_enforcer().cloned());
        for g_id in read {
            let key = policy_of(g_id);
            if g_id == view.graph_id || key == own {
                continue;
            }
            let enforcer = match built.iter().find(|(built_for, _)| *built_for == key) {
                Some((_, enforcer)) => enforcer.clone(),
                None => {
                    let enforcer = self
                        .governed_graph_view(&view, &config, g_id)
                        .await?
                        .policy_enforcer()
                        .cloned();
                    built.push((key, enforcer.clone()));
                    enforcer
                }
            };
            policies = policies.with_graph(g_id, enforcer);
        }
        Ok((!policies.is_uniform()).then(|| Arc::new(policies)))
    }

    /// Whether no policy that filters governs any graph of `view`'s ledger
    /// for the request that built `view`: what lets a caller see what a
    /// policy would hide (statistics, a plan's row counts, a proof's
    /// premises).
    pub(crate) async fn ledger_is_unrestricted(&self, view: &GraphDb) -> Result<bool> {
        Ok(view.is_root()
            && !self
                .ledger_graph_policies(view, LedgerGraphs::All)
                .await?
                .is_some_and(|policies| policies.restricts()))
    }

    /// `dataset`, whose members are `view` moved to graphs of its ledger,
    /// with each member under the policy that governs its graph
    /// ([`Self::ledger_graph_view`]).
    pub(crate) async fn govern_ledger_graphs(
        &self,
        view: &GraphDb,
        mut dataset: DataSetDb,
    ) -> Result<DataSetDb> {
        let Some((view, config)) = self.governed_apart(view).await? else {
            return Ok(dataset);
        };
        for member in dataset.default.iter_mut().chain(dataset.named.values_mut()) {
            *member = self
                .governed_graph_view(&view, &config, member.graph_id)
                .await?;
        }
        Ok(dataset)
    }
}

/// The policy-enforcement state of a query on `view` that reads its ledger's
/// other graphs under `policies`, aggregated as a dataset's is
/// ([`DataSetDb::policy_enforcement`]).
pub(crate) fn policy_enforcement(
    view: &GraphDb,
    policies: Option<&GraphPolicies>,
) -> Option<fluree_db_core::PolicyEnforcement> {
    let Some(policies) = policies else {
        return view.policy_enforcement();
    };
    super::dataset::aggregate_policy_enforcement(std::iter::once(view.policy_enforcement()).chain(
        policies.own().map(|own| {
            own.and_then(|enforcer| super::types::policy_enforcement_of(enforcer.policy()))
        }),
    ))
}
