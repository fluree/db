//! What a query reads of the API sources attached to its graphs
//! ([`crate::graph_source::attached`]): the policies that say what is live, and a
//! provider that can ask the sources.

use fluree_db_query::lookup::ViewReads;
use fluree_db_query::{DataSet, ExecutableQuery};

use crate::view::{DataSetDb, GraphDb};
use crate::{Fluree, R2rmlProviders};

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
