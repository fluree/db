//! The names a ledger's user graphs are listed under, with each name's `Sid`.

use std::sync::Arc;

use crate::dataset_ref::TargetLedger;
use crate::graph_registry::{GraphRegistry, FIRST_USER_GRAPH_ID};
use crate::ids::GraphId;
use crate::ledger_id::LedgerId;
use crate::namespace_table::{NamespaceTable, NamespaceTableId};
use crate::sid::Sid;

/// One user graph as `GRAPH ?g` lists it.
#[derive(Debug, Clone)]
pub struct UserGraphName {
    pub g_id: GraphId,
    /// The name that reads the graph back
    /// ([`TargetLedger::enumeration_name`]).
    pub name: Arc<str>,
    /// `name` as the ledger's namespace table encodes it.
    pub sid: Sid,
}

/// Every user graph of one ledger that a name reads back, in id order,
/// whatever its drop state: a reader keeps those visible at its `t`.
///
/// Derived from a ledger id, a graph registry and a namespace table, and
/// good for exactly those ([`Self::names`]). A snapshot builds it once and
/// hands it to every query, so none encodes a graph's name again.
#[derive(Debug)]
pub struct UserGraphNames {
    ledger_id: LedgerId,
    table: NamespaceTableId,
    next_graph_id: GraphId,
    graphs: Vec<UserGraphName>,
}

impl UserGraphNames {
    pub fn of(ledger_id: &LedgerId, registry: &GraphRegistry, table: &NamespaceTable) -> Self {
        let target = TargetLedger::new(ledger_id, registry);
        let graphs = registry
            .iter_entries()
            .filter(|(g_id, _)| *g_id >= FIRST_USER_GRAPH_ID)
            .filter_map(|(g_id, iri)| {
                let name = target.enumeration_name(iri, g_id)?;
                Some(UserGraphName {
                    g_id,
                    sid: table.encode_iri(&name),
                    name: Arc::from(name.as_ref()),
                })
            })
            .collect();
        Self {
            ledger_id: ledger_id.clone(),
            table: table.id(),
            next_graph_id: registry.next_id(),
            graphs,
        }
    }

    /// Whether these are the names of `ledger_id`'s graphs in `registry`
    /// under `table`. A registry only ever gains graphs, each under the next
    /// id, so its next id tells one state of it from another.
    pub fn names(
        &self,
        ledger_id: &LedgerId,
        registry: &GraphRegistry,
        table: &NamespaceTable,
    ) -> bool {
        self.table == table.id()
            && self.next_graph_id == registry.next_id()
            && self.ledger_id == *ledger_id
    }

    /// The namespace table each [`UserGraphName::sid`] is encoded under.
    pub fn table(&self) -> NamespaceTableId {
        self.table
    }

    pub fn iter(&self) -> impl Iterator<Item = &UserGraphName> {
        self.graphs.iter()
    }
}
