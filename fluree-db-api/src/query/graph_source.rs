use fluree_db_query::context::{single_ledger_graph, SingleLedgerGraph};
use fluree_db_query::ir::GraphReads;
use serde_json::Value as JsonValue;

use crate::dataset::{DatasetSpec, GraphSource};
use crate::query::helpers::{parse_jsonld_query, parse_sparql_to_ir};
use crate::query::nameservice_builder::NameserviceQueryBuilder;
use crate::query::QueryExecutionOptions;
use crate::view::{DataSetDb, GraphDb};
use crate::{Fluree, LedgerState, QueryResult, Result};

impl Fluree {
    /// Create a builder for querying nameservice metadata.
    ///
    /// Returns a [`NameserviceQueryBuilder`] for fluent query construction
    /// against all ledger and graph source records in the nameservice.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Find all ledgers on main branch
    /// let query = json!({
    ///     "@context": {"f": "https://ns.flur.ee/db#"},
    ///     "select": ["?ledger"],
    ///     "where": [{"@id": "?ns", "f:ledger": "?ledger", "f:branch": "main"}]
    /// });
    ///
    /// let results = fluree.nameservice_query()
    ///     .jsonld(&query)
    ///     .execute_formatted()
    ///     .await?;
    /// ```
    ///
    /// # Available Properties
    ///
    /// Ledger records (`@type: "f:LedgerSource"`):
    /// - `f:ledger` - Ledger name
    /// - `f:branch` - Branch name
    /// - `f:t` - Transaction number
    /// - `f:status` - Status ("ready" or "retracted")
    /// - `f:ledgerCommit` - Commit address
    /// - `f:ledgerIndex` - Index info
    ///
    /// Graph source records (`@type: "f:IndexSource"` or `"f:MappedSource"`):
    /// - `f:name` - Graph source name
    /// - `f:branch` - Branch name
    /// - `f:graphSourceConfig` - Configuration
    /// - `f:graphSourceDependencies` - Source ledgers
    pub fn nameservice_query(&self) -> NameserviceQueryBuilder<'_> {
        NameserviceQueryBuilder::new(self)
    }

    /// Execute a query against all nameservice records (convenience method).
    ///
    /// This is a shorthand for:
    /// ```ignore
    /// fluree.nameservice_query()
    ///     .jsonld(&query)
    ///     .execute_formatted()
    ///     .await
    /// ```
    ///
    /// For more control over formatting, use [`nameservice_query()`](Self::nameservice_query).
    pub async fn query_nameservice(&self, query_json: &JsonValue) -> Result<JsonValue> {
        crate::nameservice_query::query_nameservice(&self.nameservice_mode, query_json).await
    }

    /// Execute a JSON-LD query with R2RML graph source support.
    ///
    /// The query runs over `ledger`, reaching a graph source through
    /// `["graph", <source>, …]` as if the source were named in `fromNamed`
    /// ([`Self::graph_source_dataset`]).
    pub async fn query_graph_source(
        &self,
        ledger: &LedgerState,
        query_json: &JsonValue,
    ) -> Result<QueryResult> {
        // No default-context auto-injection on this internal R2RML path —
        // callers that want it should pre-merge `@context` into `query_json`.
        let (_, parsed) = parse_jsonld_query(query_json, &ledger.snapshot, None, None)?;
        let dataset = self.graph_source_dataset(ledger, &parsed).await?;
        let r2rml_provider = crate::r2rml_provider!(self);
        self.query_dataset_with_r2rml_options(
            &dataset,
            query_json,
            &r2rml_provider,
            &r2rml_provider,
            QueryExecutionOptions::default(),
        )
        .await
    }

    /// Execute a SPARQL query with R2RML graph source support.
    ///
    /// The query runs over `ledger`, reaching a graph source through
    /// `GRAPH <source>` as if the source were named in `FROM NAMED`
    /// ([`Self::graph_source_dataset`]).
    pub async fn sparql_graph_source(
        &self,
        ledger: &LedgerState,
        sparql: &str,
    ) -> Result<QueryResult> {
        // See `query_graph_source` above — no default-context injection here.
        let (_, parsed) = parse_sparql_to_ir(None, sparql, &ledger.snapshot, None, None, false)?;
        let dataset = self.graph_source_dataset(ledger, &parsed).await?;
        let r2rml_provider = crate::r2rml_provider!(self);
        self.query_dataset_with_r2rml_options(
            &dataset,
            sparql,
            &r2rml_provider,
            &r2rml_provider,
            QueryExecutionOptions::default(),
        )
        .await
    }

    /// The dataset a graph-source query over `ledger` runs on: `ledger` as its
    /// default graph and, as its named graphs, every graph `parsed` names in a
    /// `GRAPH` pattern that is a graph source or one of `ledger`'s own graphs.
    ///
    /// Each graph is loaded and governed as a dataset member of a connection
    /// query is (a source as [`Self::build_dataset_view`] loads it, a graph
    /// of `ledger` with its configured defaults), so a read inside a `GRAPH`
    /// scope applies the policy that governs that graph: a source's own
    /// model's, a ledger graph's own. A graph source reached only through a
    /// graph variable is no member, and is refused rather than read under
    /// another graph's policy. With no source named, the query runs over
    /// `ledger` alone, which resolves its own graphs.
    ///
    /// A query that names a source and can also read a graph it does not name
    /// (`GRAPH ?g`, `SERVICE`, a union default graph, or reasoning) is refused:
    /// over this dataset those would range over its members only, not over the
    /// ledger's other graphs as they do with no source named.
    async fn graph_source_dataset(
        &self,
        ledger: &LedgerState,
        parsed: &fluree_db_query::ir::Query,
    ) -> Result<DataSetDb> {
        let GraphReads { named: names, any } = GraphReads::of(parsed);
        let mut sources = DatasetSpec::new();
        for name in &names {
            // A graph IRI or keyword is no graph source's address.
            let Ok(source) = GraphSource::parse(name) else {
                continue;
            };
            let Some(address) = source.address() else {
                continue;
            };
            if self.is_graph_source(address.id().as_str()).await? {
                sources = sources.with_named(source);
            }
        }
        let native = self
            .wrap_policy_defaults(GraphDb::from_ledger_state(ledger))
            .await?;
        if sources.is_empty() {
            return Ok(DataSetDb::single(native));
        }
        if any {
            return Err(crate::ApiError::Query(
                fluree_db_query::QueryError::InvalidQuery(format!(
                    "This query names a graph source and also reads graphs it does not \
                     name (GRAPH with a graph variable, SERVICE, a union default graph, \
                     or reasoning). On this entry point those would reach only the \
                     graphs the query names, not the rest of ledger '{}'. Name each \
                     graph in GRAPH, or run the query over a dataset whose from-named \
                     (SPARQL: FROM NAMED) lists every graph it reads.",
                    ledger.ledger_id()
                )),
            ));
        }
        let mut dataset = self.build_dataset_view(&sources).await?;
        for name in &names {
            if dataset.get_named(name).is_some() {
                continue;
            }
            let member = match single_ledger_graph(&ledger.snapshot, ledger.t(), name) {
                SingleLedgerGraph::Default => native.clone(),
                SingleLedgerGraph::User(g_id) => {
                    let view = Self::select_graph_id(GraphDb::from_ledger_state(ledger), g_id)?;
                    self.wrap_policy_defaults(view).await?
                }
                _ => continue,
            };
            dataset = dataset.with_named(name.as_ref(), member);
        }
        Ok(dataset.with_default(native))
    }
}
