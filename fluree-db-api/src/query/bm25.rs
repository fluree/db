use serde_json::Value as JsonValue;

use crate::query::helpers::parse_dataset_spec;
use crate::{ApiError, DataSetDb, Fluree, QueryResult, Result};

impl Fluree {
    /// Execute a query against a loaded dataset with BM25 and vector index provider support.
    ///
    /// This enables both `f:searchText` (BM25) and `f:queryVector` (similarity search) patterns
    /// in queries against graph sources.
    ///
    /// Every dataset query carries the index providers, so this is
    /// [`Fluree::query_dataset`]: the one dataset executor, which also reads a
    /// graph-source member through the R2RML provider. It kept an executor of
    /// its own, which read such a member as an empty graph.
    pub async fn query_dataset_with_bm25(
        &self,
        dataset: &DataSetDb,
        query_json: &JsonValue,
    ) -> Result<QueryResult> {
        self.query_dataset(dataset, query_json).await
    }

    /// Execute a connection query with index provider support (BM25 + Vector).
    ///
    /// This method enables both `f:searchText` (BM25 full-text search) and `f:queryVector`
    /// (similarity search) patterns in queries. Despite the name, it supports all
    /// graph source index types.
    ///
    /// For queries that don't use graph source patterns, prefer `query_connection()`
    /// as it may take faster code paths for simple single-ledger queries.
    pub async fn query_connection_with_bm25(&self, query_json: &JsonValue) -> Result<QueryResult> {
        // This entry point carries no execution options, so there is no
        // auth-layer-verified identity to stamp: it runs anonymous for
        // `f:overrideControl` purposes.
        let (spec, qc_opts) = parse_dataset_spec(query_json)?;

        if spec.is_empty() {
            return Err(ApiError::query(
                "Missing ledger specification in connection query",
            ));
        }

        let dataset = if qc_opts.has_any_policy_inputs() {
            self.build_dataset_view_with_policy(&spec, &qc_opts).await?
        } else {
            self.build_dataset_view(&spec).await?
        };

        self.query_dataset_with_bm25(&dataset, query_json).await
    }
}
