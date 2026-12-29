//! SERVICE pattern operator - executes patterns against another ledger
//!
//! Implements SPARQL SERVICE semantics for local Fluree ledgers:
//! - `SERVICE <fluree:ledger:name:branch> { ... }`: Execute against a specific ledger
//! - `SERVICE SILENT <...> { ... }`: Errors produce empty results instead of failure
//!
//! # Semantics
//!
//! For local Fluree ledger queries using `fluree:ledger:<name>` endpoints:
//! - The endpoint IRI identifies a ledger in the current dataset
//! - Inner patterns are executed against that ledger's view
//! - Results are joined with the outer query on shared variables
//!
//! # Architecture
//!
//! ServiceOperator is a correlated operator (like SubqueryOperator):
//! 1. Receives input solutions from child operator
//! 2. For each input row, determines the target ledger from the endpoint
//! 3. Looks up the ledger in the dataset
//! 4. Executes inner patterns seeded with parent row bindings, except those the
//!    patterns bind only in some solutions
//! 5. Merges results with parent row, joining the bindings left out of the seed

use crate::binding::{Batch, Binding};
use crate::context::{ExecutionContext, WellKnownDatatypes};
use crate::error::{QueryError, Result};
use crate::execute::build_where_operators_seeded;
use crate::graph::{join_value, vars_to_reconcile};
use crate::ir::{ServiceEndpoint, ServicePattern};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::remote_service::{is_fluree_remote_endpoint, parse_fluree_remote_ref};
use crate::seed::SeedOperator;
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_core::DatatypeConstraint;
use fluree_db_core::{FlakeValue, LedgerRef};
use std::sync::Arc;

/// Fluree ledger SERVICE endpoint prefix
const FLUREE_LEDGER_PREFIX: &str = "fluree:ledger:";

/// SERVICE pattern operator - executes patterns against another ledger
///
/// This is a correlated operator: for each input row, it executes the inner
/// patterns against the appropriate ledger (determined by the endpoint).
pub struct ServiceOperator {
    /// Child operator providing input solutions
    child: BoxedOperator,
    /// SERVICE pattern (silent, endpoint, inner patterns)
    service: ServicePattern,
    /// Well-known datatypes for binding endpoint variable as xsd:string
    well_known: WellKnownDatatypes,
    /// Output schema (parent schema + any new vars from inner patterns)
    schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// Buffered output rows
    result_buffer: Vec<Vec<Binding>>,
    /// Current position in result buffer
    buffer_pos: usize,
    /// Planning context captured at planner-time for the per-row inner subplan.
    planning: PlanningContext,
    /// Parent columns the patterns bind only in some solutions, joined after a
    /// local ledger's body runs instead of seeded (as in `GraphOperator`).
    reconcile_vars: Vec<VarId>,
}

impl ServiceOperator {
    /// Create a new SERVICE pattern operator
    ///
    /// # Arguments
    ///
    /// * `child` - Input solutions operator
    /// * `service` - The SERVICE pattern (silent, endpoint, patterns)
    /// * `planning` - Planning context captured at planner-time for the
    ///   per-row inner subplan
    pub fn new(child: BoxedOperator, service: ServicePattern, planning: PlanningContext) -> Self {
        // Compute output schema: parent schema + new vars from inner patterns
        let parent_schema: std::collections::HashSet<VarId> =
            child.schema().iter().copied().collect();

        let mut inner_vars: std::collections::HashSet<VarId> = std::collections::HashSet::new();
        for p in &service.patterns {
            inner_vars.extend(p.produced_vars());
        }

        // If endpoint is a variable, it may be bound by this operator
        if let ServiceEndpoint::Var(var) = &service.endpoint {
            inner_vars.insert(*var);
        }

        // New vars are inner vars not in parent schema
        let new_vars: Vec<VarId> = inner_vars
            .iter()
            .copied()
            .filter(|v| !parent_schema.contains(v))
            .collect();

        // Output schema = parent schema + new vars
        let mut schema_vec: Vec<VarId> = child.schema().to_vec();
        schema_vec.extend(&new_vars);
        let schema = Arc::from(schema_vec.into_boxed_slice());

        let endpoint_var = match &service.endpoint {
            ServiceEndpoint::Var(v) => Some(*v),
            ServiceEndpoint::Iri(_) => None,
        };
        let reconcile_vars = vars_to_reconcile(child.schema(), &service.patterns, endpoint_var);

        Self {
            reconcile_vars,
            child,
            service,
            well_known: WellKnownDatatypes::new(),
            schema,
            state: OperatorState::Created,
            result_buffer: Vec::new(),
            buffer_pos: 0,
            planning,
        }
    }

    /// Parse a Fluree ledger reference from an endpoint IRI
    ///
    /// Format: `fluree:ledger:<address>`, where the address is a ledger's
    /// `name[:branch]`, optionally `urn:fluree:`-prefixed. A SERVICE endpoint
    /// names a whole ledger, whose time and graphs come from the dataset, so an
    /// address that pins a time or names a graph is malformed here.
    ///
    /// Returns the canonical ledger ID that matches dataset storage format.
    /// - `fluree:ledger:orders` → `"orders:main"` (defaults to :main branch)
    /// - `fluree:ledger:orders:main` → `"orders:main"`
    /// - `fluree:ledger:orders:dev` → `"orders:dev"`
    /// - `fluree:ledger:urn:fluree:orders:dev` → `"orders:dev"`
    pub(crate) fn parse_fluree_ledger_ref(endpoint: &str) -> Option<String> {
        let rest = endpoint.strip_prefix(FLUREE_LEDGER_PREFIX)?;
        let address = LedgerRef::parse(rest).ok()?;
        address.is_bare().then(|| address.into_id().to_string())
    }

    /// Check if an endpoint is a local Fluree ledger reference
    fn is_fluree_ledger_endpoint(endpoint: &str) -> bool {
        endpoint.starts_with(FLUREE_LEDGER_PREFIX)
    }

    /// Extract endpoint IRI from a binding (for variable endpoint check)
    fn extract_endpoint_from_binding(binding: &Binding) -> Option<Arc<str>> {
        match binding {
            Binding::Lit {
                val: FlakeValue::String(s),
                ..
            } => Some(Arc::from(s.as_str())),
            _ => None,
        }
    }

    /// Execute inner patterns against a specific ledger
    ///
    /// The `full_ledger_ref` should be the complete ledger reference string
    /// that matches how datasets store ledger_id (e.g., "orders:main").
    async fn execute_against_ledger(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        row_idx: usize,
        full_ledger_ref: &str,
        bind_endpoint_var: Option<VarId>,
        endpoint_iri: &str,
    ) -> Result<()> {
        // Look up the ledger in the dataset. An endpoint that is not a member is
        // not the current dataset (which would answer for another ledger with
        // this dataset's data) and is never loaded here (a SERVICE endpoint is
        // not authorized the way a dataset member is): it is a caller error, or
        // no rows under SILENT.
        let graph_ref = if let Some(ds) = ctx.explicit_dataset() {
            match ds.service_member(full_ledger_ref) {
                Ok(Some(graph_ref)) => Some(graph_ref),
                Ok(None) | Err(_) if self.service.silent => return Ok(()),
                Ok(None) => {
                    return Err(QueryError::InvalidQuery(format!(
                        "SERVICE endpoint names ledger '{full_ledger_ref}', which is not in this \
                         query's dataset; add it with FROM NAMED to query it"
                    )))
                }
                Err((a, b)) => {
                    return Err(QueryError::InvalidQuery(format!(
                        "SERVICE endpoint names ledger '{full_ledger_ref}', which this query's \
                         dataset holds at more than one time (t={a} and t={b}), so the endpoint \
                         does not say which to read; keep one of them in the dataset"
                    )))
                }
            }
        } else {
            // No dataset - check if alias matches the current db
            if ctx.active_snapshot.ledger_id != full_ledger_ref {
                if self.service.silent {
                    // SILENT: return empty result for unknown ledgers
                    return Ok(());
                }
                return Err(QueryError::InvalidQuery(format!(
                    "SERVICE endpoint references unknown ledger '{full_ledger_ref}' (no dataset configured)"
                )));
            }
            None // Signal to use ctx directly (self-reference)
        };

        // A target in a DIFFERENT ledger: the body executes against a foreign
        // snapshot, and every reference binding inside it must be
        // namespace-neutral (`IriMatch`) — see the context setup below.
        let cross_ledger: Option<Arc<str>> = graph_ref.and_then(|gref| {
            (gref.ledger_id.as_ref() != ctx.active_snapshot.ledger_id.as_str())
                .then(|| Arc::clone(&gref.ledger_id))
        });

        // Create execution context for the target ledger
        // If graph_ref is Some, create a new context; otherwise use the current context (self-reference)
        //
        // A target in a DIFFERENT ledger also needs provenance stamping on the
        // way back out: its SIDs are meaningless in the parent's namespace
        // table, so a term that escapes this block un-stamped is decoded
        // against the wrong prefixes downstream. `DatasetOperator` solves this
        // for its own members; mirror it here, including forcing the range
        // fallback so inner scans yield `Binding::Sid` rather than an
        // `EncodedSid` that `stamp_binding` cannot decode.
        //
        // Stamping only at this boundary is not enough when the block holds
        // more than one pattern: the joins INSIDE the subtree substitute
        // bindings back into patterns, and the scan layer decodes constant
        // SIDs against `original_snapshot` — the requester — while a raw scan
        // `Sid` here is target-encoded (issue #1665). `scan_provenance_ledger`
        // arms the same per-scan stamping the multi-ledger dataset lane uses,
        // so every binding inside the subtree is namespace-neutral `IriMatch`
        // before any join touches it.
        let target_ctx;
        let ctx_to_use: &ExecutionContext<'_> = if let Some(gref) = graph_ref {
            let mut per_graph_ctx = ctx.with_graph_ref(gref);
            if let Some(ledger_id) = &cross_ledger {
                per_graph_ctx.drop_binary_store();
                per_graph_ctx.runtime_small_dicts = None;
                per_graph_ctx.scan_provenance_ledger = Some(Arc::clone(ledger_id));
            }
            target_ctx = per_graph_ctx;
            &target_ctx
        } else {
            ctx
        };

        // Build seed operator from parent row (like EXISTS/Subquery). Across a
        // ledger boundary the parent's raw `Sid`s are stamped in the
        // REQUESTER's ledger first: a body `BIND(?parent AS ?x)` would
        // otherwise copy a requester-encoded `Sid` into a column the boundary
        // stamp then decodes through the target's table.
        //
        // A body over another ledger runs with no store: what the parent row
        // binds encoded is decoded on the way in (see `ScopeCrossing`).
        let crossing = crate::object_binding::ScopeCrossing::between(ctx, ctx_to_use);
        let mut row: Vec<Binding> = parent_batch
            .row_view(row_idx)
            .expect("row_idx must be valid for parent batch")
            .to_vec();
        crossing.enter(&mut row)?;
        let (schema, row): (Vec<VarId>, Vec<Binding>) = parent_batch
            .schema()
            .iter()
            .copied()
            .zip(row)
            .filter(|(var, _)| !self.reconcile_vars.contains(var))
            .unzip();
        let schema: Arc<[VarId]> = Arc::from(schema.into_boxed_slice());
        let seed = match &cross_ledger {
            Some(_) => {
                SeedOperator::from_row(schema, crate::dataset_operator::stamp_seed_row(row, ctx))
            }
            None => SeedOperator::from_row(schema, row),
        };
        let mut inner = crate::analyze::adopt(
            build_where_operators_seeded(
                Some(Box::new(seed)),
                &self.service.patterns,
                None,
                None,
                &self.planning,
            )?,
            0,
        );

        match inner.open(ctx_to_use).await {
            Ok(()) => {}
            Err(e) if self.service.silent => {
                tracing::debug!(
                    error = %e,
                    "SERVICE SILENT: ignoring error from ledger '{}'",
                    full_ledger_ref
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        }

        let mut entry = crate::dataset_operator::ScopeEntry::of(ctx);

        loop {
            let batch = match inner.next_batch(ctx_to_use).await {
                Ok(Some(b)) => b,
                Ok(None) => break,
                Err(e) if self.service.silent => {
                    tracing::debug!(
                        error = %e,
                        "SERVICE SILENT: ignoring error from ledger '{}'",
                        full_ledger_ref
                    );
                    break;
                }
                Err(e) => {
                    inner.close();
                    return Err(e);
                }
            };

            // Stamp before merging, so only the columns this block produced are
            // rewritten — the parent's own bindings are copied from
            // `parent_batch` below and are already correct for its ledger.
            //
            // A decode failure propagates even under SILENT: it means the term
            // cannot be named correctly, and SILENT's contract is to swallow a
            // failing *endpoint*, not to emit a wrong IRI as if it were right.
            let batch = match &cross_ledger {
                Some(ledger_id) => {
                    match crate::dataset_operator::stamp_provenance(batch, ledger_id, ctx) {
                        Ok(b) => b,
                        Err(e) => {
                            inner.close();
                            return Err(e);
                        }
                    }
                }
                None => batch,
            };

            // Merge each inner result with parent row
            'rows: for inner_row_idx in 0..batch.len() {
                let mut merged_row = Vec::with_capacity(self.schema.len());

                // Copy parent bindings first, joining those left out of the seed
                // and those the parent leaves unbound, which the body may bind
                for var in self.child.schema() {
                    let parent = parent_batch.get(row_idx, *var);
                    let binding = if self.reconcile_vars.contains(var)
                        || parent.is_none_or(Binding::is_unbound_or_poisoned)
                    {
                        let inner_value = batch
                            .get(inner_row_idx, *var)
                            .cloned()
                            .unwrap_or(Binding::Unbound);
                        let mut value = crossing.leave(inner_value)?;
                        if !join_value(&mut value, parent, ctx)? {
                            continue 'rows;
                        }
                        value
                    } else {
                        parent.cloned().unwrap_or(Binding::Unbound)
                    };
                    merged_row.push(binding);
                }

                // Append new variables from inner patterns
                let parent_len = self.child.schema().len();
                for (_i, var) in self.schema.iter().enumerate().skip(parent_len) {
                    // Check if this is the endpoint variable we need to bind
                    if bind_endpoint_var == Some(*var) {
                        // Bind endpoint variable to the endpoint IRI
                        let binding = Binding::Lit {
                            val: FlakeValue::String(endpoint_iri.to_string()),
                            dtc: DatatypeConstraint::Explicit(self.well_known.xsd_string.clone()),
                            t: None,
                            op: None,
                            p_id: None,
                        };
                        merged_row.push(binding);
                    } else {
                        // Get from inner batch
                        let binding = batch
                            .get(inner_row_idx, *var)
                            .cloned()
                            .unwrap_or(Binding::Unbound);
                        merged_row.push(entry.binding(crossing.leave(binding)?));
                    }
                }

                self.result_buffer.push(merged_row);
            }
        }

        inner.close();
        Ok(())
    }

    /// Execute SERVICE against a remote Fluree instance via the RemoteServiceExecutor trait.
    async fn execute_against_remote(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        row_idx: usize,
        connection_name: &str,
        ledger: &str,
    ) -> Result<()> {
        let executor = ctx.remote_service.ok_or_else(|| {
            QueryError::InvalidQuery(format!(
                "No remote service executor configured. Cannot reach 'fluree:remote:{connection_name}/{ledger}'"
            ))
        })?;

        // Build the complete SPARQL query from the captured body, prefixed by the
        // parent query's prologue so prefixed names and relative IRIs in the body
        // mean the same thing remotely as they do locally.
        let sparql = self.service.remote_query_text().ok_or_else(|| {
            QueryError::InvalidQuery(
                "Remote SERVICE requires SPARQL source text (not available for JSON-LD queries)"
                    .into(),
            )
        })?;

        let result = match executor
            .execute_remote_sparql(connection_name, ledger, &sparql)
            .await
        {
            Ok(r) => r,
            Err(e) if self.service.silent => {
                tracing::debug!(
                    error = %e,
                    connection = connection_name,
                    ledger = ledger,
                    "SERVICE SILENT: ignoring remote execution error"
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };

        // Merge each remote result row with the parent row
        for remote_row in &result.rows {
            let mut merged_row = Vec::with_capacity(self.schema.len());

            // Copy parent bindings
            for var in self.child.schema() {
                let binding = parent_batch
                    .get(row_idx, *var)
                    .cloned()
                    .unwrap_or(Binding::Unbound);
                merged_row.push(binding);
            }

            // Append new variables from inner patterns
            let parent_len = self.child.schema().len();
            for var in self.schema.iter().skip(parent_len) {
                // Find this var's name and look it up in the remote results
                let var_name = ctx.vars.name(*var);
                let stripped = var_name.strip_prefix('?').unwrap_or(var_name);
                let binding = remote_row
                    .get(stripped)
                    .cloned()
                    .unwrap_or(Binding::Unbound);
                merged_row.push(binding);
            }

            self.result_buffer.push(merged_row);
        }

        Ok(())
    }

    /// Drain buffered results into a batch
    fn drain_buffer(&mut self) -> Result<Option<Batch>> {
        if self.buffer_pos >= self.result_buffer.len() {
            return Ok(None);
        }

        // Number of rows about to be drained — needed to size an empty-schema
        // batch, where there are no columns to infer the row count from.
        let drained = self.result_buffer.len() - self.buffer_pos;

        let num_cols = self.schema.len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();

        for row in &self.result_buffer[self.buffer_pos..] {
            for (col_idx, binding) in row.iter().enumerate() {
                if col_idx < columns.len() {
                    columns[col_idx].push(binding.clone());
                }
            }
        }

        self.buffer_pos = self.result_buffer.len();

        // A variable-free SERVICE body produces an empty schema; a match is
        // still one empty-binding solution per row. Emit an empty-schema batch
        // with the row count rather than collapsing to zero rows.
        if num_cols == 0 {
            return Ok(Some(Batch::empty_schema_with_len(drained)));
        }

        if columns[0].is_empty() {
            Ok(None)
        } else {
            Ok(Some(Batch::new(self.schema.clone(), columns)?))
        }
    }
}

#[async_trait]
impl Operator for ServiceOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        self.result_buffer.clear();
        self.buffer_pos = 0;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        // Return buffered results first
        if self.buffer_pos < self.result_buffer.len() {
            return self.drain_buffer();
        }

        // Clone service to avoid borrow conflicts
        let service_endpoint = self.service.endpoint.clone();
        let silent = self.service.silent;

        loop {
            // Get next batch from child
            let parent_batch = match self.child.next_batch(ctx).await? {
                Some(b) if !b.is_empty() => b,
                Some(_) => continue, // Skip empty batches
                None => {
                    self.state = OperatorState::Exhausted;
                    return Ok(None);
                }
            };

            // Clear buffer for new parent batch
            self.result_buffer.clear();
            self.buffer_pos = 0;

            // Process each parent row
            for row_idx in 0..parent_batch.len() {
                match &service_endpoint {
                    ServiceEndpoint::Iri(iri) => {
                        // Concrete endpoint
                        if Self::is_fluree_ledger_endpoint(iri) {
                            if let Some(full_ref) = Self::parse_fluree_ledger_ref(iri) {
                                self.execute_against_ledger(
                                    ctx,
                                    &parent_batch,
                                    row_idx,
                                    &full_ref,
                                    None, // No variable binding needed
                                    iri,
                                )
                                .await?;
                            } else if silent {
                                // Malformed ledger ref with SILENT - skip
                                tracing::debug!(
                                    endpoint = %iri,
                                    "SERVICE SILENT: malformed fluree:ledger endpoint"
                                );
                            } else {
                                return Err(QueryError::InvalidQuery(format!(
                                    "Invalid fluree:ledger endpoint format: '{iri}'. Expected 'fluree:ledger:<alias>' or 'fluree:ledger:<alias>:<branch>', with no time or graph"
                                )));
                            }
                        } else if is_fluree_remote_endpoint(iri) {
                            if let Some((connection, ledger)) = parse_fluree_remote_ref(iri) {
                                self.execute_against_remote(
                                    ctx,
                                    &parent_batch,
                                    row_idx,
                                    connection,
                                    ledger,
                                )
                                .await?;
                            } else if silent {
                                tracing::debug!(
                                    endpoint = %iri,
                                    "SERVICE SILENT: malformed fluree:remote endpoint"
                                );
                            } else {
                                return Err(QueryError::InvalidQuery(format!(
                                    "Invalid fluree:remote endpoint format: '{iri}'. Expected 'fluree:remote:<connection>/<ledger>'"
                                )));
                            }
                        } else {
                            // Non-Fluree endpoint - not supported
                            if silent {
                                tracing::debug!(
                                    endpoint = %iri,
                                    "SERVICE SILENT: external endpoints not supported"
                                );
                            } else {
                                return Err(QueryError::InvalidQuery(format!(
                                    "External SERVICE endpoints not supported. Use 'fluree:ledger:<alias>' for local ledger queries or 'fluree:remote:<connection>/<ledger>' for remote Fluree instances. Got: '{iri}'"
                                )));
                            }
                        }
                    }
                    ServiceEndpoint::Var(var) => {
                        // Variable endpoint - check if bound
                        if let Some(binding) = parent_batch.get(row_idx, *var) {
                            if let Some(bound_iri) = Self::extract_endpoint_from_binding(binding) {
                                // Variable is bound - use that endpoint
                                if Self::is_fluree_ledger_endpoint(&bound_iri) {
                                    if let Some(full_ref) =
                                        Self::parse_fluree_ledger_ref(&bound_iri)
                                    {
                                        self.execute_against_ledger(
                                            ctx,
                                            &parent_batch,
                                            row_idx,
                                            &full_ref,
                                            None, // Already bound
                                            &bound_iri,
                                        )
                                        .await?;
                                    } else if silent {
                                        // Malformed ledger ref with SILENT - skip
                                        tracing::debug!(
                                            endpoint = %bound_iri,
                                            "SERVICE SILENT: malformed fluree:ledger endpoint"
                                        );
                                    } else {
                                        return Err(QueryError::InvalidQuery(format!(
                                            "Invalid fluree:ledger endpoint format: '{bound_iri}'"
                                        )));
                                    }
                                } else if is_fluree_remote_endpoint(&bound_iri) {
                                    if let Some((connection, ledger)) =
                                        parse_fluree_remote_ref(&bound_iri)
                                    {
                                        self.execute_against_remote(
                                            ctx,
                                            &parent_batch,
                                            row_idx,
                                            connection,
                                            ledger,
                                        )
                                        .await?;
                                    } else if silent {
                                        tracing::debug!(
                                            endpoint = %bound_iri,
                                            "SERVICE SILENT: malformed fluree:remote endpoint"
                                        );
                                    } else {
                                        return Err(QueryError::InvalidQuery(format!(
                                            "Invalid fluree:remote endpoint format: '{bound_iri}'"
                                        )));
                                    }
                                } else if silent {
                                    tracing::debug!(
                                        endpoint = %bound_iri,
                                        "SERVICE SILENT: external endpoints not supported"
                                    );
                                } else {
                                    return Err(QueryError::InvalidQuery(format!(
                                        "External SERVICE endpoints not supported: '{bound_iri}'"
                                    )));
                                }
                            }
                            // Binding exists but not a string - skip silently
                        } else {
                            // Variable unbound - iterate all ledgers in dataset
                            if let Some(ds) = ctx.explicit_dataset() {
                                // Iterate all ledgers in dataset
                                let ledger_ides: Vec<Arc<str>> = ds
                                    .named_graphs_iter()
                                    .map(|(_, g)| g.ledger_id.clone())
                                    .collect();

                                for ledger_id in ledger_ides {
                                    let endpoint_iri = format!("{FLUREE_LEDGER_PREFIX}{ledger_id}");
                                    self.execute_against_ledger(
                                        ctx,
                                        &parent_batch,
                                        row_idx,
                                        &ledger_id,
                                        Some(*var), // Bind the variable
                                        &endpoint_iri,
                                    )
                                    .await?;
                                }

                                // Also try default graphs
                                for gref in ds.default_graphs() {
                                    let ledger_id = &gref.ledger_id;
                                    let endpoint_iri = format!("{FLUREE_LEDGER_PREFIX}{ledger_id}");
                                    self.execute_against_ledger(
                                        ctx,
                                        &parent_batch,
                                        row_idx,
                                        ledger_id,
                                        Some(*var),
                                        &endpoint_iri,
                                    )
                                    .await?;
                                }
                            } else {
                                // No dataset - use current db as only service
                                let ledger_id = &ctx.active_snapshot.ledger_id;
                                let endpoint_iri = format!("{FLUREE_LEDGER_PREFIX}{ledger_id}");
                                self.execute_against_ledger(
                                    ctx,
                                    &parent_batch,
                                    row_idx,
                                    ledger_id,
                                    Some(*var),
                                    &endpoint_iri,
                                )
                                .await?;
                            }
                        }
                    }
                }
            }

            // If we produced any results, return them
            if !self.result_buffer.is_empty() {
                return self.drain_buffer();
            }
            // Otherwise, try next parent batch
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.result_buffer.clear();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // SERVICE patterns can multiply rows; hard to estimate
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_fluree_ledger_ref() {
        // Valid: alias only (defaults to main)
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:mydb"),
            Some("mydb:main".to_string())
        );

        // Valid: alias and branch
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:orders:main"),
            Some("orders:main".to_string())
        );

        // Valid: alias and custom branch
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:orders:dev"),
            Some("orders:dev".to_string())
        );

        // Valid: alias containing slash (e.g., org/ledger-name)
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:acme/people:main"),
            Some("acme/people:main".to_string())
        );

        // Valid: alias with slash, default branch
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:acme/people"),
            Some("acme/people:main".to_string())
        );

        // Invalid: just prefix
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:"),
            None
        );

        // Invalid: not a fluree:ledger endpoint
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("http://example.org/sparql"),
            None
        );

        // Invalid: empty alias
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger::main"),
            None
        );

        // Valid: the `urn:fluree:` spelling of the same address
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:urn:fluree:orders:dev"),
            Some("orders:dev".to_string())
        );
        assert_eq!(
            ServiceOperator::parse_fluree_ledger_ref("fluree:ledger:urn:fluree:orders"),
            Some("orders:main".to_string())
        );

        // Invalid: an endpoint names a whole ledger; its time and graphs come
        // from the dataset
        for endpoint in [
            "fluree:ledger:orders@t:3",
            "fluree:ledger:orders:main#txn-meta",
            "fluree:ledger:orders#http://example.org/g",
        ] {
            assert_eq!(
                ServiceOperator::parse_fluree_ledger_ref(endpoint),
                None,
                "{endpoint}"
            );
        }
    }

    #[test]
    fn test_is_fluree_ledger_endpoint() {
        assert!(ServiceOperator::is_fluree_ledger_endpoint(
            "fluree:ledger:mydb"
        ));
        assert!(ServiceOperator::is_fluree_ledger_endpoint(
            "fluree:ledger:orders:main"
        ));
        assert!(!ServiceOperator::is_fluree_ledger_endpoint(
            "http://example.org/sparql"
        ));
        assert!(!ServiceOperator::is_fluree_ledger_endpoint("fluree:other"));
    }
}
