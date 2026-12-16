//! Query builders for the [`Graph`] and [`Db`] API.
//!
//! - [`GraphQueryBuilder`] — lazy query from a [`Graph`] handle (defers view load)
//! - [`GraphSnapshotQueryBuilder`] — query from a materialized snapshot or [`StagedGraph`]

use serde_json::Value as JsonValue;

use crate::error::BuilderErrors;
use crate::format::{FormatterConfig, Render, Rendered};
use crate::graph::Graph;
use crate::query::builder::QueryCore;
use crate::query::{TrackedAnswer, TrackedOutcome};
use crate::view::GraphDb;
use crate::{
    ApiError, Fluree, QueryExecutionOptions, QueryResult, Result, TrackedErrorResponse,
    TrackedJson, TrackedQueryResponse, TrackingOptions,
};

#[cfg(feature = "iceberg")]
use fluree_db_query::r2rml::{R2rmlProvider, R2rmlTableProvider};
#[cfg(feature = "iceberg")]
use std::sync::Arc;

// ============================================================================
// GraphQueryBuilder (lazy — defers view load to terminal)
// ============================================================================

/// Query builder from a lazy [`Graph`] handle.
///
/// No I/O occurs until a terminal method (`.execute()`, `.execute_formatted()`,
/// `.execute_tracked()`) is called.
///
/// # Example
///
/// ```ignore
/// let result = fluree
///     .graph("mydb:main")
///     .query()
///     .sparql("SELECT ?s WHERE { ?s ?p ?o }")
///     .execute()
///     .await?;
/// ```
pub struct GraphQueryBuilder<'a, 'g> {
    graph: &'g Graph<'a>,
    core: QueryCore<'g>,
    /// The request's policy, chosen in code ([`Self::policy_options`]).
    policy_options: Option<crate::GovernanceOptions>,
    #[cfg(feature = "iceberg")]
    /// When true, use graph source fallback for resolution (set by `with_r2rml()`).
    graph_source_fallback: bool,
}

impl<'a, 'g> GraphQueryBuilder<'a, 'g> {
    /// Create a new builder (called by `Graph::query()`).
    pub(crate) fn new(graph: &'g Graph<'a>) -> Self {
        Self {
            graph,
            core: QueryCore::new(),
            policy_options: None,
            #[cfg(feature = "iceberg")]
            graph_source_fallback: false,
        }
    }

    // --- Shared setters ---

    /// Set the query input as JSON-LD.
    pub fn jsonld(mut self, json: &'g JsonValue) -> Self {
        self.core.set_jsonld(json);
        self
    }

    /// Set the query input as SPARQL.
    pub fn sparql(mut self, sparql: &'g str) -> Self {
        self.core.set_sparql(sparql);
        self
    }

    /// Enable tracking of all metrics (fuel, time, policy).
    pub fn track_all(mut self) -> Self {
        self.core.set_track_all();
        self
    }

    /// Set custom tracking options.
    pub fn tracking(mut self, opts: TrackingOptions) -> Self {
        self.core.set_tracking(opts);
        self
    }

    /// Set format configuration (used by `.execute_formatted()`).
    pub fn format(mut self, config: FormatterConfig) -> Self {
        self.core.set_format(config);
        self
    }

    /// Attach a cooperative cancellation handle.
    pub fn cancellation(mut self, cancellation: fluree_db_core::QueryCancellation) -> Self {
        self.core.set_cancellation(cancellation);
        self
    }

    /// Bind SPARQL variables to values; see [`QueryExecutionOptions::with_params`].
    pub fn params(mut self, params: fluree_db_sparql::ParamMap) -> Self {
        self.core.set_params(params);
        self
    }

    /// Set query execution controls.
    pub fn execution_options(mut self, options: QueryExecutionOptions) -> Self {
        self.core.set_execution_options(options);
        self
    }

    /// Choose the request's policy in code: identity, policy classes, an inline
    /// policy, policy values and `default-allow`.
    ///
    /// This replaces the selection the query would otherwise make for itself,
    /// in a JSON-LD body's `opts` or a SPARQL request's `# PRAGMA` lines; a
    /// caller that wants both reconciles them first. It is how a caller with
    /// policy options of its own (a command line's flags) reaches a SPARQL
    /// request, which has no `opts` to carry them. The verified identity still
    /// comes from the execution options, as it does for a selection the query
    /// makes.
    pub fn policy_options(mut self, opts: crate::GovernanceOptions) -> Self {
        self.policy_options = Some(opts);
        self
    }

    /// Enable R2RML/Iceberg support (feature-gated).
    ///
    /// Attaches actual R2RML provider objects so that GRAPH patterns
    /// targeting graph sources resolve via the R2RML/Iceberg engine.
    #[cfg(feature = "iceberg")]
    pub fn with_r2rml(mut self) -> Self {
        let shared = Arc::new(crate::graph_source::FlureeR2rmlProvider::new(
            self.graph.fluree,
        ));
        let provider: Arc<dyn R2rmlProvider + 'g> = shared.clone();
        let table_provider: Arc<dyn R2rmlTableProvider + 'g> = shared;
        self.core.r2rml = Some((provider, table_provider));
        self.core.set_r2rml();
        self.graph_source_fallback = true;
        self
    }

    // --- Terminal operations ---

    /// Validate builder configuration without executing.
    pub fn validate(&self) -> std::result::Result<(), BuilderErrors> {
        let errs = self.core.validate();
        if errs.is_empty() {
            Ok(())
        } else {
            Err(BuilderErrors(errs))
        }
    }

    /// Wrap a loaded view in the request's policy.
    ///
    /// A request selecting any policy is wrapped with it, gated on
    /// `has_any_policy_inputs` as on the `from`-driven path. One selecting nothing
    /// leaves the ledger's or source's configured defaults in force, and those
    /// leave an unconfigured ledger untouched.
    ///
    /// A SPARQL request selects policy with its `# PRAGMA identity` /
    /// `policy-class` / `policy-values` / `default-allow` directives, the
    /// counterpart of JSON-LD's body `opts`. Options set with
    /// [`Self::policy_options`] replace either.
    ///
    /// The verified identity does not arrive in the body either: it rides the
    /// builder's execution options from the auth layer, and without it an
    /// `f:IdentityRestricted` override control refuses a request the config would
    /// permit.
    async fn wrap_request_policy(&self, view: GraphDb) -> Result<GraphDb> {
        let mut opts = match (&self.policy_options, self.core.input.as_ref()) {
            (Some(opts), _) => opts.clone(),
            (None, Some(crate::view::QueryInput::JsonLd(json))) => {
                // A malformed `opts` block is the caller's mistake, so a 400.
                // `ApiError::query` would report it as an internal 500.
                crate::GovernanceOptions::from_json(json)
                    .map_err(|e| ApiError::invalid_query(e.to_string()))?
            }
            (None, Some(crate::view::QueryInput::Sparql(sparql))) => {
                crate::GovernanceOptions::from_sparql(sparql)
            }
            (None, None) => crate::GovernanceOptions::default(),
        };
        opts.server_identity = self.core.server_identity().cloned();
        // `has_any_policy_inputs`, not the narrower `selects_policy_set`: the
        // latter ignores a `default-allow: false` that arrives on its own, and
        // such a request must not take the unrestricted path.
        if opts.has_any_policy_inputs() {
            self.graph.fluree.wrap_policy(view, &opts).await
        } else {
            self.graph.fluree.wrap_policy_defaults(view).await
        }
    }

    /// Load the view for this handle's ledger and time, falling back to a graph
    /// source when enabled, and return it wrapped in the request's policy.
    ///
    /// Execution receives the view already wrapped and does not wrap it again.
    /// See [`Self::wrap_request_policy`] for which requests engage enforcement.
    async fn load_view(&self) -> Result<crate::view::GraphDb> {
        let address = self.graph.address()?;
        let spec = self.graph.time_spec()?;
        let result = self
            .graph
            .fluree
            .load_address_at(address, spec.clone())
            .await;

        // If graph source fallback is enabled and the ledger wasn't found,
        // try resolving as a graph source with a genesis snapshot.
        // The R2RML provider (stored in core.r2rml by with_r2rml()) checks
        // has_r2rml_mapping to detect graph sources without requiring
        // additional trait bounds beyond NameService.
        #[cfg(feature = "iceberg")]
        if self.graph_source_fallback
            && result
                .as_ref()
                .is_err_and(super::error::ApiError::is_not_found)
        {
            // The address may carry a `#graph` fragment; the source is its id.
            let gs_id = address.id().to_string();

            if let Some((r2rml, _)) = &self.core.r2rml {
                if r2rml.has_r2rml_mapping(&gs_id).await? {
                    // The shared resolver builds the genesis view, carries (or
                    // refuses) the handle's pin, and resolves the model config a
                    // governed source presents to `wrap_policy`. A `None` here
                    // is a record that vanished between the two lookups: keep
                    // the NotFound the ledger load produced.
                    let Some(db) = self
                        .graph
                        .fluree
                        .resolve_graph_source_address(address, &spec)
                        .await?
                    else {
                        return result;
                    };
                    // A governed source's configured defaults are its model's
                    // policy, resolved onto the view above.
                    return self.wrap_request_policy(db).await;
                }
            }
        }

        // Without the iceberg feature no graph source is served here. A mapped
        // one the target names is refused with what the build lacks, rather
        // than reported as a ledger that is not there.
        #[cfg(not(feature = "iceberg"))]
        if result
            .as_ref()
            .is_err_and(super::error::ApiError::is_not_found)
        {
            self.graph
                .fluree
                .refuse_unreadable_graph_source(address.id())
                .await?;
        }

        self.wrap_request_policy(result?).await
    }

    /// Execute the query and return raw [`QueryResult`].
    ///
    /// Loads the graph snapshot internally, then runs the query.
    /// When R2RML is enabled (via `.with_r2rml()`), falls back to graph source
    /// resolution if the ledger is not found, and routes through the R2RML-aware
    /// execution path so GRAPH patterns targeting graph sources resolve.
    pub async fn execute(mut self) -> Result<QueryResult> {
        let errs = self.core.validate();
        if !errs.is_empty() {
            return Err(ApiError::Builder(BuilderErrors(errs)));
        }

        let view = self.load_view().await?;
        let r2rml = self.core.r2rml.take();
        let execution = self.core.execution();
        let input = self.core.input.take().unwrap();
        match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.graph
                    .fluree
                    .query_view_with_r2rml_options(
                        &view,
                        input,
                        provider.as_ref(),
                        table_provider.as_ref(),
                        execution,
                    )
                    .await
            }
            None => {
                self.graph
                    .fluree
                    .query_with_options(&view, input, execution)
                    .await
            }
        }
    }

    /// Execute and return formatted JSON output.
    pub async fn execute_formatted(self) -> Result<JsonValue> {
        Ok(self.formatted(Render::Tree).await?.into_tree()?)
    }

    /// [`Self::execute_formatted`], serialized: the bytes `serde_json` writes
    /// for its value, written without building the value where the string
    /// formatter writes the same bytes, and held to the response-size limit
    /// ([`QueryExecutionOptions::with_max_response_bytes`]) as they are
    /// written.
    pub async fn execute_formatted_json_bytes(self) -> Result<Vec<u8>> {
        let limit = self.core.byte_limit();
        Ok(self
            .formatted(Render::Json)
            .await?
            .into_text(limit)?
            .into_bytes())
    }

    async fn formatted(mut self, render: Render) -> Result<Rendered> {
        let errs = self.core.validate();
        if !errs.is_empty() {
            return Err(ApiError::Builder(BuilderErrors(errs)));
        }

        let view = self.load_view().await?;
        let r2rml = self.core.r2rml.take();
        let execution = self.core.execution();
        let limit = execution.byte_limit();
        let format_config = self
            .core
            .format
            .take()
            .unwrap_or_else(|| self.core.default_format());
        let input = self.core.input.take().unwrap();

        // A subgraph ("crawl") projection over an R2RML graph source cannot use
        // native binary-index hydration (the source has no flakes); expand it
        // through the R2RML operator instead. Only a wildcard `["*"]` crawl is
        // handled here — any other shape returns `None` and falls through to the
        // normal path unchanged.
        #[cfg(feature = "iceberg")]
        if let Some(expanded) = crate::graph_source::crawl::maybe_expand_crawl(
            self.graph.fluree,
            &view,
            input.as_jsonld(),
            r2rml.as_ref().map(|(p, t)| (p.as_ref(), t.as_ref())),
            None,
            execution.clone(),
            &format_config,
        )
        .await?
        {
            return Ok(match render {
                Render::Tree => Rendered::Tree(expanded),
                _ => Rendered::Text(crate::format::tree_text(&expanded, false, limit)?),
            });
        }

        let result = match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.graph
                    .fluree
                    .query_view_with_r2rml_options(
                        &view,
                        input,
                        provider.as_ref(),
                        table_provider.as_ref(),
                        execution,
                    )
                    .await?
            }
            None => {
                self.graph
                    .fluree
                    .query_with_options(&view, input, execution)
                    .await?
            }
        };
        Ok(crate::format::render_async(
            &result,
            &result.context,
            view.as_graph_db_ref(),
            &format_config,
            view.policy(),
            None,
            render,
            limit,
        )
        .await?)
    }

    /// Execute with tracking (fuel, time, policy stats).
    pub async fn execute_tracked(
        self,
    ) -> std::result::Result<TrackedQueryResponse, TrackedErrorResponse> {
        self.tracked(Render::Tree)
            .await
            .and_then(TrackedAnswer::into_response)
    }

    /// [`Self::execute_tracked`], with the answer written as JSON text; see
    /// [`crate::ViewQueryBuilder::execute_tracked_json`]. What the server
    /// answers a tracked query on a graph source with.
    pub async fn execute_tracked_json(self) -> Result<TrackedJson> {
        let limit = self.core.byte_limit();
        self.tracked(Render::Json)
            .await
            .map_err(TrackedErrorResponse::into_api_error)?
            .into_json(limit)
    }

    async fn tracked(mut self, render: Render) -> TrackedOutcome {
        let errs = self.core.validate();
        if !errs.is_empty() {
            let msg = BuilderErrors(errs).to_string();
            return Err(TrackedErrorResponse::new(400, msg, None));
        }

        let db = self
            .load_view()
            .await
            // Not a blanket 404: `load_view` now also reports a malformed `opts`
            // block, which is a 400, and a load can fail for other reasons too.
            .map_err(|e| TrackedErrorResponse::from_api(e, None))?;
        let r2rml = self.core.r2rml.take();
        let format_config = self.core.format.take();
        let tracking = self.core.tracking.take();
        let execution = self.core.execution().rendering(render);
        let input = self.core.input.take().unwrap();

        // Intercept a virtual-dataset subgraph crawl BEFORE dispatch, exactly
        // like `execute_formatted` — otherwise the same crawl issued with
        // tracking headers falls through to native hydration and returns [].
        // The crawl records into the request's tracker, so it reports fuel,
        // time and policy as any tracked query does (mirrors
        // `FromQueryBuilder::execute_tracked`).
        #[cfg(feature = "iceberg")]
        if let Some(json) = input.as_jsonld() {
            let fc = format_config
                .clone()
                .unwrap_or_else(|| self.core.default_format());
            let tracker = crate::query::helpers::tracked_query_tracker(
                &crate::view::QueryInput::JsonLd(json),
                &tracking,
                None,
            );
            match crate::graph_source::crawl::maybe_expand_crawl(
                self.graph.fluree,
                &db,
                Some(json),
                r2rml.as_ref().map(|(p, t)| (p.as_ref(), t.as_ref())),
                Some(&tracker),
                execution.clone(),
                &fc,
            )
            .await
            {
                Ok(Some(expanded)) => {
                    return Ok(TrackedAnswer::tree(expanded, tracker.tally()));
                }
                Ok(None) => {}
                Err(e) => return Err(TrackedErrorResponse::from_api(e, tracker.tally())),
            }
        }

        match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.graph
                    .fluree
                    .query_tracked_with_r2rml_options(
                        &db,
                        input,
                        format_config,
                        tracking,
                        crate::R2rmlProviders {
                            provider: provider.as_ref(),
                            table_provider: table_provider.as_ref(),
                        },
                        execution,
                    )
                    .await
            }
            None => {
                self.graph
                    .fluree
                    .query_tracked_with_options(&db, input, format_config, tracking, execution)
                    .await
            }
        }
    }
}

// ============================================================================
// GraphSnapshotQueryBuilder (materialized — view already loaded)
// ============================================================================

/// Query builder from a materialized snapshot (used by both [`GraphSnapshot`] and [`StagedGraph`]).
///
/// The view is already loaded, so no additional I/O occurs for the load step.
///
/// # Example
///
/// ```ignore
/// let snapshot = fluree.graph("mydb:main").load().await?;
/// let result = snapshot.query().jsonld(&q).execute().await?;
/// ```
pub struct GraphSnapshotQueryBuilder<'a, 'v> {
    fluree: &'a Fluree,
    view: &'v GraphDb,
    core: QueryCore<'v>,
}

impl<'a: 'v, 'v> GraphSnapshotQueryBuilder<'a, 'v> {
    /// Create a new builder from a fluree reference and a view.
    pub fn new_from_parts(fluree: &'a Fluree, view: &'v GraphDb) -> Self {
        Self {
            fluree,
            view,
            core: QueryCore::new(),
        }
    }

    // --- Shared setters ---

    /// Set the query input as JSON-LD.
    pub fn jsonld(mut self, json: &'v JsonValue) -> Self {
        self.core.set_jsonld(json);
        self
    }

    /// Set the query input as SPARQL.
    pub fn sparql(mut self, sparql: &'v str) -> Self {
        self.core.set_sparql(sparql);
        self
    }

    /// Enable tracking of all metrics (fuel, time, policy).
    pub fn track_all(mut self) -> Self {
        self.core.set_track_all();
        self
    }

    /// Set custom tracking options.
    pub fn tracking(mut self, opts: TrackingOptions) -> Self {
        self.core.set_tracking(opts);
        self
    }

    /// Set format configuration (used by `.execute_formatted()`).
    pub fn format(mut self, config: FormatterConfig) -> Self {
        self.core.set_format(config);
        self
    }

    /// Attach a cooperative cancellation handle.
    pub fn cancellation(mut self, cancellation: fluree_db_core::QueryCancellation) -> Self {
        self.core.set_cancellation(cancellation);
        self
    }

    /// Bind SPARQL variables to values; see [`QueryExecutionOptions::with_params`].
    pub fn params(mut self, params: fluree_db_sparql::ParamMap) -> Self {
        self.core.set_params(params);
        self
    }

    /// Set query execution controls.
    pub fn execution_options(mut self, options: QueryExecutionOptions) -> Self {
        self.core.set_execution_options(options);
        self
    }

    /// Enable R2RML/Iceberg support (feature-gated).
    #[cfg(feature = "iceberg")]
    pub fn with_r2rml(mut self) -> Self {
        let shared = Arc::new(crate::graph_source::FlureeR2rmlProvider::new(self.fluree));
        let provider: Arc<dyn R2rmlProvider + 'v> = shared.clone();
        let table_provider: Arc<dyn R2rmlTableProvider + 'v> = shared;
        self.core.r2rml = Some((provider, table_provider));
        self.core.set_r2rml();
        self
    }

    // --- Terminal operations ---

    /// Validate builder configuration without executing.
    pub fn validate(&self) -> std::result::Result<(), BuilderErrors> {
        let errs = self.core.validate();
        if errs.is_empty() {
            Ok(())
        } else {
            Err(BuilderErrors(errs))
        }
    }

    /// Execute the query and return raw [`QueryResult`].
    pub async fn execute(mut self) -> Result<QueryResult> {
        let errs = self.core.validate();
        if !errs.is_empty() {
            return Err(ApiError::Builder(BuilderErrors(errs)));
        }

        let r2rml = self.core.r2rml.take();
        let execution = self.core.execution();
        let input = self.core.input.take().unwrap();
        match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.fluree
                    .query_view_with_r2rml_options(
                        self.view,
                        input,
                        provider.as_ref(),
                        table_provider.as_ref(),
                        execution,
                    )
                    .await
            }
            None => {
                self.fluree
                    .query_with_options(self.view, input, execution)
                    .await
            }
        }
    }

    /// Execute and return formatted JSON output.
    pub async fn execute_formatted(mut self) -> Result<JsonValue> {
        let errs = self.core.validate();
        if !errs.is_empty() {
            return Err(ApiError::Builder(BuilderErrors(errs)));
        }

        let r2rml = self.core.r2rml.take();
        let execution = self.core.execution();
        let format_config = self
            .core
            .format
            .take()
            .unwrap_or_else(|| self.core.default_format());
        let input = self.core.input.take().unwrap();
        let result = match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.fluree
                    .query_view_with_r2rml_options(
                        self.view,
                        input,
                        provider.as_ref(),
                        table_provider.as_ref(),
                        execution,
                    )
                    .await?
            }
            None => {
                self.fluree
                    .query_with_options(self.view, input, execution)
                    .await?
            }
        };
        Ok(result
            .format_async_for_view(self.view, &format_config)
            .await?)
    }

    /// Execute with tracking (fuel, time, policy stats).
    pub async fn execute_tracked(
        mut self,
    ) -> std::result::Result<TrackedQueryResponse, TrackedErrorResponse> {
        let errs = self.core.validate();
        if !errs.is_empty() {
            let msg = BuilderErrors(errs).to_string();
            return Err(TrackedErrorResponse::new(400, msg, None));
        }

        let r2rml = self.core.r2rml.take();
        let format_config = self.core.format.take();
        let tracking = self.core.tracking.take();
        let execution = self.core.execution();
        let input = self.core.input.take().unwrap();
        match r2rml.as_ref() {
            Some((provider, table_provider)) => {
                self.fluree
                    .query_tracked_with_r2rml_options(
                        self.view,
                        input,
                        format_config,
                        tracking,
                        crate::R2rmlProviders {
                            provider: provider.as_ref(),
                            table_provider: table_provider.as_ref(),
                        },
                        execution,
                    )
                    .await
            }
            None => {
                self.fluree
                    .query_tracked_with_options(
                        self.view,
                        input,
                        format_config,
                        tracking,
                        execution,
                    )
                    .await
            }
        }
        .and_then(crate::query::TrackedAnswer::into_response)
    }
}
