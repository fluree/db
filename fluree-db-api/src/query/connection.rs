use serde_json::Value as JsonValue;
use std::sync::Arc;

use crate::query::helpers::{
    charge_query_floor, connection_dataset_spec, connection_sparql_dataset_spec,
    extract_sparql_dataset_spec, parse_and_validate_sparql, parse_dataset_spec_as,
    tracked_query_tracker,
};
use crate::view::{DataSetDb, GraphDb, QueryInput};
use crate::{
    ApiError, DatasetSpec, Fluree, FormatterConfig, GovernanceOptions, PolicyContext,
    QueryExecutionOptions, QueryResult, Result,
};
use fluree_db_core::{TrackingOptions, VerifiedIdentity};
use fluree_db_query::r2rml::{R2rmlProvider, R2rmlTableProvider};

type TrackedResult<T> = std::result::Result<T, crate::query::TrackedErrorResponse>;

/// What a connection query's caller formats its result against.
///
/// Carries the view or dataset the query actually executed on, policy included.
/// Re-resolving the alias instead would produce an unwrapped view, and hydration
/// would then expand subjects the request was denied.
pub(crate) enum FormatTarget {
    /// The single view of a one-ledger query. Boxed because it is by far the
    /// larger variant and this rides an async fn's state machine, where frame
    /// size has overflowed the worker stack before (fluree/db#1408).
    Single(Box<GraphDb>),
    /// The dataset of a multi-ledger query, whose per-view policies hydration
    /// routes through for each home ledger.
    Dataset(DataSetDb),
}

impl Fluree {
    async fn prepare_single_view_for_connection(
        &self,
        spec: &DatasetSpec,
        qc_opts: &GovernanceOptions,
    ) -> Result<Option<GraphDb>> {
        let Some(view) = self.try_single_view_from_spec(spec).await? else {
            return Ok(None);
        };

        let source = &spec.default_graphs[0];
        let view = self
            .apply_source_or_global_policy(view, source, qc_opts)
            .await?;
        Ok(Some(view))
    }

    pub(crate) async fn build_dataset_for_connection(
        &self,
        spec: &DatasetSpec,
        qc_opts: &GovernanceOptions,
    ) -> Result<DataSetDb> {
        if qc_opts.has_any_policy_inputs() {
            self.build_dataset_view_with_policy(spec, qc_opts).await
        } else {
            self.build_dataset_view_as(spec, qc_opts.server_identity.as_ref())
                .await
        }
    }

    async fn prepare_single_view_for_connection_tracked(
        &self,
        spec: &DatasetSpec,
        qc_opts: &GovernanceOptions,
    ) -> TrackedResult<Option<GraphDb>> {
        // Box the view-load future: it drives the deep ledger-load / novelty-
        // rebuild chain, whose inline future would otherwise inflate this frame
        // (and the dispatcher frames above it) enough to overflow the default
        // ~2 MB worker stack on a plain `select *` query (fluree/db#1408).
        let view = Box::pin(self.try_single_view_from_spec(spec))
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;

        let Some(view) = view else {
            return Ok(None);
        };

        let source = &spec.default_graphs[0];
        let view = Box::pin(self.apply_source_or_global_policy(view, source, qc_opts))
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;
        Ok(Some(view))
    }

    async fn build_dataset_for_connection_tracked(
        &self,
        spec: &DatasetSpec,
        qc_opts: &GovernanceOptions,
    ) -> TrackedResult<DataSetDb> {
        let dataset = if qc_opts.has_any_policy_inputs() {
            self.build_dataset_view_with_policy(spec, qc_opts).await
        } else {
            self.build_dataset_view_as(spec, qc_opts.server_identity.as_ref())
                .await
        };
        dataset.map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))
    }

    async fn prepare_single_view_for_connection_with_policy(
        &self,
        spec: &DatasetSpec,
        policy: &PolicyContext,
    ) -> Result<Option<GraphDb>> {
        let Some(view) = self.try_single_view_from_spec(spec).await? else {
            return Ok(None);
        };
        let view = view.with_policy(Arc::new(policy.clone()));
        Ok(Some(view))
    }

    /// Execute a JSON-LD query via connection.
    ///
    /// This is the unified entry point for connection queries. It:
    /// 1. Parses dataset spec and options from query JSON
    /// 2. For single-ledger: builds a `GraphDb` and uses view API
    /// 3. For multi-ledger: builds a `DataSetDb` for proper merge
    /// 4. Applies policy wrappers if policy options are present
    pub async fn query_connection(&self, query_json: &JsonValue) -> Result<QueryResult> {
        self.query_connection_with_options(query_json, QueryExecutionOptions::default())
            .await
    }

    pub async fn query_connection_with_options(
        &self,
        query_json: &JsonValue,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let (spec, qc_opts) = connection_dataset_spec(query_json, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }

        if let Some(view) = self
            .prepare_single_view_for_connection(&spec, &qc_opts)
            .await?
        {
            return self
                .query_with_options(&view, query_json, options.on_the_datasets_view())
                .await;
        }

        // Multi-ledger: use DataSetDb
        let dataset = self.build_dataset_for_connection(&spec, &qc_opts).await?;

        self.query_dataset_with_options(&dataset, query_json, options)
            .await
    }

    /// Execute a JSON-LD connection query and return what the caller must format
    /// against alongside the result, so hydration is filtered by the same policy
    /// the rows were (issue #1259 for the multi-ledger routing).
    ///
    /// Mirrors the policy/r2rml combinations of [`Self::query_connection`],
    /// [`Self::query_connection_with_policy`],
    /// [`Self::query_connection_jsonld_with_r2rml`], and
    /// [`Self::query_connection_with_policy_and_r2rml`] in one place.
    pub(crate) async fn query_connection_jsonld_returning_target_with_options(
        &self,
        query_json: &JsonValue,
        policy: Option<&PolicyContext>,
        r2rml: Option<(&dyn R2rmlProvider, &dyn R2rmlTableProvider)>,
        options: QueryExecutionOptions,
    ) -> Result<(QueryResult, FormatTarget)> {
        let (spec, qc_opts) = connection_dataset_spec(query_json, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }

        // Single-ledger fast path — no dataset needed for formatting.
        let single = match policy {
            Some(p) => {
                self.prepare_single_view_for_connection_with_policy(&spec, p)
                    .await?
            }
            None => {
                self.prepare_single_view_for_connection(&spec, &qc_opts)
                    .await?
            }
        };
        if let Some(view) = single {
            let result = match r2rml {
                Some((rp, rtp)) => {
                    self.query_view_with_r2rml_options(
                        &view,
                        query_json,
                        rp,
                        rtp,
                        options.on_the_datasets_view(),
                    )
                    .await?
                }
                None => {
                    self.query_with_options(&view, query_json, options.on_the_datasets_view())
                        .await?
                }
            };
            return Ok((result, FormatTarget::Single(Box::new(view))));
        }

        // Multi-ledger: build the DataSetDb (with per-view policy) and keep it
        // alive so the formatter can route hydration per ledger.
        let dataset = match policy {
            Some(p) => apply_policy_to_dataset(self.build_dataset_view(&spec).await?, p),
            None => self.build_dataset_for_connection(&spec, &qc_opts).await?,
        };
        let result = match r2rml {
            Some((rp, rtp)) => {
                self.query_dataset_with_r2rml_options(&dataset, query_json, rp, rtp, options)
                    .await?
            }
            None => {
                self.query_dataset_with_options(&dataset, query_json, options)
                    .await?
            }
        };
        Ok((result, FormatTarget::Dataset(dataset)))
    }

    /// Execute a JSON-LD connection query with explicit R2RML providers.
    ///
    /// Uses graph source fallback for alias resolution: if a source in the
    /// dataset spec is not found as a ledger, it checks graph sources and
    /// creates a minimal genesis context tagged with the graph source ID.
    pub(crate) async fn query_connection_jsonld_with_r2rml_options(
        &self,
        query_json: &JsonValue,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let (spec, qc_opts) = connection_dataset_spec(query_json, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }

        if let Some(view) = self
            .prepare_single_view_for_connection(&spec, &qc_opts)
            .await?
        {
            return self
                .query_view_with_r2rml_options(
                    &view,
                    query_json,
                    r2rml_provider,
                    r2rml_table_provider,
                    options.on_the_datasets_view(),
                )
                .await;
        }

        // Multi-ledger dataset — use standard builder (graph source fallback
        // in dataset is deferred to the scan backend level)
        let dataset = self.build_dataset_for_connection(&spec, &qc_opts).await?;

        self.query_dataset_with_r2rml_options(
            &dataset,
            query_json,
            r2rml_provider,
            r2rml_table_provider,
            options,
        )
        .await
    }

    pub(crate) async fn query_connection_sparql_with_r2rml_options(
        &self,
        sparql: &str,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = connection_sparql_dataset_spec(&ast, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }

        let dataset = self.build_dataset_view(&spec).await?;
        self.query_dataset_with_r2rml_options(
            &dataset,
            sparql,
            r2rml_provider,
            r2rml_table_provider,
            options,
        )
        .await
    }

    /// Execute a connection query and return a tracked JSON-LD response.
    ///
    /// Uses GraphDb API for single-ledger, DataSetDb for multi-ledger.
    pub(crate) async fn query_connection_jsonld_tracked_with_options(
        &self,
        query_json: &JsonValue,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // Enforce the query floor up front: a sub-floor `max-fuel` fails here
        // (before parsing the dataset spec), matching the per-view tracked
        // path. On success `floor` is a throwaway used only to tally the floor
        // for connection-level parse/spec errors; the per-view delegate charges
        // its own floor downstream, so the reported fuel is never double-counted.
        let input = QueryInput::JsonLd(query_json);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let (spec, qc_opts) = connection_dataset_spec(query_json, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing ledger specification in connection query",
                floor.tally(),
            ));
        }

        // Box each downstream future (view prep, query execution, dataset
        // build): both the load-side (view prep) and the execute-side (query
        // run + hydration crawl) are deep async chains, and inlining their
        // futures here — plus in the dispatcher frames above — overflowed the
        // default ~2 MB worker stack on a plain `select *` query
        // (fluree/db#1408). Boxing keeps each on the heap so this frame is O(1).
        if let Some(view) =
            Box::pin(self.prepare_single_view_for_connection_tracked(&spec, &qc_opts)).await?
        {
            return Box::pin(self.query_tracked_with_options(
                &view,
                query_json,
                format_config,
                tracking_override,
                options.on_the_datasets_view(),
            ))
            .await;
        }

        // Multi-ledger: use DataSetDb
        let dataset = Box::pin(self.build_dataset_for_connection_tracked(&spec, &qc_opts)).await?;

        Box::pin(self.query_dataset_tracked_with_options(
            &dataset,
            query_json,
            format_config,
            tracking_override,
            options,
        ))
        .await
    }

    /// Compatibility alias: tracked connection query entrypoint.
    pub async fn query_connection_tracked(
        &self,
        query_json: &JsonValue,
    ) -> std::result::Result<crate::query::TrackedQueryResponse, crate::query::TrackedErrorResponse>
    {
        self.query_connection_jsonld_tracked_with_options(
            query_json,
            None,
            None,
            QueryExecutionOptions::default(),
        )
        .await
        .and_then(crate::query::TrackedAnswer::into_response)
    }

    /// Execute a JSON-LD query via connection with explicit policy context.
    ///
    /// Uses GraphDb API for single-ledger, DataSetDb for multi-ledger.
    pub(crate) async fn query_connection_with_policy_options(
        &self,
        query_json: &JsonValue,
        policy: &PolicyContext,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let (spec, _qc_opts) = connection_dataset_spec(query_json, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }

        if let Some(view) = self
            .prepare_single_view_for_connection_with_policy(&spec, policy)
            .await?
        {
            return self
                .query_with_options(&view, query_json, options.on_the_datasets_view())
                .await;
        }

        // Multi-ledger: use DataSetDb and apply explicit policy to each view
        let dataset = self.build_dataset_view(&spec).await?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_with_options(&dataset, query_json, options)
            .await
    }

    pub(crate) async fn query_connection_with_policy_and_r2rml_options(
        &self,
        query_json: &JsonValue,
        policy: &PolicyContext,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let (spec, _qc_opts) = connection_dataset_spec(query_json, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }

        if let Some(view) = self
            .prepare_single_view_for_connection_with_policy(&spec, policy)
            .await?
        {
            return self
                .query_view_with_r2rml_options(
                    &view,
                    query_json,
                    r2rml_provider,
                    r2rml_table_provider,
                    options.on_the_datasets_view(),
                )
                .await;
        }

        let dataset = self.build_dataset_view(&spec).await?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_with_r2rml_options(
            &dataset,
            query_json,
            r2rml_provider,
            r2rml_table_provider,
            options,
        )
        .await
    }

    pub(crate) async fn query_connection_jsonld_tracked_with_r2rml_options(
        &self,
        query_json: &JsonValue,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::JsonLd(query_json);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let (spec, qc_opts) = connection_dataset_spec(query_json, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing ledger specification in connection query",
                floor.tally(),
            ));
        }

        if let Some(view) = self
            .prepare_single_view_for_connection_tracked(&spec, &qc_opts)
            .await?
        {
            return self
                .query_tracked_with_r2rml_options(
                    &view,
                    query_json,
                    format_config,
                    tracking_override,
                    crate::R2rmlProviders {
                        provider: r2rml_provider,
                        table_provider: r2rml_table_provider,
                    },
                    options.on_the_datasets_view(),
                )
                .await;
        }

        let dataset = self
            .build_dataset_for_connection_tracked(&spec, &qc_opts)
            .await?;

        self.query_dataset_tracked_with_r2rml_options(
            &dataset,
            query_json,
            format_config,
            tracking_override,
            crate::R2rmlProviders {
                provider: r2rml_provider,
                table_provider: r2rml_table_provider,
            },
            options,
        )
        .await
    }

    pub(crate) async fn query_connection_jsonld_tracked_with_policy_and_r2rml_options(
        &self,
        query_json: &JsonValue,
        policy: &PolicyContext,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml: crate::R2rmlProviders<'_>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::JsonLd(query_json);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let (spec, _qc_opts) = connection_dataset_spec(query_json, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing ledger specification in connection query",
                floor.tally(),
            ));
        }

        let single_view = self
            .try_single_view_from_spec(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;

        if let Some(view) = single_view {
            let view = view.with_policy(Arc::new(policy.clone()));
            return self
                .query_tracked_with_r2rml_options(
                    &view,
                    query_json,
                    format_config,
                    tracking_override,
                    r2rml,
                    options.on_the_datasets_view(),
                )
                .await;
        }

        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_tracked_with_r2rml_options(
            &dataset,
            query_json,
            format_config,
            tracking_override,
            r2rml,
            options,
        )
        .await
    }

    /// Execute a connection query with explicit policy context and return a tracked JSON-LD response.
    ///
    /// Uses GraphDb API for single-ledger, DataSetDb for multi-ledger.
    pub(crate) async fn query_connection_jsonld_tracked_with_policy_options(
        &self,
        query_json: &JsonValue,
        policy: &PolicyContext,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::JsonLd(query_json);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let (spec, _qc_opts) = connection_dataset_spec(query_json, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing ledger specification in connection query",
                floor.tally(),
            ));
        }

        // Try single-ledger path (including with time spec)
        let single_view = self
            .try_single_view_from_spec(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;

        if let Some(view) = single_view {
            let view = view.with_policy(Arc::new(policy.clone()));
            return self
                .query_tracked_with_options(
                    &view,
                    query_json,
                    format_config,
                    tracking_override,
                    options.on_the_datasets_view(),
                )
                .await;
        }

        // Multi-ledger: use DataSetDb and apply explicit policy to each view
        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_tracked_with_options(
            &dataset,
            query_json,
            format_config,
            tracking_override,
            options,
        )
        .await
    }

    /// Explain a JSON-LD query via connection.
    ///
    /// Mirrors [`query_connection`] but emits the query plan rather than
    /// executing it. The dataset spec (including any time-travel `from`
    /// suffix like `mydb:main@t:5`) drives snapshot selection, so an
    /// `--at` explain returns the plan at that historical `t` rather than
    /// at HEAD.
    ///
    /// Multi-ledger dataset specs are rejected — explain is single-ledger
    /// (consistent with [`Fluree::explain`] taking a `GraphDb`).
    pub async fn explain_connection(&self, query_json: &JsonValue) -> Result<JsonValue> {
        self.explain_connection_with_opts(query_json, None).await
    }

    /// [`explain_connection`](Self::explain_connection) on behalf of an
    /// auth-layer-verified caller. The SPARQL counterpart takes the whole
    /// `GovernanceOptions`; the JSON-LD path parses those from the body, so
    /// only the one field a body cannot carry is passed here.
    ///
    /// The plan is computed against a policy-wrapped view, and without this
    /// an allow-listed caller's explain takes the *denied* branch of
    /// `merge_policy_opts` while its query takes the permitted one — the two
    /// plan against different views for the same request. That difference is
    /// not visible in today's explain output (a policy-wrapped view is never
    /// root, so both cases withhold statistics and emit the same plan), so
    /// this is consistency rather than a fix for an observable defect: it
    /// keeps explain honest if the output ever reflects the policy decision,
    /// and matches what the SPARQL path already does. `None` is anonymous.
    pub async fn explain_connection_with_opts(
        &self,
        query_json: &JsonValue,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<JsonValue> {
        let (spec, qc_opts) = parse_dataset_spec_as(query_json, server_identity)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection explain",
            ));
        }

        let Some(view) = self
            .prepare_single_view_for_connection(&spec, &qc_opts)
            .await?
        else {
            return Err(ApiError::invalid_query(
                "Multi-ledger datasets are not supported for explain; \
                 specify a single `from` ledger (with optional time-travel suffix).",
            ));
        };

        self.explain(&view, query_json).await
    }

    /// Explain a SPARQL query via connection. SPARQL counterpart to
    /// [`explain_connection`] — requires exactly one `FROM` (with optional
    /// time-travel suffix). Rejects `FROM NAMED` and multi-`FROM` queries,
    /// since the planner is single-ledger.
    pub async fn explain_connection_sparql(&self, sparql: &str) -> Result<JsonValue> {
        self.explain_connection_sparql_with_opts(sparql, &GovernanceOptions::default())
            .await
    }

    /// Explain with host-selected policy inputs, using the query's snapshot.
    pub async fn explain_connection_sparql_with_opts(
        &self,
        sparql: &str,
        opts: &GovernanceOptions,
    ) -> Result<JsonValue> {
        self.explain_connection_sparql_with_opts_and_params(sparql, opts, None)
            .await
    }

    /// [`Self::explain_connection_sparql_with_opts`] with `params` substituted,
    /// as [`QueryExecutionOptions::with_params`] would run the query.
    pub async fn explain_connection_sparql_with_opts_and_params(
        &self,
        sparql: &str,
        opts: &GovernanceOptions,
        params: Option<&fluree_db_sparql::ParamMap>,
    ) -> Result<JsonValue> {
        let ast = parse_and_validate_sparql(sparql, None)?;
        let spec = extract_sparql_dataset_spec(&ast)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL explain (no FROM)",
            ));
        }

        let Some(view) = self.prepare_single_view_for_connection(&spec, opts).await? else {
            return Err(ApiError::invalid_query(
                "Multi-ledger / FROM NAMED datasets are not supported for SPARQL explain; \
                 use a single `FROM <ledger:branch>` (with optional time-travel suffix).",
            ));
        };

        self.explain_sparql_with_params(&view, sparql, params).await
    }

    /// Execute a SPARQL query via connection (dataset specified via SPARQL `FROM` / `FROM NAMED`).
    ///
    /// Note: SPARQL connection queries allow dataset clauses because the dataset
    /// is being specified at the connection level.
    pub async fn query_connection_sparql(&self, sparql: &str) -> Result<QueryResult> {
        self.query_connection_sparql_with_options(sparql, QueryExecutionOptions::default())
            .await
    }

    pub async fn query_connection_sparql_with_options(
        &self,
        sparql: &str,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = connection_sparql_dataset_spec(&ast, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }

        let dataset = self.build_dataset_view(&spec).await?;
        self.query_dataset_with_options(&dataset, sparql, options)
            .await
    }

    pub(crate) async fn query_connection_sparql_with_policy_options(
        &self,
        sparql: &str,
        policy: &PolicyContext,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = connection_sparql_dataset_spec(&ast, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }

        let dataset = self.build_dataset_view(&spec).await?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_with_options(&dataset, sparql, options)
            .await
    }

    /// Execute a SPARQL connection query applying policy derived from
    /// [`GovernanceOptions`] (identity / policy-class / inline policy).
    ///
    /// SPARQL bodies carry no `opts` block, so the multi-query dispatcher
    /// passes the merged envelope/sub opts here explicitly. This mirrors
    /// `query_connection`'s opts→policy behaviour for JSON-LD: when the opts
    /// carry any policy input the dataset is built with policy
    /// (`build_dataset_view_with_policy`), otherwise it is the plain view.
    ///
    /// `r2rml` carries the graph-source providers; without them a graph source
    /// named in `FROM` scans nothing.
    pub(crate) async fn query_connection_sparql_with_opts_options(
        &self,
        sparql: &str,
        qc_opts: &GovernanceOptions,
        r2rml: Option<crate::R2rmlProviders<'_>>,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = connection_sparql_dataset_spec(&ast, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }

        let dataset = self.build_dataset_for_connection(&spec, qc_opts).await?;
        match r2rml {
            Some(r2rml) => {
                self.query_dataset_with_r2rml_options(
                    &dataset,
                    sparql,
                    r2rml.provider,
                    r2rml.table_provider,
                    options,
                )
                .await
            }
            None => {
                self.query_dataset_with_options(&dataset, sparql, options)
                    .await
            }
        }
    }

    pub(crate) async fn query_connection_sparql_with_policy_and_r2rml_options(
        &self,
        sparql: &str,
        policy: &PolicyContext,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = connection_sparql_dataset_spec(&ast, &options)?;

        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }

        let dataset = self.build_dataset_view(&spec).await?;
        let dataset = apply_policy_to_dataset(dataset, policy);
        self.query_dataset_with_r2rml_options(
            &dataset,
            sparql,
            r2rml_provider,
            r2rml_table_provider,
            options,
        )
        .await
    }

    /// Execute a SPARQL query via connection with tracking (dataset specified via SPARQL `FROM` / `FROM NAMED`).
    ///
    /// Note: Unlike JSON-LD connection queries, SPARQL always uses the dataset path because
    /// SPARQL FROM clauses specify the dataset and are incompatible with the single-view path
    /// (which validates against FROM clauses).
    pub async fn query_connection_sparql_tracked(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
    ) -> std::result::Result<crate::query::TrackedQueryResponse, crate::query::TrackedErrorResponse>
    {
        self.query_connection_sparql_tracked_with_options(
            sparql,
            format_config,
            tracking_override,
            QueryExecutionOptions::default(),
        )
        .await
    }

    pub async fn query_connection_sparql_tracked_with_options(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> std::result::Result<crate::query::TrackedQueryResponse, crate::query::TrackedErrorResponse>
    {
        self.query_connection_sparql_tracked_answer(
            sparql,
            format_config,
            tracking_override,
            options,
        )
        .await
        .and_then(crate::query::TrackedAnswer::into_response)
    }

    /// [`Self::query_connection_sparql_tracked_with_options`], in the form
    /// `options` asks for.
    pub(crate) async fn query_connection_sparql_tracked_answer(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::Sparql(sparql);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let ast = options
            .parse_sparql(sparql, None)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;
        let spec = connection_sparql_dataset_spec(&ast, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
                floor.tally(),
            ));
        }

        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;

        self.query_dataset_tracked_with_options(
            &dataset,
            sparql,
            format_config,
            tracking_override,
            options,
        )
        .await
    }

    pub async fn query_connection_sparql_tracked_with_r2rml(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
    ) -> std::result::Result<crate::query::TrackedQueryResponse, crate::query::TrackedErrorResponse>
    {
        self.query_connection_sparql_tracked_with_r2rml_options(
            sparql,
            format_config,
            tracking_override,
            r2rml_provider,
            r2rml_table_provider,
            QueryExecutionOptions::default(),
        )
        .await
    }

    pub async fn query_connection_sparql_tracked_with_r2rml_options(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> std::result::Result<crate::query::TrackedQueryResponse, crate::query::TrackedErrorResponse>
    {
        self.query_connection_sparql_tracked_with_r2rml_answer(
            sparql,
            format_config,
            tracking_override,
            r2rml_provider,
            r2rml_table_provider,
            options,
        )
        .await
        .and_then(crate::query::TrackedAnswer::into_response)
    }

    /// [`Self::query_connection_sparql_tracked_with_r2rml_options`], in the
    /// form `options` asks for.
    pub(crate) async fn query_connection_sparql_tracked_with_r2rml_answer(
        &self,
        sparql: &str,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::Sparql(sparql);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let ast = options
            .parse_sparql(sparql, None)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;
        let spec = connection_sparql_dataset_spec(&ast, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
                floor.tally(),
            ));
        }

        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;

        self.query_dataset_tracked_with_r2rml_options(
            &dataset,
            sparql,
            format_config,
            tracking_override,
            crate::R2rmlProviders {
                provider: r2rml_provider,
                table_provider: r2rml_table_provider,
            },
            options,
        )
        .await
    }

    pub(crate) async fn query_connection_sparql_tracked_with_policy_options(
        &self,
        sparql: &str,
        policy: &PolicyContext,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::Sparql(sparql);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let ast = options
            .parse_sparql(sparql, None)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;
        let spec = connection_sparql_dataset_spec(&ast, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
                floor.tally(),
            ));
        }

        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;
        let dataset = apply_policy_to_dataset(dataset, policy);

        self.query_dataset_tracked_with_options(
            &dataset,
            sparql,
            format_config,
            tracking_override,
            options,
        )
        .await
    }

    /// Tracked SPARQL connection query applying policy derived from
    /// [`GovernanceOptions`]. Opts→policy twin of
    /// [`Self::query_connection_sparql_tracked`], used by the multi-query
    /// dispatcher for policy-enforced SPARQL aliases under tracking.
    pub(crate) async fn query_connection_sparql_tracked_with_opts_options(
        &self,
        sparql: &str,
        qc_opts: &GovernanceOptions,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml: Option<crate::R2rmlProviders<'_>>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::Sparql(sparql);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let ast = options
            .parse_sparql(sparql, None)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;
        let spec = connection_sparql_dataset_spec(&ast, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
                floor.tally(),
            ));
        }

        let dataset = self
            .build_dataset_for_connection_tracked(&spec, qc_opts)
            .await?;

        match r2rml {
            Some(r2rml) => {
                self.query_dataset_tracked_with_r2rml_options(
                    &dataset,
                    sparql,
                    format_config,
                    tracking_override,
                    r2rml,
                    options,
                )
                .await
            }
            None => {
                self.query_dataset_tracked_with_options(
                    &dataset,
                    sparql,
                    format_config,
                    tracking_override,
                    options,
                )
                .await
            }
        }
    }

    pub(crate) async fn query_connection_sparql_tracked_with_policy_and_r2rml_options(
        &self,
        sparql: &str,
        policy: &PolicyContext,
        format_config: Option<FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml: crate::R2rmlProviders<'_>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        // See `query_connection_jsonld_tracked` for the up-front floor enforcement.
        let input = QueryInput::Sparql(sparql);
        let floor = tracked_query_tracker(&input, &tracking_override, None);
        charge_query_floor(&floor)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, floor.tally()))?;
        let ast = options
            .parse_sparql(sparql, None)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;
        let spec = connection_sparql_dataset_spec(&ast, &options)
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, floor.tally()))?;

        if spec.is_empty() {
            return Err(crate::query::TrackedErrorResponse::new(
                400,
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
                floor.tally(),
            ));
        }

        let dataset = self
            .build_dataset_view(&spec)
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, None))?;
        let dataset = apply_policy_to_dataset(dataset, policy);

        self.query_dataset_tracked_with_r2rml_options(
            &dataset,
            sparql,
            format_config,
            tracking_override,
            r2rml,
            options,
        )
        .await
    }

    /// Apply per-source or global policy to a view.
    ///
    /// Per-source policy takes precedence if present, otherwise global policy is used.
    /// If neither has policy, applies configured ledger defaults.
    pub(crate) async fn apply_source_or_global_policy(
        &self,
        view: crate::view::GraphDb,
        source: &crate::dataset::GraphSource,
        global_opts: &crate::GovernanceOptions,
    ) -> Result<crate::view::GraphDb> {
        // Per-source policy takes precedence
        if let Some(policy_override) = source.policy_override() {
            if policy_override.has_policy() {
                let mut opts = policy_override.to_query_connection_options();
                // The override comes from the request body; the verified
                // identity that gates config overrides is request-level.
                opts.server_identity = global_opts.server_identity.clone();
                return self.wrap_policy(view, &opts).await;
            }
        }
        // Fall back to global policy if present
        if global_opts.has_any_policy_inputs() {
            self.wrap_policy(view, global_opts).await
        } else {
            self.wrap_policy_defaults(view).await
        }
    }
}

fn apply_policy_to_dataset(mut dataset: DataSetDb, policy: &PolicyContext) -> DataSetDb {
    let policy = Arc::new(policy.clone());

    dataset.default = dataset
        .default
        .into_iter()
        .map(|v| v.with_policy(Arc::clone(&policy)))
        .collect();

    dataset.named = dataset
        .named
        .into_iter()
        .map(|(k, v)| (k, v.with_policy(Arc::clone(&policy))))
        .collect();

    dataset
}

#[cfg(test)]
mod tests {
    use crate::query::helpers::{reset_sparql_parse_count, sparql_parse_count};
    use crate::{FlureeBuilder, GovernanceOptions, QueryExecutionOptions, SparqlParse};
    use std::sync::Arc;

    const SPARQL: &str = "SELECT ?s FROM <handoff/conn:main> WHERE { ?s ?p ?o }";

    fn handed_off() -> QueryExecutionOptions {
        QueryExecutionOptions::default().with_sparql_parse(Arc::new(SparqlParse::new(SPARQL)))
    }

    /// The tracked connection query and the stream dataset build read the
    /// request's handed-over parse rather than parsing its text again.
    #[tokio::test]
    async fn connection_sparql_paths_read_the_handed_off_parse() {
        let fluree = FlureeBuilder::memory().build_memory();
        fluree.create_ledger("handoff/conn").await.unwrap();

        let options = handed_off();
        reset_sparql_parse_count();
        fluree
            .query_connection_sparql_tracked_with_options(SPARQL, None, None, options)
            .await
            .unwrap_or_else(|e| panic!("tracked query: {e:?}"));
        assert_eq!(sparql_parse_count(), 0, "the tracked query parsed again");

        // Bindings substitute into a copy of the handed-off parse: still none.
        let mut params = fluree_db_sparql::ParamMap::new();
        params.insert("o".into(), serde_json::json!({"@id": "http://ex.org/a"}));
        let options = handed_off().with_params(params);
        reset_sparql_parse_count();
        fluree
            .query_connection_sparql_tracked_with_options(SPARQL, None, None, options)
            .await
            .unwrap_or_else(|e| panic!("bound tracked query: {e:?}"));
        assert_eq!(sparql_parse_count(), 0, "the bound query parsed again");

        let options = handed_off();
        reset_sparql_parse_count();
        fluree
            .build_stream_dataset_for_sparql_with_options(
                SPARQL,
                &GovernanceOptions::default(),
                &options,
            )
            .await
            .expect("stream dataset");
        assert_eq!(
            sparql_parse_count(),
            0,
            "the stream dataset build parsed again"
        );
    }
}
