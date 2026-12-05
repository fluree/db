//! Delta Lake graph sources: R2RML mappings over Delta tables.
//!
//! Registration stores the mapping and publishes a `GraphSourceType::Delta`
//! record; at query time [`DeltaSource`] serves the R2RML provider's scans. A
//! table is resolved to one version the first time a query touches it and
//! every later scan or count in that query reads the same version. A
//! materialize read resolves its own version on every call.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use fluree_db_delta::{
    ColumnFilter, DeltaError, DeltaGsConfig, DeltaIoConfig, DeltaSnapshot, DeltaTable, FilterOp,
    FilterValue, Placement, TopK, UnityConfig,
};
use fluree_db_iceberg::config::MappingSource;
use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType};
use fluree_db_query::error::{QueryError, Result as QueryResult};
use fluree_db_query::r2rml::{
    ColumnBatchStream, ScanCmpOp, ScanFilter, ScanOrder, ScanTopK, ScanValue, SourceTime,
    TableWatermark, TermOrder,
};
use fluree_db_tabular::FieldType;
use futures::StreamExt;
use tracing::{info, warn};

use super::catalog_session::IcebergCatalogSession;
use super::config::R2rmlMappingInput;
use super::r2rml::MaterializeScan;

/// Registration request for a Delta graph source.
#[derive(Debug, Clone)]
pub struct DeltaCreateConfig {
    pub name: String,
    pub branch: Option<String>,
    /// Directory the mapping's `rr:tableName`s resolve beneath.
    pub root: Option<String>,
    /// Explicit table name → table location.
    pub tables: BTreeMap<String, String>,
    /// Unity Catalog, through which every table without a `tables` entry is
    /// found and read. Excludes `root`.
    pub unity: Option<UnityConfig>,
    pub io: DeltaIoConfig,
    pub mapping: R2rmlMappingInput,
    pub mapping_media_type: Option<String>,
    /// Model ledger supplying policy and schema.
    pub model: Option<String>,
    pub default_allow: Option<bool>,
    /// Materialization: rows a column marks as deleted; see
    /// [`DeltaGsConfig::delete`].
    pub delete: Option<fluree_db_iceberg::DeleteConvention>,
    /// Materialization: the column that orders a key's rows; see
    /// [`DeltaGsConfig::order_by`].
    pub order_by: Option<String>,
}

/// The flat Azure service-principal fields the CLI and HTTP surfaces accept.
/// `client_secret_env` names an environment variable read where the tables are
/// read, so the secret itself is never stored; `client_secret` is a literal.
/// A principal that signs in with a certificate gives `client_certificate`
/// (PEM text: the private key and the certificate) or its `_env` instead.
#[derive(Debug, Clone, Default)]
pub struct DeltaAzureFields {
    pub tenant_id: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub client_secret_env: Option<String>,
    pub client_certificate: Option<String>,
    pub client_certificate_env: Option<String>,
}

impl DeltaAzureFields {
    /// `None` when no field is set (ambient credentials). A partial set is an
    /// error: silently falling back to ambient credentials would read with an
    /// identity the caller did not name. The one rule every surface uses
    /// ([`super::surface::azure_auth`]).
    pub fn into_auth(self) -> crate::Result<Option<fluree_db_delta::AzureAuth>> {
        let client_secret = super::surface::secret_field(
            "azure_client_secret",
            self.client_secret,
            "azure_client_secret_env",
            self.client_secret_env,
        )?;
        let certificate = super::surface::secret_field(
            "azure_client_certificate",
            self.client_certificate,
            "azure_client_certificate_env",
            self.client_certificate_env,
        )?;
        Ok(super::surface::azure_auth(
            self.tenant_id,
            self.client_id,
            client_secret,
            certificate,
        )?)
    }
}

/// The flat Unity Catalog fields the CLI and HTTP surfaces accept. A secret
/// arrives as the surface resolved it: a literal, or the name of an
/// environment variable read where the tables are read.
#[derive(Debug, Clone, Default)]
pub struct DeltaUnityFields {
    /// The Databricks workspace URL.
    pub uri: Option<String>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub bearer: Option<fluree_db_iceberg::ConfigValue>,
    pub oauth2_client_id: Option<String>,
    pub oauth2_client_secret: Option<fluree_db_iceberg::ConfigValue>,
    /// Defaults to the workspace's own token endpoint.
    pub oauth2_token_url: Option<String>,
    /// Defaults to `all-apis`.
    pub oauth2_scope: Option<String>,
}

impl DeltaUnityFields {
    /// `None` when no field is set. Catalog fields without a workspace, or a
    /// workspace without exactly one way to authenticate, are errors: the
    /// catalog-auth rule every surface uses
    /// ([`super::surface::CatalogAuthFields`]).
    pub fn into_config(self) -> crate::Result<Option<UnityConfig>> {
        let auth = super::surface::CatalogAuthFields {
            bearer: self.bearer.map(|token| ("auth_bearer", token)),
            oauth2_token_url: self.oauth2_token_url,
            oauth2_client_id: self.oauth2_client_id,
            oauth2_client_secret: self
                .oauth2_client_secret
                .map(|secret| ("oauth2_client_secret", secret)),
            oauth2_scope: self.oauth2_scope,
            ..Default::default()
        };
        Ok(super::surface::unity_config(
            self.uri,
            self.catalog,
            self.schema,
            auth,
        )?)
    }
}

impl DeltaCreateConfig {
    /// A source whose tables live under `root`.
    pub fn new(
        name: impl Into<String>,
        root: impl Into<String>,
        mapping_content: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            branch: None,
            root: Some(root.into()),
            tables: BTreeMap::new(),
            unity: None,
            io: DeltaIoConfig::default(),
            mapping: R2rmlMappingInput::Content(mapping_content.into()),
            mapping_media_type: None,
            model: None,
            default_allow: None,
            delete: None,
            order_by: None,
        }
    }

    /// A source whose tables are named in Unity Catalog.
    pub fn in_unity(
        name: impl Into<String>,
        unity: UnityConfig,
        mapping_content: impl Into<String>,
    ) -> Self {
        let mut config = Self::new(name, "", mapping_content);
        config.root = None;
        config.unity = Some(unity);
        config
    }

    /// Mark deleted rows by a column's values when materializing.
    pub fn with_delete_convention(
        mut self,
        convention: fluree_db_iceberg::DeleteConvention,
    ) -> Self {
        self.delete = Some(convention);
        self
    }

    /// Order one key's rows by `column` when materializing.
    pub fn with_order_by(mut self, column: impl Into<String>) -> Self {
        self.order_by = Some(column.into());
        self
    }

    pub fn effective_branch(&self) -> &str {
        self.branch.as_deref().unwrap_or("main")
    }

    pub fn graph_source_id(&self) -> String {
        format!("{}:{}", self.name, self.effective_branch())
    }

    /// The persisted config, with the mapping's stored address filled in.
    pub fn to_gs_config(&self, mapping_address: &str) -> DeltaGsConfig {
        let media_type = self.mapping_media_type.clone().unwrap_or_else(|| {
            fluree_db_r2rml::loader::MappingFormat::resolve(None, mapping_address)
                .media_type()
                .to_string()
        });
        DeltaGsConfig {
            root: self.root.clone(),
            tables: self.tables.clone(),
            unity: self.unity.clone(),
            io: self.io.clone(),
            mapping: Some(MappingSource {
                source: mapping_address.to_string(),
                media_type: Some(media_type),
            }),
            delete: self.delete.clone(),
            order_by: self.order_by.clone(),
            model: self.model.clone(),
            model_instance: None,
            default_allow: self.default_allow,
        }
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self.name.trim().is_empty() {
            return Err(crate::ApiError::Config(
                "graph source name must not be empty".to_string(),
            ));
        }
        if self.name.contains(':') {
            return Err(crate::ApiError::Config(format!(
                "graph source name '{}' may not contain ':'",
                self.name
            )));
        }
        self.to_gs_config("")
            .validate()
            .map_err(|e| crate::ApiError::Config(e.to_string()))?;
        // Read once here, as given, rather than on every query that loads
        // the stored config. A variable or a reference is read where it
        // resolves, at the first sign-in.
        if let Some(fluree_db_delta::AzureAuth::ClientCertificate {
            certificate: fluree_db_iceberg::ConfigValue::Literal(text),
            ..
        }) = &self.io.azure
        {
            fluree_db_delta::check_client_certificate_pem(text)
                .map_err(|e| crate::ApiError::Config(e.to_string()))?;
        }
        Ok(())
    }
}

/// What `create_delta_graph_source` reports back.
#[derive(Debug, Clone)]
pub struct DeltaCreateResult {
    pub graph_source_id: String,
    pub mapping_source: String,
    pub triples_map_count: usize,
    pub table_names: Vec<String>,
    pub mapping_validated: bool,
    /// Mapped tables that opened at registration, with their current version.
    pub table_versions: BTreeMap<String, u64>,
    /// Mapped tables that could not be read at registration, and why. The
    /// source is registered regardless: a table may not exist yet, or the
    /// registering process may lack the credentials the query process has.
    pub table_warnings: Vec<String>,
    pub model_warnings: Vec<String>,
    /// Advisories about the mapping as the source's queries will read it: a
    /// `keylessMap` for each map no `f:key` proves subject-unique, which
    /// queries deduplicate (a Delta table reports no key of its own).
    pub diagnostics: Vec<fluree_db_r2rml::emit::Diagnostic>,
}

impl crate::Fluree {
    /// Register a Delta graph source: compile and store the mapping, probe each
    /// mapped table, and publish the record.
    pub async fn create_delta_graph_source(
        &self,
        config: DeltaCreateConfig,
    ) -> crate::Result<DeltaCreateResult> {
        let graph_source_id = config.graph_source_id();
        info!(graph_source_id = %graph_source_id, "Creating Delta graph source");
        config.validate()?;
        let (model_instance, model_warnings) =
            self.validate_source_model(config.model.as_deref()).await?;

        let registered = self
            .register_r2rml_mapping(
                &graph_source_id,
                &config.mapping,
                config.mapping_media_type.as_deref(),
                super::r2rml::SqlQueryPolicy::Refuse,
            )
            .await?;
        let (triples_map_count, table_names, mapping_validated) = registered.summary();
        let mut gs_config = config.to_gs_config(&registered.address);
        gs_config.model_instance = model_instance;

        // An unresolvable secret is a registration error, not a table warning.
        let io = gs_config
            .io
            .hydrate(self.secret_resolver())
            .await
            .map_err(|e| crate::ApiError::Config(e.to_string()))?;
        let unity = match &gs_config.unity {
            Some(unity) => Some(
                unity
                    .hydrate(self.secret_resolver())
                    .await
                    .map_err(|e| crate::ApiError::Config(e.to_string()))?,
            ),
            None => None,
        };
        let mut table_versions = BTreeMap::new();
        let mut table_warnings = Vec::new();
        for table_name in &table_names {
            // Exactly the columns a scan of this table will project.
            let mut columns: Vec<String> = registered
                .compiled
                .iter()
                .flat_map(|m| m.find_maps_for_table(table_name))
                .flat_map(|tm| tm.referenced_columns())
                .map(str::to_string)
                .collect();
            columns.sort();
            columns.dedup();
            let probed = async {
                let table = open_placed(
                    &gs_config,
                    unity.as_ref(),
                    &io,
                    table_name,
                    self.identity_context(),
                )
                .await?;
                let snapshot = table
                    .snapshot(fluree_db_delta::VersionSelector::Latest)
                    .await?;
                // Planning surfaces a mapped column the table lacks, or one of
                // a type the batch model cannot carry, now rather than at the
                // first query.
                snapshot.batch_schema(&columns)?;
                Ok::<_, DeltaError>(snapshot.version())
            }
            .await;
            match probed {
                Ok(version) => {
                    table_versions.insert(table_name.clone(), version);
                }
                // A name the config cannot place is a registration error, not a
                // table that might appear later.
                Err(DeltaError::Config(e)) => return Err(crate::ApiError::Config(e)),
                // So is storage the instance's policy refuses (a host identity,
                // a bucket off the allowlist): the configuration decides it,
                // and no later query could read the table. The typed refusal a
                // query would report.
                Err(DeltaError::Identity(refusal)) if refusal.is_configuration_refusal() => {
                    return Err(super::delta_catalog::config_error(DeltaError::Identity(
                        refusal,
                    )))
                }
                Err(e) => {
                    warn!(graph_source_id = %graph_source_id, table = %table_name, error = %e, "Delta table probe failed; registering anyway");
                    table_warnings.push(format!("table '{table_name}': {e}"));
                }
            }
        }

        let config_json = gs_config
            .to_json()
            .map_err(|e| crate::ApiError::Config(e.to_string()))?;
        self.publisher()?
            .publish_graph_source(
                &config.name,
                config.effective_branch(),
                GraphSourceType::Delta,
                &config_json,
                &[],
            )
            .await?;

        // A Delta table reports no key, so this reads no table: a map's keys
        // are what the mapping declares, whether its table loaded or not.
        let diagnostics = match &registered.compiled {
            Some(compiled) => {
                super::r2rml::registered_keyless_maps(
                    &super::r2rml::FlureeR2rmlProvider::new(self),
                    &graph_source_id,
                    compiled,
                    super::iceberg_validate::QueryTables::Alias,
                    super::iceberg_validate::KeyRemedy::Declare,
                )
                .await
            }
            None => Vec::new(),
        };

        info!(graph_source_id = %graph_source_id, mapping_address = %registered.address, "Created Delta graph source");
        Ok(DeltaCreateResult {
            graph_source_id,
            mapping_source: registered.address,
            triples_map_count,
            table_names,
            mapping_validated,
            table_versions,
            table_warnings,
            model_warnings,
            diagnostics,
        })
    }

    /// Open the Delta table at `location` the way this instance's graph
    /// sources read one: `io`'s secret references resolved with the
    /// instance's resolver, and the host's own AWS or Azure credentials used
    /// only as its host-identity policy allows (`aws` and its bucket
    /// allowlist, `azure`). An embedder that reads a table outside a graph
    /// source opens it here rather than with [`DeltaTable::open`], which
    /// takes the identity context explicitly.
    ///
    /// A host-identity refusal is the typed [`QueryError`] a query reports
    /// for it; any other failure is a configuration error naming the table.
    pub async fn open_delta_table(
        &self,
        name: &str,
        location: &str,
        io: &DeltaIoConfig,
    ) -> crate::Result<DeltaTable> {
        let io = io
            .hydrate(self.secret_resolver())
            .await
            .map_err(super::delta_catalog::config_error)?;
        DeltaTable::open(name, location, &io, self.identity_context())
            .map_err(super::delta_catalog::config_error)
    }
}

/// Open `table_name` where `config` places it. `unity` and `io` are the
/// config's own, hydrated; Unity's auth is built under `identity`.
pub(crate) async fn open_placed(
    config: &DeltaGsConfig,
    unity: Option<&UnityConfig>,
    io: &DeltaIoConfig,
    table_name: &str,
    identity: &fluree_db_iceberg::IdentityContext,
) -> Result<DeltaTable, DeltaError> {
    match (config.placement(table_name)?, unity) {
        (Placement::Unity(full_name), Some(unity)) => {
            DeltaTable::open_in_unity(table_name, unity, &full_name, io, identity).await
        }
        (Placement::Path(location), _) => DeltaTable::open(table_name, &location, io, identity),
        (Placement::Unity(full_name), None) => Err(DeltaError::Config(format!(
            "table '{full_name}' is placed in a catalog the source does not have"
        ))),
    }
}

/// One Delta source for the life of one query.
pub(crate) struct DeltaSource {
    graph_source_id: String,
    config: DeltaGsConfig,
    /// Table name → the version this query reads. First resolution wins, so a
    /// commit landing mid-query cannot split a query across two versions. One
    /// cell per table: tables resolve concurrently, and concurrent readers of
    /// one table share a single log replay.
    snapshots: std::sync::Mutex<HashMap<String, Arc<tokio::sync::OnceCell<DeltaSnapshot>>>>,
}

impl DeltaSource {
    pub(crate) fn open(record: &GraphSourceRecord) -> QueryResult<Self> {
        let config = DeltaGsConfig::from_json(&record.config)
            .and_then(|c| c.validate().map(|()| c))
            .map_err(|e| {
                QueryError::Internal(format!(
                    "Delta graph source '{}': {e}",
                    record.graph_source_id
                ))
            })?;
        Ok(Self {
            graph_source_id: record.graph_source_id.to_string(),
            config,
            snapshots: std::sync::Mutex::new(HashMap::new()),
        })
    }

    /// The version of `table_name` this query reads: `pin` resolved against the
    /// table's log, else its latest version.
    async fn snapshot(
        &self,
        fluree: &crate::Fluree,
        session: &IcebergCatalogSession,
        table_name: &str,
        pin: Option<SourceTime>,
    ) -> QueryResult<DeltaSnapshot> {
        let cell = Arc::clone(
            self.snapshots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(table_name.to_string())
                .or_default(),
        );
        cell.get_or_try_init(|| self.resolve(fluree, session, table_name, pin))
            .await
            .cloned()
    }

    /// Warm the versions of `table_names` concurrently, so a multi-table query
    /// does not replay its logs one after another. Failures are left for the
    /// scan that needs the table to report.
    pub(crate) async fn prefetch(
        &self,
        fluree: &crate::Fluree,
        session: &IcebergCatalogSession,
        table_names: &[String],
        pin: Option<SourceTime>,
    ) {
        futures::future::join_all(
            table_names
                .iter()
                .map(|table| self.snapshot(fluree, session, table, pin)),
        )
        .await;
    }

    async fn resolve(
        &self,
        fluree: &crate::Fluree,
        session: &IcebergCatalogSession,
        table_name: &str,
        pin: Option<SourceTime>,
    ) -> QueryResult<DeltaSnapshot> {
        let (placement, table, snapshot) = self.replay(fluree, table_name, pin).await?;
        let located = match &placement {
            Placement::Path(location) => location.as_str(),
            Placement::Unity(_) => table.location(),
        };

        session.record_snapshot(
            IcebergCatalogSession::snapshot_key(&self.graph_source_id, table_name),
            TableWatermark {
                metadata_location: format!("{}@v{}", located, snapshot.version()),
                snapshot_id: i64::try_from(snapshot.version()).ok(),
                sequence_number: None,
            },
        );
        Ok(snapshot)
    }

    /// `table_name` replayed to `pin`, outside the per-query memo that
    /// [`Self::snapshot`] keeps.
    async fn replay(
        &self,
        fluree: &crate::Fluree,
        table_name: &str,
        pin: Option<SourceTime>,
    ) -> QueryResult<(Placement, DeltaTable, DeltaSnapshot)> {
        if fluree_db_r2rml::mapping::LogicalTable::is_sql_query_alias(table_name) {
            return Err(QueryError::InvalidQuery(format!(
                "Graph source '{}': rr:sqlQuery logical tables are not supported by Delta \
                 graph sources; use rr:tableName",
                self.graph_source_id
            )));
        }
        let placement = self
            .config
            .placement(table_name)
            .map_err(|e| self.query_error(table_name, e))?;
        let table = fluree
            .r2rml_cache()
            .delta_table(
                &self.graph_source_id,
                table_name,
                &placement,
                &self.config,
                fluree.identity_context(),
                &fluree_db_iceberg::DiskArtifactCache::for_dir(&fluree.binary_store_cache_dir()),
            )
            .await
            .map_err(|e| self.query_error(table_name, e))?;
        let snapshot = table
            .snapshot(version_selector(table_name, pin)?)
            .await
            .map_err(|e| self.query_error(table_name, e))?;
        Ok((placement, table, snapshot))
    }

    /// The latest version of `table_name`, as a materialize consumer's pin.
    pub(crate) async fn latest_version(
        &self,
        fluree: &crate::Fluree,
        table_name: &str,
    ) -> QueryResult<i64> {
        version_id(table_name, self.latest(fluree, table_name).await?.version())
    }

    /// The latest version of `table_name`, outside any query: what the
    /// source's `info` describes.
    pub(crate) async fn latest(
        &self,
        fluree: &crate::Fluree,
        table_name: &str,
    ) -> QueryResult<DeltaSnapshot> {
        let (_, _, snapshot) = self.replay(fluree, table_name, None).await?;
        Ok(snapshot)
    }

    /// One materialize window of `table_name`, ending at version `to` (`None` =
    /// latest): the changes after `from` from the table's change data feed, or
    /// the `to` version whole when there is no `from` or the feed cannot serve
    /// the window. `row_budget` (`0` = none) cuts a change window at a commit
    /// boundary; see [`MaterializeScan::stopped_at`].
    ///
    /// Not through [`Self::snapshot`]: a materialize consumer reads one table at
    /// several versions through one provider, and that memo would answer every
    /// later pin with the first version resolved.
    pub(crate) async fn materialize_scan(
        &self,
        fluree: &crate::Fluree,
        table_name: &str,
        projection: &[String],
        from: Option<i64>,
        to: Option<i64>,
        row_budget: i64,
    ) -> QueryResult<MaterializeScan> {
        let pin = to.map(SourceTime::SnapshotId);
        let (_, _, snapshot) = self.replay(fluree, table_name, pin).await?;
        let head = snapshot.version();
        let to_snapshot_id = Some(version_id(table_name, head)?);
        let whole = |reason: Option<&str>| -> QueryResult<MaterializeScan> {
            if let Some(reason) = reason {
                warn!(
                    graph_source_id = %self.graph_source_id,
                    table = %table_name,
                    from_version = ?from,
                    to_version = head,
                    reason,
                    "materialize: reading the Delta table version whole. Deletes made since \
                     the watermark do not reach the target on a whole read; enable the \
                     table's change data feed (delta.enableChangeDataFeed) for them to"
                );
            }
            Ok(MaterializeScan {
                to_snapshot_id,
                incremental: false,
                window_age_ms: None,
                to_sequence: None,
                change_feed: false,
                stopped_at: None,
                stream: self.stream(&snapshot, table_name, projection, &[], ScanOrder::Any)?,
            })
        };
        let Some(from) = from else {
            return whole(None);
        };
        let Ok(after) = u64::try_from(from) else {
            return whole(Some("the watermark is not a Delta version"));
        };
        match after.cmp(&head) {
            std::cmp::Ordering::Equal => {
                return Ok(MaterializeScan {
                    to_snapshot_id,
                    incremental: true,
                    window_age_ms: Some(0),
                    to_sequence: None,
                    change_feed: true,
                    stopped_at: None,
                    stream: Box::pin(futures::stream::empty()),
                });
            }
            std::cmp::Ordering::Greater => {
                return whole(Some(
                    "the watermark is past the table's version: the table was replaced or \
                     restored",
                ));
            }
            std::cmp::Ordering::Less => {}
        }
        let budget = u64::try_from(row_budget).ok().filter(|rows| *rows > 0);
        match snapshot.changes_since(after, projection, budget).await {
            Ok(changes) => {
                info!(
                    graph_source_id = %self.graph_source_id,
                    table = %table_name,
                    from_version = after,
                    to_version = head,
                    row_budget = ?budget,
                    "materialize: reading the Delta change data feed"
                );
                Ok(MaterializeScan {
                    to_snapshot_id,
                    incremental: true,
                    // Every version the feed moves past is persisted, so the
                    // watermark never trails the log far enough to be cleaned.
                    window_age_ms: None,
                    to_sequence: None,
                    change_feed: true,
                    stopped_at: Some(changes.stopped_at),
                    stream: self.query_stream(changes.stream, table_name, head),
                })
            }
            Err(DeltaError::ChangeFeedUnavailable { reason, .. }) => whole(Some(&reason)),
            Err(e) => Err(self.query_error(table_name, e)),
        }
    }

    /// The rows `table_name` holds at `version`, narrowed by `filters` where
    /// the reader can state them exactly.
    pub(crate) async fn rows_at(
        &self,
        fluree: &crate::Fluree,
        table_name: &str,
        version: i64,
        filters: &[ScanFilter],
    ) -> QueryResult<ColumnBatchStream> {
        let pin = Some(SourceTime::SnapshotId(version));
        let (_, _, snapshot) = self.replay(fluree, table_name, pin).await?;
        self.stream(&snapshot, table_name, &[], filters, ScanOrder::Any)
    }

    /// The pinned version's row count from the log, when it provably equals a
    /// scan's; see [`DeltaSnapshot::exact_row_count`].
    pub(crate) async fn row_count(
        &self,
        fluree: &crate::Fluree,
        session: &IcebergCatalogSession,
        table_name: &str,
        non_null_cols: &[String],
        pin: Option<SourceTime>,
    ) -> QueryResult<Option<u64>> {
        let snapshot = self.snapshot(fluree, session, table_name, pin).await?;
        snapshot
            .exact_row_count(non_null_cols)
            .await
            .map_err(|e| self.query_error(table_name, e))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn scan(
        &self,
        fluree: &crate::Fluree,
        session: &IcebergCatalogSession,
        table_name: &str,
        projection: &[String],
        filters: &[ScanFilter],
        topk: Option<&ScanTopK>,
        order: ScanOrder,
        pin: Option<SourceTime>,
    ) -> QueryResult<ColumnBatchStream> {
        let snapshot = self.snapshot(fluree, session, table_name, pin).await?;
        match topk.and_then(|topk| best_rows(&snapshot, filters, topk)) {
            Some(top) => {
                info!(
                    graph_source_id = %self.graph_source_id,
                    table_name = %table_name,
                    version = snapshot.version(),
                    projection = ?projection,
                    order_by = %top.column,
                    ascending = top.ascending,
                    k = top.k,
                    "Starting Delta table scan for the best rows"
                );
                let stream = snapshot
                    .scan_top_k(projection, &top)
                    .map_err(|e| self.query_error(table_name, e))?;
                Ok(self.query_stream(stream, table_name, snapshot.version()))
            }
            None => self.stream(&snapshot, table_name, projection, filters, order),
        }
    }

    fn stream(
        &self,
        snapshot: &DeltaSnapshot,
        table_name: &str,
        projection: &[String],
        filters: &[ScanFilter],
        order: ScanOrder,
    ) -> QueryResult<ColumnBatchStream> {
        let columns = snapshot.columns();
        let filters: Vec<ColumnFilter> = filters
            .iter()
            .flat_map(|filter| {
                let field_type = columns
                    .iter()
                    .find(|(name, ..)| *name == filter.column)
                    .and_then(|(_, field_type, _)| *field_type);
                column_filters(filter, field_type)
            })
            .collect();
        info!(
            graph_source_id = %self.graph_source_id,
            table_name = %table_name,
            version = snapshot.version(),
            projection = ?projection,
            filters = filters.len(),
            ?order,
            "Starting Delta table scan"
        );
        let stream = match order {
            ScanOrder::Deterministic => snapshot.scan_in_order(projection, &filters),
            ScanOrder::Any => snapshot.scan(projection, &filters),
        }
        .map_err(|e| self.query_error(table_name, e))?;
        Ok(self.query_stream(stream, table_name, snapshot.version()))
    }

    /// A reader stream in query errors, naming `version` when a file it needs
    /// has been removed.
    fn query_stream(
        &self,
        stream: fluree_db_delta::DeltaBatchStream,
        table_name: &str,
        version: u64,
    ) -> ColumnBatchStream {
        let graph_source_id = self.graph_source_id.clone();
        let table = table_name.to_string();
        Box::pin(stream.map(move |batch| {
            batch.map_err(|e| {
                // The log replayed, so the version exists; its data does not.
                if e.is_missing_file() {
                    return QueryError::InvalidQuery(format!(
                        "Delta graph source '{graph_source_id}': version {version} of table \
                         '{table}' can no longer be read — a data file it references has been \
                         removed from storage (VACUUM or data retention)"
                    ));
                }
                delta_query_error(&graph_source_id, &table, e)
            })
        }))
    }

    fn query_error(&self, table_name: &str, error: DeltaError) -> QueryError {
        delta_query_error(&self.graph_source_id, table_name, error)
    }
}

/// What to ask the reader for when the engine keeps only the best `topk.k`
/// rows, or `None` when a plain scan must serve it: a filter could drop a row
/// the reader counted, or the column's values do not sort as its terms do.
fn best_rows(snapshot: &DeltaSnapshot, filters: &[ScanFilter], topk: &ScanTopK) -> Option<TopK> {
    if !filters.is_empty() {
        return None;
    }
    let (_, field_type, _) = snapshot
        .columns()
        .into_iter()
        .find(|(name, ..)| *name == topk.sort_column)?;
    sorts_as_its_terms(field_type?, topk.order, topk.datatype.as_deref()).then(|| TopK {
        column: topk.sort_column.clone(),
        k: topk.k,
        ascending: topk.ascending,
        required: topk.required_columns.clone(),
    })
}

/// Whether two values of a `field_type` column compare as the terms the
/// mapping makes of them do, under the engine's `order` and the mapping's
/// `datatype`: the same way, and equal only when the values are. The reader
/// leaves out a row whose value is behind the k-th, which is wrong for a row
/// whose term ties with it: two integers past 2^24 are one `xsd:float`, and
/// the query's next sort key then decides between them.
///
/// An integer column sorts as its terms only under a datatype that holds its
/// every value: one past the datatype's range (300 as `xsd:byte`) is not a
/// number to the engine, and sorts apart from those that are.
///
/// A float's statistics do not place a NaN, and the reader keeps none for a
/// boolean or a binary column.
fn sorts_as_its_terms(field_type: FieldType, order: TermOrder, datatype: Option<&str>) -> bool {
    use fluree_vocab::xsd;
    match field_type {
        FieldType::String => order == TermOrder::Lexical,
        FieldType::Int32 => matches!(
            datatype,
            Some(xsd::INT | xsd::LONG | xsd::INTEGER | xsd::DECIMAL)
        ),
        FieldType::Int64 => matches!(datatype, Some(xsd::LONG | xsd::INTEGER | xsd::DECIMAL)),
        FieldType::Decimal { .. } => datatype == Some(xsd::DECIMAL),
        FieldType::Date => order == TermOrder::Date,
        FieldType::Timestamp | FieldType::TimestampTz => order == TermOrder::Instant,
        _ => false,
    }
}

/// A pushed filter in the reader's terms: none, one, or the two bounds of a
/// range.
///
/// The engine compares the terms the mapping makes of a column's cells, and
/// the reader the cells. A filter is given to the reader only where the two
/// agree, or where the cells it keeps are the ones whose terms pass: a float
/// read as `xsd:double` is the double nearest its shortest decimal form,
/// another value, so its bound is moved to the float whose term is the first
/// to pass. What is not stated here the engine applies on its own, as it does
/// every filter.
fn column_filters(filter: &ScanFilter, field_type: Option<FieldType>) -> Vec<ColumnFilter> {
    use fluree_vocab::xsd;
    let op = match filter.op {
        ScanCmpOp::Eq => FilterOp::Eq,
        ScanCmpOp::NotEq => FilterOp::NotEq,
        ScanCmpOp::Lt => FilterOp::Lt,
        ScanCmpOp::LtEq => FilterOp::LtEq,
        ScanCmpOp::Gt => FilterOp::Gt,
        ScanCmpOp::GtEq => FilterOp::GtEq,
        ScanCmpOp::In => FilterOp::In,
    };
    let datatype = filter.datatype.as_deref();
    let of = |(op, value)| ColumnFilter {
        column: filter.column.clone(),
        op,
        value,
    };
    match field_type {
        Some(FieldType::Decimal { scale, .. }) if datatype == Some(xsd::DECIMAL) => {
            decimal_bound(op, &filter.value, scale)
                .map(of)
                .into_iter()
                .collect()
        }
        Some(FieldType::Decimal { .. }) => Vec::new(),
        Some(FieldType::Float32) => float_bounds::<f32>(op, &filter.value, datatype)
            .into_iter()
            .map(of)
            .collect(),
        Some(FieldType::Float64) => float_bounds::<f64>(op, &filter.value, datatype)
            .into_iter()
            .map(of)
            .collect(),
        Some(FieldType::Int32 | FieldType::Int64)
            if !integers_are_their_terms(&filter.value, datatype) =>
        {
            Vec::new()
        }
        _ => cell_value(&filter.value)
            .map(|value| of((op, value)))
            .into_iter()
            .collect(),
    }
}

/// A value the reader compares with a cell of its own kind.
fn cell_value(value: &ScanValue) -> Option<FilterValue> {
    Some(match value {
        ScanValue::Bool(b) => FilterValue::Bool(*b),
        ScanValue::Int(n) => FilterValue::Int(*n),
        ScanValue::Date(days) => FilterValue::Date(*days),
        ScanValue::Str(s) => FilterValue::Str(s.clone()),
        ScanValue::TemplateKey(raw) => FilterValue::Raw(raw.clone()),
        ScanValue::Timestamp { micros, tz } => FilterValue::Timestamp {
            micros: *micros,
            tz: *tz,
        },
        ScanValue::Set(members) => {
            FilterValue::Set(members.iter().map(cell_value).collect::<Option<_>>()?)
        }
        ScanValue::Double(_) | ScanValue::Decimal { .. } => return None,
    })
}

/// Whether an integer column's cells compare with `value` as their terms
/// under `datatype` do. As `xsd:float` or `xsd:double` a cell past 2^24 or
/// 2^53 is the nearest value the type holds, which can sit on the other side
/// of a bound that far out; one nearer zero has every cell on its own side.
fn integers_are_their_terms(value: &ScanValue, datatype: Option<&str>) -> bool {
    use fluree_vocab::xsd;
    let exact_below: u64 = match datatype {
        Some(xsd::FLOAT) => 1 << 24,
        Some(xsd::DOUBLE) => 1 << 53,
        _ => return true,
    };
    match value {
        ScanValue::Int(n) => n.unsigned_abs() < exact_below,
        ScanValue::Set(members) => members
            .iter()
            .all(|member| integers_are_their_terms(member, datatype)),
        _ => true,
    }
}

/// `value` against a decimal column of `scale`, as the column's unscaled
/// values: the same comparison, or for a value with digits past the scale,
/// the one that keeps the same cells (`> 1.005` is `> 1.00` at scale 2).
/// `None` for a value that is no decimal or integer, or that equals no cell.
fn decimal_bound(op: FilterOp, value: &ScanValue, scale: i8) -> Option<(FilterOp, FilterValue)> {
    if let (FilterOp::In, ScanValue::Set(members)) = (op, value) {
        let members = members
            .iter()
            .map(|member| Some(decimal_bound(FilterOp::Eq, member, scale)?.1))
            .collect::<Option<_>>()?;
        return Some((op, FilterValue::Set(members)));
    }
    let (unscaled, at) = match value {
        ScanValue::Int(n) => (i128::from(*n), 0),
        ScanValue::Decimal { unscaled, scale } => (*unscaled, *scale),
        _ => return None,
    };
    let finer = i32::from(scale) - i32::from(at);
    let step = 10i128.checked_pow(finer.unsigned_abs())?;
    if finer >= 0 {
        return Some((op, FilterValue::Decimal(unscaled.checked_mul(step)?)));
    }
    let below = unscaled.div_euclid(step);
    let op = match op {
        _ if unscaled.rem_euclid(step) == 0 => op,
        FilterOp::Gt | FilterOp::GtEq => FilterOp::Gt,
        FilterOp::Lt | FilterOp::LtEq => FilterOp::LtEq,
        FilterOp::Eq | FilterOp::NotEq | FilterOp::In => return None,
    };
    Some((op, FilterValue::Decimal(below)))
}

/// A floating-point cell, which the engine reads as a term of another value.
trait FloatCell: Copy + PartialEq {
    /// The cell nearest `text`, a decimal numeral.
    fn nearest(text: &str) -> Option<Self>;
    fn next_above(self) -> Self;
    fn next_below(self) -> Self;
    fn in_filter(self) -> FilterValue;
    /// The value of the term a mapping with `datatype` makes of this cell, or
    /// `None` under a datatype whose terms are not the cells in their order.
    fn term(self, datatype: &str) -> Option<f64>;
}

impl FloatCell for f32 {
    fn nearest(text: &str) -> Option<Self> {
        text.parse().ok()
    }
    fn next_above(self) -> Self {
        self.next_up()
    }
    fn next_below(self) -> Self {
        self.next_down()
    }
    fn in_filter(self) -> FilterValue {
        FilterValue::Float(self)
    }
    fn term(self, datatype: &str) -> Option<f64> {
        use fluree_vocab::xsd;
        match datatype {
            // A float term compares as the float it is.
            xsd::FLOAT => Some(self.into()),
            // The cell's shortest decimal form, read as a double: 0.1 where
            // the float is 0.100000001490116.
            xsd::DOUBLE if self.is_finite() => self.to_string().parse().ok(),
            xsd::DOUBLE => Some(self.into()),
            _ => None,
        }
    }
}

impl FloatCell for f64 {
    fn nearest(text: &str) -> Option<Self> {
        text.parse().ok()
    }
    fn next_above(self) -> Self {
        self.next_up()
    }
    fn next_below(self) -> Self {
        self.next_down()
    }
    fn in_filter(self) -> FilterValue {
        FilterValue::Double(self)
    }
    fn term(self, datatype: &str) -> Option<f64> {
        // As `xsd:float` a double is rounded, and many cells are one term.
        (datatype == fluree_vocab::xsd::DOUBLE).then_some(self)
    }
}

/// The cells of a floating-point column whose terms pass `op value`, as
/// bounds on the cells: empty when they are not stated (a NaN, a set with a
/// member no single cell equals, a datatype the cells are not read under).
///
/// A term's value rises with its cell's, so the cells that pass a comparison
/// are those from one cell up, or down, and that cell is within a step or two
/// of the value. Each candidate is tried with the engine's own comparison.
fn float_bounds<F: FloatCell>(
    op: FilterOp,
    value: &ScanValue,
    datatype: Option<&str>,
) -> Vec<(FilterOp, FilterValue)> {
    let Some(datatype) = datatype else {
        return Vec::new();
    };
    match (op, value) {
        (FilterOp::In, ScanValue::Set(members)) => {
            // Each member as the one cell that equals it.
            let cells: Option<Vec<FilterValue>> = members
                .iter()
                .map(
                    |member| match float_range::<F>(FilterOp::Eq, member, datatype)? {
                        (Some(from), Some(up_to)) if from == up_to => Some(from.in_filter()),
                        _ => None,
                    },
                )
                .collect();
            cells
                .map(|cells| vec![(FilterOp::In, FilterValue::Set(cells))])
                .unwrap_or_default()
        }
        (FilterOp::In, _) | (_, ScanValue::Set(_)) => Vec::new(),
        _ => {
            let Some((from, up_to)) = float_range::<F>(op, value, datatype) else {
                return Vec::new();
            };
            from.map(|cell| (FilterOp::GtEq, cell.in_filter()))
                .into_iter()
                .chain(up_to.map(|cell| (FilterOp::LtEq, cell.in_filter())))
                .collect()
        }
    }
}

/// The first and the last cell whose term passes `op value`, either absent
/// when the cells that pass have no end on that side.
fn float_range<F: FloatCell>(
    op: FilterOp,
    value: &ScanValue,
    datatype: &str,
) -> Option<(Option<F>, Option<F>)> {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let (literal, numeral) = numeric_literal(value)?;
    let near = F::nearest(&numeral)?;
    let passes = |wanted: &'static [std::cmp::Ordering]| {
        let literal = &literal;
        move |cell: F| {
            cell.term(datatype)
                .and_then(|term| fluree_db_core::FlakeValue::Double(term).numeric_cmp(literal))
                .is_some_and(|order| wanted.contains(&order))
        }
    };
    let from = |wanted| first_passing(near, F::next_above, F::next_below, passes(wanted));
    let up_to = |wanted| first_passing(near, F::next_below, F::next_above, passes(wanted));
    Some(match op {
        FilterOp::Gt => (Some(from(&[Greater])?), None),
        FilterOp::GtEq => (Some(from(&[Greater, Equal])?), None),
        FilterOp::Lt => (None, Some(up_to(&[Less])?)),
        FilterOp::LtEq => (None, Some(up_to(&[Less, Equal])?)),
        FilterOp::Eq => (Some(from(&[Greater, Equal])?), Some(up_to(&[Less, Equal])?)),
        FilterOp::NotEq | FilterOp::In => return None,
    })
}

/// A number a FILTER compares with, as the engine holds it and as a numeral.
fn numeric_literal(value: &ScanValue) -> Option<(fluree_db_core::FlakeValue, String)> {
    use fluree_db_core::FlakeValue;
    match value {
        ScanValue::Int(n) => Some((FlakeValue::Long(*n), n.to_string())),
        ScanValue::Double(d) if !d.is_nan() => Some((FlakeValue::Double(*d), format!("{d:e}"))),
        ScanValue::Decimal { unscaled, scale } => {
            let digits = unscaled.unsigned_abs().to_string();
            let sign = if *unscaled < 0 { "-" } else { "" };
            let numeral = match usize::try_from(*scale) {
                Ok(places) => {
                    let digits = format!("{digits:0>width$}", width = places + 1);
                    let (whole, fraction) = digits.split_at(digits.len() - places);
                    format!("{sign}{whole}.{fraction}")
                }
                Err(_) => format!(
                    "{sign}{digits}{}",
                    "0".repeat(usize::from(scale.unsigned_abs()))
                ),
            };
            let decimal = fluree_db_core::coerce_value(
                FlakeValue::String(numeral.clone()),
                fluree_vocab::xsd::DECIMAL,
            )
            .ok()?;
            matches!(decimal, FlakeValue::Decimal(_)).then_some((decimal, numeral))
        }
        _ => None,
    }
}

/// Cells this far from the one nearest a value are not looked at: the first
/// cell to pass is the nearest or one beside it.
const STEPS_FROM_NEAREST: usize = 4;

/// The cell furthest `outward` that passes, where the cells that pass are
/// those from one cell `inward`. `None` when none near `near` is that cell.
fn first_passing<F: FloatCell>(
    near: F,
    inward: fn(F) -> F,
    outward: fn(F) -> F,
    passes: impl Fn(F) -> bool,
) -> Option<F> {
    let mut cell = near;
    let mut steps = 0;
    while !passes(cell) {
        cell = inward(cell);
        steps += 1;
        if steps > STEPS_FROM_NEAREST {
            return None;
        }
    }
    loop {
        let next = outward(cell);
        if next == cell || !passes(next) {
            return Some(cell);
        }
        cell = next;
        steps += 1;
        if steps > 2 * STEPS_FROM_NEAREST {
            return None;
        }
    }
}

/// A Delta version is the format's own state identifier, so `@snapshot:<n>`
/// names it directly.
fn version_selector(
    table_name: &str,
    pin: Option<SourceTime>,
) -> QueryResult<fluree_db_delta::VersionSelector> {
    use fluree_db_delta::VersionSelector;
    Ok(match pin {
        None => VersionSelector::Latest,
        Some(SourceTime::AsOfTimestampMs(ms)) => VersionSelector::AsOfTimestampMs(ms),
        Some(SourceTime::SnapshotId(id)) => {
            VersionSelector::Version(u64::try_from(id).map_err(|_| {
                QueryError::SnapshotNotFound {
                    table: table_name.to_string(),
                    snapshot_id: id,
                }
            })?)
        }
    })
}

/// A Delta version as the snapshot id the materialize API carries.
fn version_id(table_name: &str, version: u64) -> QueryResult<i64> {
    i64::try_from(version).map_err(|_| {
        QueryError::Internal(format!(
            "Delta table '{table_name}': version {version} does not fit a snapshot id"
        ))
    })
}

fn delta_query_error(graph_source_id: &str, table_name: &str, error: DeltaError) -> QueryError {
    match error {
        DeltaError::VersionNotFound { version, .. } => QueryError::SnapshotNotFound {
            table: table_name.to_string(),
            snapshot_id: i64::try_from(version).unwrap_or(i64::MAX),
        },
        DeltaError::NoVersionAtTime {
            requested_ms,
            oldest_ms,
            ..
        } => QueryError::NoSnapshotAtTime {
            table: table_name.to_string(),
            requested: crate::time_resolve::epoch_ms_to_iso(requested_ms),
            oldest: oldest_ms.map(crate::time_resolve::epoch_ms_to_iso),
        },
        DeltaError::ColumnNotFound { .. } => {
            QueryError::InvalidQuery(format!("Delta graph source '{graph_source_id}': {error}"))
        }
        DeltaError::Catalog {
            table,
            message,
            denied: true,
        } => QueryError::CatalogAccessDenied {
            table,
            // As for Iceberg: no AWS identity in a query client's error.
            message: crate::graph_source::iceberg_catalog::query_safe_denial(
                "Delta catalog denied access",
                message,
            ),
        },
        // The catalog identity's own refusals: the codes an Iceberg source
        // reports for them.
        DeltaError::Identity(refusal) => {
            let fallback =
                format!("Delta graph source '{graph_source_id}', table '{table_name}': {refusal}");
            crate::graph_source::iceberg_catalog::identity_query_error(refusal)
                .unwrap_or(QueryError::Internal(fallback))
        }
        other => QueryError::Internal(format!(
            "Delta graph source '{graph_source_id}', table '{table_name}': {other}"
        )),
    }
}

/// The mapping reference of a Delta record, if it has one; `Err` when
/// its config does not parse.
pub(crate) fn mapping_source(
    record: &GraphSourceRecord,
) -> std::result::Result<Option<MappingSource>, String> {
    DeltaGsConfig::from_json(&record.config)
        .map(|c| c.mapping)
        .map_err(|e| e.to_string())
}

pub(crate) fn policy_config(record: &GraphSourceRecord) -> super::r2rml::SourcePolicy {
    DeltaGsConfig::from_json(&record.config).ok().map_or_else(
        super::r2rml::SourcePolicy::default,
        |c| super::r2rml::SourcePolicy {
            model: c.model,
            model_instance: c.model_instance,
            default_allow: c.default_allow,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_delta::AzureAuth;

    fn pushed(
        field_type: FieldType,
        datatype: &str,
        op: ScanCmpOp,
        value: ScanValue,
    ) -> Vec<(FilterOp, FilterValue)> {
        let filter = ScanFilter {
            column: "c".to_string(),
            op,
            value,
            datatype: Some(datatype.to_string()),
        };
        column_filters(&filter, Some(field_type))
            .into_iter()
            .map(|f| (f.op, f.value))
            .collect()
    }

    #[test]
    fn a_decimal_bound_is_stated_at_its_columns_scale() {
        use fluree_vocab::xsd;
        let column = FieldType::Decimal {
            precision: 18,
            scale: 2,
        };
        let decimal = |unscaled, scale| ScanValue::Decimal { unscaled, scale };
        let one = |op, value| pushed(column, xsd::DECIMAL, op, value);
        let at = |op, unscaled| vec![(op, FilterValue::Decimal(unscaled))];

        assert_eq!(
            one(ScanCmpOp::Gt, ScanValue::Int(15_000)),
            at(FilterOp::Gt, 1_500_000)
        );
        // 15000 as the engine gives it: 15 at scale -3.
        assert_eq!(
            one(ScanCmpOp::LtEq, decimal(15, -3)),
            at(FilterOp::LtEq, 1_500_000)
        );
        assert_eq!(one(ScanCmpOp::Eq, decimal(5, 1)), at(FilterOp::Eq, 50));
        // Between two values of the column: 1.005 is past 1.00 and short of
        // 1.01, and -1.005 past -1.01 and short of -1.00.
        assert_eq!(one(ScanCmpOp::Gt, decimal(1005, 3)), at(FilterOp::Gt, 100));
        assert_eq!(
            one(ScanCmpOp::GtEq, decimal(1005, 3)),
            at(FilterOp::Gt, 100)
        );
        assert_eq!(
            one(ScanCmpOp::Lt, decimal(1005, 3)),
            at(FilterOp::LtEq, 100)
        );
        assert_eq!(
            one(ScanCmpOp::LtEq, decimal(-1005, 3)),
            at(FilterOp::LtEq, -101)
        );
        assert_eq!(
            one(ScanCmpOp::Gt, decimal(-1005, 3)),
            at(FilterOp::Gt, -101)
        );
        assert_eq!(one(ScanCmpOp::Eq, decimal(1005, 3)), vec![]);
        assert_eq!(
            one(
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(1), decimal(25, 1)])
            ),
            vec![(
                FilterOp::In,
                FilterValue::Set(vec![FilterValue::Decimal(100), FilterValue::Decimal(250)])
            )]
        );
        assert_eq!(
            one(
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(1), decimal(1005, 3)])
            ),
            vec![]
        );

        // Not a double, whose value a decimal bound would round; not past
        // what 128 bits hold; and not under a datatype that rounds the cells.
        assert_eq!(one(ScanCmpOp::Gt, ScanValue::Double(1.5)), vec![]);
        assert_eq!(one(ScanCmpOp::Gt, decimal(i128::MAX, 0)), vec![]);
        assert_eq!(
            pushed(column, xsd::DOUBLE, ScanCmpOp::Gt, ScanValue::Int(1)),
            vec![]
        );
    }

    /// The cells near a bound, and both zeros.
    fn cells_near<F: FloatCell>(value: &ScanValue) -> Vec<F> {
        let mut cells = vec![F::nearest("-0").unwrap(), F::nearest("0").unwrap()];
        if let Some(near) = numeric_literal(value).and_then(|(_, numeral)| F::nearest(&numeral)) {
            let (mut below, mut above) = (near, near);
            cells.push(near);
            for _ in 0..3 {
                below = below.next_below();
                above = above.next_above();
                cells.extend([below, above]);
            }
        }
        cells
    }

    /// Whether the reader keeps `cell` under `bounds`, comparing by value.
    fn kept<F: FloatCell>(
        cell: F,
        bounds: &[(FilterOp, FilterValue)],
        order: fn(&F, &FilterValue) -> Option<std::cmp::Ordering>,
    ) -> bool {
        use std::cmp::Ordering::{Equal, Greater, Less};
        bounds.iter().all(|(op, bound)| match op {
            FilterOp::GtEq => matches!(order(&cell, bound), Some(Greater | Equal)),
            FilterOp::LtEq => matches!(order(&cell, bound), Some(Less | Equal)),
            other => panic!("a float bound is a range, not {other:?}"),
        })
    }

    #[test]
    fn a_float_bound_keeps_the_cells_whose_terms_pass() {
        use fluree_db_core::FlakeValue;
        use fluree_vocab::xsd;
        use std::cmp::Ordering::{Equal, Greater, Less};

        let decimal = |unscaled, scale| ScanValue::Decimal { unscaled, scale };
        let values = [
            ScanValue::Int(99),
            ScanValue::Int(0),
            ScanValue::Int(16_777_217),
            ScanValue::Int(i64::MAX),
            decimal(991, 1),
            decimal(1, 1),
            decimal(0, 0),
            decimal(-5, 1),
            ScanValue::Double(99.1),
            ScanValue::Double(0.1),
            ScanValue::Double(-0.0),
            ScanValue::Double(7.038_531e-26),
            ScanValue::Double(f64::from(99.1_f32)),
            ScanValue::Double(1e39),
            ScanValue::Double(-1e39),
            ScanValue::Double(f64::INFINITY),
            ScanValue::Double(1e-320),
        ];
        let ops = [
            (ScanCmpOp::Lt, &[Less][..]),
            (ScanCmpOp::LtEq, &[Less, Equal]),
            (ScanCmpOp::Gt, &[Greater]),
            (ScanCmpOp::GtEq, &[Greater, Equal]),
            (ScanCmpOp::Eq, &[Equal]),
        ];
        let mut stated = 0;
        for value in &values {
            let literal = numeric_literal(value).expect("a number").0;
            for (op, wanted) in ops {
                // What the engine does with a cell's term: an `xsd:float`
                // term is the float, an `xsd:double` one the float's
                // shortest decimal form read as a double.
                let passes = |term: f64| {
                    FlakeValue::Double(term)
                        .numeric_cmp(&literal)
                        .is_some_and(|order| wanted.contains(&order))
                };
                let as_float = pushed(FieldType::Float32, xsd::FLOAT, op, value.clone());
                let as_double = pushed(FieldType::Float32, xsd::DOUBLE, op, value.clone());
                let float_order = |cell: &f32, bound: &FilterValue| match bound {
                    FilterValue::Float(bound) => cell.partial_cmp(bound),
                    other => panic!("a float column's bound is a float, not {other:?}"),
                };
                for cell in cells_near::<f32>(value) {
                    if !as_float.is_empty() {
                        assert_eq!(
                            kept(cell, &as_float, float_order),
                            passes(f64::from(cell)),
                            "{cell:e} {op:?} {value:?} as xsd:float, by {as_float:?}"
                        );
                    }
                    if !as_double.is_empty() {
                        assert_eq!(
                            kept(cell, &as_double, float_order),
                            passes(cell.to_string().parse().unwrap()),
                            "{cell:e} {op:?} {value:?} as xsd:double, by {as_double:?}"
                        );
                    }
                }
                let of_double = pushed(FieldType::Float64, xsd::DOUBLE, op, value.clone());
                let double_order = |cell: &f64, bound: &FilterValue| match bound {
                    FilterValue::Double(bound) => cell.partial_cmp(bound),
                    other => panic!("a double column's bound is a double, not {other:?}"),
                };
                for cell in cells_near::<f64>(value) {
                    if !of_double.is_empty() {
                        assert_eq!(
                            kept(cell, &of_double, double_order),
                            passes(cell),
                            "{cell:e} {op:?} {value:?}, by {of_double:?}"
                        );
                    }
                }
                stated += [&as_float, &as_double, &of_double]
                    .iter()
                    .filter(|bounds| !bounds.is_empty())
                    .count();
            }
        }
        // All but the bounds no cell is on the far side of.
        assert!(
            stated > 3 * values.len() * ops.len() - 20,
            "{stated} stated"
        );

        // A double read as a float is rounded, and many cells are one term.
        assert_eq!(
            pushed(
                FieldType::Float64,
                xsd::FLOAT,
                ScanCmpOp::Gt,
                ScanValue::Int(1)
            ),
            vec![]
        );
        assert_eq!(
            pushed(
                FieldType::Float32,
                xsd::FLOAT,
                ScanCmpOp::Gt,
                ScanValue::Double(f64::NAN)
            ),
            vec![]
        );
        // A set, when each member is one cell's value: 0.5 and zero are, 0.1
        // as a decimal is no float.
        let set = |members: Vec<ScanValue>| {
            pushed(
                FieldType::Float32,
                xsd::FLOAT,
                ScanCmpOp::In,
                ScanValue::Set(members),
            )
        };
        assert_eq!(
            set(vec![decimal(5, 1), ScanValue::Int(3)]),
            vec![(
                FilterOp::In,
                FilterValue::Set(vec![FilterValue::Float(0.5), FilterValue::Float(3.0)])
            )]
        );
        assert_eq!(set(vec![decimal(5, 1), decimal(1, 1)]), vec![]);
        assert_eq!(
            set(vec![decimal(5, 1), ScanValue::Int(0)]),
            vec![(
                FilterOp::In,
                FilterValue::Set(vec![FilterValue::Float(0.5), FilterValue::Float(0.0)])
            )]
        );
    }

    /// A filter that names no datatype is a constant object or a template
    /// key, matched by a cell's text: stated for a cell whose text is its
    /// value, never for a decimal or a float.
    #[test]
    fn a_filter_without_a_datatype_is_stated_only_for_cells_matched_by_their_text() {
        let stated = |field_type| {
            let filter = ScanFilter {
                column: "c".to_string(),
                op: ScanCmpOp::Eq,
                value: ScanValue::Int(100_000_000_000_000),
                datatype: None,
            };
            column_filters(&filter, Some(field_type)).len()
        };
        assert_eq!(stated(FieldType::Int64), 1);
        assert_eq!(stated(FieldType::Float32), 0);
        assert_eq!(stated(FieldType::Float64), 0);
        assert_eq!(
            stated(FieldType::Decimal {
                precision: 18,
                scale: 2
            }),
            0
        );
    }

    #[test]
    fn an_integer_read_as_a_float_is_compared_only_where_every_cell_keeps_its_side() {
        use fluree_vocab::xsd;
        let int =
            |datatype, n| pushed(FieldType::Int64, datatype, ScanCmpOp::Lt, ScanValue::Int(n));
        let stated = |n| vec![(FilterOp::Lt, FilterValue::Int(n))];
        assert_eq!(int(xsd::INTEGER, 1 << 60), stated(1 << 60));
        assert_eq!(int(xsd::FLOAT, (1 << 24) - 1), stated((1 << 24) - 1));
        assert_eq!(int(xsd::FLOAT, 1 << 24), vec![]);
        assert_eq!(int(xsd::FLOAT, -(1 << 24)), vec![]);
        assert_eq!(int(xsd::DOUBLE, 1 << 24), stated(1 << 24));
        assert_eq!(int(xsd::DOUBLE, 1 << 53), vec![]);
        assert_eq!(
            pushed(
                FieldType::Int64,
                xsd::FLOAT,
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(1), ScanValue::Int(1 << 24)])
            ),
            vec![]
        );
    }

    fn google_unity() -> UnityConfig {
        UnityConfig {
            uri: "https://workspace.invalid".to_string(),
            auth: fluree_db_iceberg::auth::AuthConfig::GoogleMetadata {
                scopes: None,
                metadata_url: None,
            },
            catalog: None,
            schema: None,
        }
    }

    fn denying() -> crate::Fluree {
        crate::FlureeBuilder::memory()
            .build_memory()
            .with_host_identity_policy(fluree_db_iceberg::HostIdentityPolicy::deny_all())
    }

    /// The catalog identity's refusal is typed on the query path (opening a
    /// Unity-placed table, the step a query's first touch takes) and through
    /// the onboarding mapping, with the codes an Iceberg source reports.
    #[tokio::test]
    async fn a_refused_unity_identity_is_typed_on_query_and_onboarding_paths() {
        let fluree = denying();
        let config = DeltaGsConfig {
            unity: Some(google_unity()),
            ..Default::default()
        };
        let opened = fluree
            .r2rml_cache()
            .delta_table(
                "gs:main",
                "orders",
                &Placement::Unity("main.sales.orders".to_string()),
                &config,
                fluree.identity_context(),
                &fluree_db_iceberg::DiskArtifactCache::for_dir(&fluree.binary_store_cache_dir()),
            )
            .await;
        let error = match opened {
            Ok(_) => panic!("the policy refuses the metadata server"),
            Err(error) => error,
        };
        assert!(matches!(error, DeltaError::Identity(_)), "{error:?}");
        let query = delta_query_error("gs:main", "orders", error);
        assert!(
            matches!(&query, QueryError::HostIdentityRefused { kind, .. } if kind == "google-metadata"),
            "{query:?}"
        );
        let api = crate::ApiError::Query(query);
        assert_eq!(api.status_code(), 403);
        assert_eq!(
            api.error_type(),
            fluree_vocab::errors::HOST_IDENTITY_REFUSED
        );

        // Onboarding validates a Unity config before building its auth (and
        // accepts only bearer / OAuth2 there today), so the mapping is checked
        // directly: a refusal reaching it keeps its type and code.
        let onboarding = super::super::delta_catalog::config_error(DeltaError::Identity(
            fluree_db_iceberg::IcebergError::HostIdentityRefused {
                kind: fluree_db_iceberg::HostIdentityKind::GoogleMetadata,
            },
        ));
        assert_eq!(onboarding.status_code(), 403, "{onboarding:?}");
        assert_eq!(
            onboarding.error_type(),
            fluree_vocab::errors::HOST_IDENTITY_REFUSED
        );
    }

    /// A path source read with the host's own credentials is read with a host
    /// identity the instance's policy governs, on the query path and through
    /// the embedder's `Fluree::open_delta_table`, before any request.
    #[tokio::test]
    async fn a_path_source_borrows_the_host_identity_only_as_the_policy_allows() {
        use fluree_db_iceberg::HostIdentityPolicy;
        let io = DeltaIoConfig {
            s3_region: Some("us-east-1".to_string()),
            ..Default::default()
        };
        let config = DeltaGsConfig {
            io: io.clone(),
            ..Default::default()
        };
        let internal = "s3://stack-internal/t";
        let azure = "abfss://lake@account.dfs.core.windows.net/t";

        // The query path: a typed 403 naming the switch.
        let fluree = denying();
        for (location, kind) in [(internal, "aws"), (azure, "azure")] {
            let error = match fluree
                .r2rml_cache()
                .delta_table(
                    "gs:path",
                    "t",
                    &Placement::Path(location.to_string()),
                    &config,
                    fluree.identity_context(),
                    &fluree_db_iceberg::DiskArtifactCache::for_dir(
                        &fluree.binary_store_cache_dir(),
                    ),
                )
                .await
            {
                Ok(_) => panic!("{location}: the policy refuses the host identity"),
                Err(error) => error,
            };
            let query = delta_query_error("gs:path", "t", error);
            assert!(
                matches!(&query, QueryError::HostIdentityRefused { kind: k, .. } if k == kind),
                "{query:?}"
            );
        }

        // The embedder's way in, under the instance's context.
        for location in [internal, azure] {
            let err = fluree
                .open_delta_table("t", location, &io)
                .await
                .map(|_| ())
                .unwrap_err();
            assert_eq!(err.status_code(), 403, "{err}");
            assert_eq!(
                err.error_type(),
                fluree_vocab::errors::HOST_IDENTITY_REFUSED
            );
        }
        let lake_only = crate::FlureeBuilder::memory()
            .build_memory()
            .with_host_identity_policy(HostIdentityPolicy::parse(None, Some("lake")).unwrap());
        assert!(lake_only
            .open_delta_table("t", "s3://lake/t", &io)
            .await
            .is_ok());
        let err = lake_only
            .open_delta_table("t", internal, &io)
            .await
            .map(|_| ())
            .unwrap_err();
        assert_eq!(
            err.error_type(),
            fluree_vocab::errors::HOST_IDENTITY_REFUSED
        );
        assert!(err.to_string().contains("stack-internal"), "{err}");
        // An instance that allows every host identity opens both.
        let open = crate::FlureeBuilder::memory().build_memory();
        for location in [internal, azure] {
            assert!(
                open.open_delta_table("t", location, &io).await.is_ok(),
                "{location}"
            );
        }
    }

    #[test]
    fn a_google_exchange_refusal_from_unity_keeps_its_code() {
        let query = delta_query_error(
            "gs:main",
            "orders",
            DeltaError::Identity(fluree_db_iceberg::IcebergError::GoogleTokenExchange {
                stage: fluree_db_iceberg::GoogleTokenStage::Jwt,
                status: Some(400),
                reason: Some("invalid_grant".to_string()),
            }),
        );
        let api = crate::ApiError::Query(query);
        assert_eq!(api.status_code(), 401, "{api:?}");
        assert_eq!(
            api.error_type(),
            fluree_vocab::errors::GOOGLE_TOKEN_EXCHANGE
        );
    }

    /// A catalog's 401/403 reaches the client as a typed 403, not as an
    /// invalid query; any other catalog failure keeps its old mapping.
    #[test]
    fn a_catalog_refusal_is_a_typed_403() {
        let refusal = |denied| DeltaError::Catalog {
            table: "main.sales.orders".to_string(),
            message: "User does not have SELECT on Table 'main.sales.orders'. (403 Forbidden)"
                .to_string(),
            denied,
        };
        let denied = delta_query_error("orders:main", "orders", refusal(true));
        assert!(
            matches!(&denied, QueryError::CatalogAccessDenied { table, .. } if table == "main.sales.orders"),
            "{denied:?}"
        );
        assert_eq!(crate::ApiError::Query(denied).status_code(), 403);

        let outage = delta_query_error("orders:main", "orders", refusal(false));
        assert!(matches!(outage, QueryError::Internal(_)), "{outage:?}");
    }

    fn fields(
        tenant: Option<&str>,
        client: Option<&str>,
        secret: Option<&str>,
        secret_env: Option<&str>,
    ) -> DeltaAzureFields {
        DeltaAzureFields {
            tenant_id: tenant.map(str::to_string),
            client_id: client.map(str::to_string),
            client_secret: secret.map(str::to_string),
            client_secret_env: secret_env.map(str::to_string),
            ..Default::default()
        }
    }

    fn secret(value: &str) -> Option<fluree_db_iceberg::ConfigValue> {
        Some(fluree_db_iceberg::ConfigValue::literal(value))
    }

    #[test]
    fn a_service_principal_needs_only_its_workspace_id_and_secret() {
        let unity = DeltaUnityFields {
            uri: Some("https://workspace.example.com/".to_string()),
            catalog: Some("main".to_string()),
            oauth2_client_id: Some("app".to_string()),
            oauth2_client_secret: Some(fluree_db_iceberg::ConfigValue::from_env("SP_SECRET")),
            ..Default::default()
        }
        .into_config()
        .unwrap()
        .unwrap();
        assert_eq!(unity.catalog.as_deref(), Some("main"));
        let auth = serde_json::to_value(&unity.auth).unwrap();
        assert_eq!(auth["type"], "oauth2_client_credentials");
        assert_eq!(
            auth["token_url"],
            "https://workspace.example.com/oidc/v1/token"
        );
        assert_eq!(auth["scope"], "all-apis");
        assert_eq!(auth["client_secret"]["env_var"], "SP_SECRET");

        let overridden = DeltaUnityFields {
            uri: Some("https://workspace.example.com".to_string()),
            oauth2_client_id: Some("app".to_string()),
            oauth2_client_secret: secret("s"),
            oauth2_token_url: Some("https://login.example.com/token".to_string()),
            oauth2_scope: Some("sql".to_string()),
            ..Default::default()
        }
        .into_config()
        .unwrap()
        .unwrap();
        let auth = serde_json::to_value(&overridden.auth).unwrap();
        assert_eq!(auth["token_url"], "https://login.example.com/token");
        assert_eq!(auth["scope"], "sql");
    }

    #[test]
    fn unity_fields_are_all_or_nothing_with_one_way_to_authenticate() {
        assert!(DeltaUnityFields::default().into_config().unwrap().is_none());
        let uri = || Some("https://workspace.example.com".to_string());

        let bearer = DeltaUnityFields {
            uri: uri(),
            bearer: secret("t"),
            ..Default::default()
        };
        assert!(bearer.clone().into_config().unwrap().is_some());

        for broken in [
            DeltaUnityFields {
                uri: uri(),
                ..Default::default()
            },
            DeltaUnityFields {
                catalog: Some("main".to_string()),
                ..Default::default()
            },
            DeltaUnityFields {
                bearer: secret("t"),
                ..Default::default()
            },
            DeltaUnityFields {
                oauth2_client_id: Some("app".to_string()),
                ..bearer.clone()
            },
            DeltaUnityFields {
                uri: uri(),
                oauth2_client_id: Some("app".to_string()),
                ..Default::default()
            },
            DeltaUnityFields {
                uri: uri(),
                oauth2_client_secret: secret("s"),
                ..Default::default()
            },
        ] {
            assert!(broken.clone().into_config().is_err(), "{broken:?}");
        }
    }

    #[test]
    fn a_unity_source_stores_its_catalog_and_no_root() {
        let unity = UnityConfig {
            uri: "https://workspace.example.com".to_string(),
            auth: fluree_db_iceberg::auth::AuthConfig::Bearer {
                token: fluree_db_iceberg::ConfigValue::from_env("DATABRICKS_TOKEN"),
            },
            catalog: Some("main".to_string()),
            schema: None,
        };
        let mut config = DeltaCreateConfig::in_unity("sales", unity, "");
        config.validate().unwrap();

        let stored = config.to_gs_config("mapping.ttl");
        assert!(stored.root.is_none());
        assert_eq!(
            stored.placement("sales.orders").unwrap(),
            Placement::Unity("main.sales.orders".to_string())
        );
        let json = stored.to_json().unwrap();
        assert!(json.contains("\"env_var\":\"DATABRICKS_TOKEN\""), "{json}");

        config.root = Some("s3://lake/Tables".to_string());
        assert!(config.validate().is_err());
    }

    /// A certificate given as text is read when the source is mapped, not
    /// at its first sign-in; one named by a variable is read where it
    /// resolves.
    #[test]
    fn a_literal_certificate_that_cannot_sign_in_is_refused_when_mapped() {
        let with = |certificate| {
            let mut config =
                DeltaCreateConfig::new("sales", "abfss://c@a.dfs.core.windows.net/t", "");
            config.io.azure = Some(fluree_db_delta::AzureAuth::ClientCertificate {
                tenant_id: "contoso.onmicrosoft.com".to_string(),
                client_id: "app".to_string(),
                certificate,
            });
            config.validate()
        };
        let e = with(fluree_db_iceberg::ConfigValue::literal("not pem")).unwrap_err();
        assert!(e.to_string().contains("is not PEM"), "{e}");
        with(fluree_db_iceberg::ConfigValue::from_env("SP_CERT")).unwrap();
    }

    #[test]
    fn no_azure_fields_means_ambient_credentials() {
        assert!(fields(None, None, None, None)
            .into_auth()
            .unwrap()
            .is_none());
    }

    #[test]
    fn a_partial_service_principal_is_an_error_not_ambient_credentials() {
        for partial in [
            fields(Some("t"), None, Some("s"), None),
            fields(None, Some("c"), Some("s"), None),
            fields(Some("t"), Some("c"), None, None),
            fields(Some("t"), Some("c"), Some("s"), Some("VAR")),
            fields(Some("t"), None, None, None),
        ] {
            assert!(partial.clone().into_auth().is_err(), "{partial:?}");
        }
    }

    #[test]
    fn a_secret_named_by_environment_variable_is_not_stored() {
        let auth = fields(Some("t"), Some("c"), None, Some("DELTA_TEST_AZURE_SECRET"))
            .into_auth()
            .unwrap()
            .expect("service principal");
        let json = serde_json::to_string(&auth).unwrap();
        assert!(json.contains("DELTA_TEST_AZURE_SECRET"), "{json}");
        let AzureAuth::ClientSecret { client_secret, .. } = auth else {
            panic!("a secret principal: {auth:?}");
        };
        assert!(!client_secret.is_literal());
    }

    fn certificate_principal(certificate: Option<&str>, env: Option<&str>) -> DeltaAzureFields {
        DeltaAzureFields {
            client_certificate: certificate.map(str::to_string),
            client_certificate_env: env.map(str::to_string),
            ..fields(Some("t"), Some("c"), None, None)
        }
    }

    #[test]
    fn a_principal_signs_in_with_a_certificate_or_a_secret_never_both() {
        let auth = certificate_principal(None, Some("SP_CERT_PEM"))
            .into_auth()
            .unwrap()
            .expect("service principal");
        let AzureAuth::ClientCertificate {
            tenant_id,
            client_id,
            certificate,
        } = &auth
        else {
            panic!("a certificate principal: {auth:?}");
        };
        assert_eq!((tenant_id.as_str(), client_id.as_str()), ("t", "c"));
        assert!(!certificate.is_literal());
        let json = serde_json::to_value(&auth).unwrap();
        assert_eq!(json["type"], "client_certificate");
        assert_eq!(json["certificate"]["env_var"], "SP_CERT_PEM");

        for refused in [
            // Both ways to sign in: which one was meant?
            DeltaAzureFields {
                client_secret: Some("s".to_string()),
                ..certificate_principal(Some("pem"), None)
            },
            certificate_principal(Some("pem"), Some("SP_CERT_PEM")),
            // A certificate without the principal it belongs to.
            DeltaAzureFields {
                client_certificate: Some("pem".to_string()),
                ..Default::default()
            },
        ] {
            assert!(refused.clone().into_auth().is_err(), "{refused:?}");
        }
    }
}
