//! Databricks Unity Catalog: where a named table lives, and the short-lived
//! credentials that read it.
//!
//! Unity issues credentials per table, scoped to that table's path and valid
//! for about an hour. They are handed to the object store as a
//! [`CredentialProvider`], which the store asks on every request — so a
//! table's store, and everything kept alongside it, outlives any one set.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use delta_kernel::object_store::aws::AwsCredential;
use delta_kernel::object_store::azure::AzureCredential;
use delta_kernel::object_store::{self as object_store, CredentialProvider};
use fluree_db_iceberg::auth::{IdentityContext, SendCatalogAuth};
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::Deserialize;

use crate::catalog::{DeclaredForeignKey, DescribedColumn, ListedTable, TableDescription};
use crate::config::UnityConfig;
use crate::error::{DeltaError, Result};

/// Credentials are replaced this long before they expire, so a request that
/// starts with them also finishes with them.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The Delta Kernel this reader is built on: the exact version Cargo.toml pins.
macro_rules! kernel_version {
    () => {
        "0.28.0"
    };
}

/// How every request names its caller to Unity, as space-separated
/// `name/version` tokens. Databricks' Delta API refuses a request that does
/// not identify its application ("The provided User-Agent '' is
/// insufficient"), and reqwest sends none of its own.
const USER_AGENT: &str = concat!(
    "Fluree-DB/",
    env!("CARGO_PKG_VERSION"),
    " Delta-Kernel-Rust/",
    kernel_version!()
);

/// Everything but the characters a table name is ordinarily made of.
const NAME: &AsciiSet = &NON_ALPHANUMERIC.remove(b'.').remove(b'_').remove(b'-');

#[derive(Debug)]
pub(crate) struct UnityClient {
    base: String,
    auth: Arc<dyn SendCatalogAuth>,
    http: reqwest::Client,
}

/// A table as Unity places it.
#[derive(Debug, Clone)]
pub(crate) struct UnityTable {
    pub(crate) full_name: String,
    pub(crate) id: String,
    pub(crate) location: String,
    /// The access rule the table carries, if any. It decides nothing here:
    /// Unity does, when asked for credentials. It explains a refusal.
    pub(crate) governed: Option<&'static str>,
}

#[derive(Deserialize)]
struct TableRecord {
    #[serde(default)]
    table_id: Option<String>,
    #[serde(default)]
    full_name: Option<String>,
    #[serde(default)]
    storage_location: Option<String>,
    #[serde(default)]
    data_source_format: Option<String>,
    #[serde(default)]
    table_type: Option<String>,
    #[serde(default)]
    comment: Option<String>,
    #[serde(default)]
    row_filter: Option<serde_json::Value>,
    #[serde(default)]
    columns: Vec<ColumnRecord>,
    #[serde(default)]
    table_constraints: Vec<ConstraintRecord>,
}

#[derive(Deserialize)]
struct ColumnRecord {
    #[serde(default)]
    name: String,
    #[serde(default)]
    position: i32,
    #[serde(default)]
    type_text: String,
    /// The column as a Delta schema field.
    #[serde(default)]
    type_json: Option<String>,
    #[serde(default = "yes")]
    nullable: bool,
    #[serde(default)]
    comment: Option<String>,
    #[serde(default)]
    mask: Option<serde_json::Value>,
}

fn yes() -> bool {
    true
}

#[derive(Deserialize)]
struct ConstraintRecord {
    #[serde(default)]
    primary_key_constraint: Option<KeyRecord>,
    #[serde(default)]
    foreign_key_constraint: Option<KeyRecord>,
}

#[derive(Deserialize)]
struct KeyRecord {
    #[serde(default)]
    name: String,
    #[serde(default)]
    child_columns: Vec<String>,
    #[serde(default)]
    parent_table: String,
    #[serde(default)]
    parent_columns: Vec<String>,
}

#[derive(Deserialize)]
struct Page {
    #[serde(default, alias = "schemas", alias = "tables")]
    catalogs: Vec<serde_json::Value>,
    #[serde(default)]
    next_page_token: Option<String>,
}

impl TableRecord {
    fn kind(&self) -> &str {
        self.table_type.as_deref().unwrap_or("table")
    }

    /// Why this reader cannot read the object, whatever Unity allows.
    fn unreadable(&self) -> Option<String> {
        let kind = self.kind();
        match self.data_source_format.as_deref() {
            Some(format) if format.eq_ignore_ascii_case("delta") => None,
            Some(format) => Some(format!(
                "is a {kind} in {format} format; only Delta tables are read"
            )),
            None => Some(format!("is a {kind}, not a Delta table")),
        }
    }

    /// A listing omits columns, so it shows a row filter but never a mask.
    fn access_rule(&self) -> Option<&'static str> {
        if self.row_filter.is_some() {
            Some("row filter")
        } else if self.columns.iter().any(|c| c.mask.is_some()) {
            Some("column mask")
        } else {
            None
        }
    }
}

/// What Unity has ratified of a catalog-managed table: its version, and the
/// commits at the end of it not yet published to `_delta_log/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ratified {
    pub(crate) version: u64,
    /// Ascending by version.
    pub(crate) unpublished: Vec<RatifiedCommit>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RatifiedCommit {
    pub(crate) version: u64,
    /// A staged commit (`<version>.<uuid>.json`, under
    /// `_delta_log/_staged_commits/`) or, once published, `<version>.json`.
    pub(crate) file_name: String,
    pub(crate) file_size: u64,
    pub(crate) modified_ms: i64,
}

/// The ratified tail as either Unity API returns it: the Delta-Tables
/// `load_table` response (kebab-case) or the older Delta-Commits one
/// (snake_case).
#[derive(Deserialize)]
struct CommitsRecord {
    #[serde(default)]
    commits: Option<Vec<CommitRecord>>,
    #[serde(default, alias = "latest-table-version")]
    latest_table_version: Option<i64>,
}

#[derive(Deserialize)]
struct CommitRecord {
    version: i64,
    #[serde(alias = "file-name")]
    file_name: String,
    #[serde(alias = "file-size")]
    file_size: i64,
    #[serde(default, alias = "file-modification-timestamp")]
    file_modification_timestamp: i64,
}

impl CommitsRecord {
    fn ratified(self) -> std::result::Result<Ratified, String> {
        let mut unpublished = self
            .commits
            .unwrap_or_default()
            .into_iter()
            .map(|c| {
                Ok(RatifiedCommit {
                    version: u64::try_from(c.version)
                        .map_err(|_| format!("commit version {} is negative", c.version))?,
                    file_size: u64::try_from(c.file_size)
                        .map_err(|_| format!("commit file size {} is negative", c.file_size))?,
                    file_name: c.file_name,
                    modified_ms: c.file_modification_timestamp,
                })
            })
            .collect::<std::result::Result<Vec<_>, String>>()?;
        // The Delta-Tables API lists newest first.
        unpublished.sort_by_key(|c| c.version);
        let version = match self.latest_table_version {
            Some(v) => u64::try_from(v).map_err(|_| format!("table version {v} is negative"))?,
            None => unpublished
                .last()
                .map(|c| c.version)
                .ok_or("no ratified table version")?,
        };
        Ok(Ratified {
            version,
            unpublished,
        })
    }
}

/// How Unity answered a request it understood.
enum Answer {
    Ok(serde_json::Value),
    Refused {
        status: reqwest::StatusCode,
        said: String,
    },
}

#[derive(Deserialize)]
struct TemporaryCredentials {
    #[serde(default)]
    aws_temp_credentials: Option<AwsTemporary>,
    #[serde(default)]
    azure_user_delegation_sas: Option<AzureSas>,
    #[serde(default)]
    expiration_time: Option<u64>,
}

#[derive(Deserialize)]
struct AwsTemporary {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

#[derive(Deserialize)]
struct AzureSas {
    sas_token: String,
}

impl UnityClient {
    /// `config` must be hydrated: an unresolved secret reference fails here.
    /// `identity` is the host's identity context (policy, AWS subject) the
    /// catalog auth provider is built under.
    pub(crate) fn new(config: &UnityConfig, identity: &IdentityContext) -> Result<Self> {
        let http = fluree_db_iceberg::net::hardened_client_builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| DeltaError::Config(format!("Unity Catalog client: {e}")))?;
        Self::with_http(config, http, identity)
    }

    pub(crate) fn with_http(
        config: &UnityConfig,
        http: reqwest::Client,
        identity: &IdentityContext,
    ) -> Result<Self> {
        let auth = config.auth.create_provider_arc(identity).map_err(|e| {
            if e.is_identity_refusal() {
                DeltaError::Identity(e)
            } else {
                DeltaError::Config(format!("Unity Catalog auth: {e}"))
            }
        })?;
        Ok(Self {
            base: config.uri.trim_end_matches('/').to_string(),
            auth,
            http,
        })
    }

    /// Where `full_name` lives. Only a Delta table with files of its own is
    /// placed: a view, or a table in another format, is refused by name.
    pub(crate) async fn table(&self, full_name: &str) -> Result<UnityTable> {
        let refuse = |message: String| Subject::Table(full_name).failed(message);
        let record = self.record(full_name).await?;
        if let Some(why) = record.unreadable() {
            return Err(refuse(why));
        }
        let governed = record.access_rule();
        let location = record
            .storage_location
            .filter(|l| !l.is_empty())
            .ok_or_else(|| refuse("has no storage location".to_string()))?;
        Ok(UnityTable {
            full_name: full_name.to_string(),
            id: record
                .table_id
                .ok_or_else(|| refuse("has no table id".to_string()))?,
            location,
            governed,
        })
    }

    async fn record(&self, full_name: &str) -> Result<TableRecord> {
        let about = Subject::Table(full_name);
        let path = format!(
            "/api/2.1/unity-catalog/tables/{}",
            utf8_percent_encode(full_name, NAME)
        );
        serde_json::from_value(self.send(about, &path, None).await?)
            .map_err(|e| about.failed(format!("unreadable table record: {e}")))
    }

    /// The table's columns and declared keys, as Unity records them.
    pub(crate) async fn describe(&self, full_name: &str) -> Result<TableDescription> {
        let record = self.record(full_name).await?;
        // Unity's spelling, not the request's: declared keys name their parent
        // tables that way, so the tables must be known by it to join.
        let described_as = record
            .full_name
            .clone()
            .unwrap_or_else(|| full_name.to_string());
        let mut primary_key = Vec::new();
        let mut foreign_keys = Vec::new();
        for constraint in &record.table_constraints {
            if let Some(key) = &constraint.primary_key_constraint {
                primary_key = key.child_columns.clone();
            }
            if let Some(key) = &constraint.foreign_key_constraint {
                foreign_keys.push(DeclaredForeignKey {
                    name: key.name.clone(),
                    columns: key.child_columns.clone(),
                    parent_table: key.parent_table.clone(),
                    parent_columns: key.parent_columns.clone(),
                });
            }
        }
        let mut columns: Vec<DescribedColumn> = record
            .columns
            .iter()
            .map(|c| DescribedColumn {
                name: c.name.clone(),
                position: c.position,
                type_text: c.type_text.clone(),
                field_type: c
                    .type_json
                    .as_deref()
                    .and_then(crate::bridge::field_type_of_json),
                nullable: c.nullable,
                comment: c.comment.clone(),
                masked: c.mask.is_some(),
            })
            .collect();
        columns.sort_by_key(|c| c.position);
        Ok(TableDescription {
            full_name: described_as,
            kind: record.kind().to_string(),
            format: record.data_source_format.clone(),
            location: record.storage_location.clone().filter(|l| !l.is_empty()),
            comment: record.comment.clone(),
            access_rule: record.access_rule().map(str::to_string),
            unreadable: record.unreadable(),
            columns,
            primary_key,
            foreign_keys,
        })
    }

    pub(crate) async fn catalogs(&self) -> Result<Vec<String>> {
        let rows = self
            .pages(Subject::Metastore, "/api/2.1/unity-catalog/catalogs?")
            .await?;
        Ok(rows.iter().filter_map(|r| text(r, "name")).collect())
    }

    /// Schemas of `catalog`, spelled as Unity spells them. Unity folds names to
    /// lowercase and matches them without regard to case, so a catalog asked
    /// for as `Main` is `main` in every row.
    pub(crate) async fn schemas(&self, catalog: &str) -> Result<Vec<ListedSchema>> {
        let path = format!(
            "/api/2.1/unity-catalog/schemas?catalog_name={}&",
            utf8_percent_encode(catalog, NAME)
        );
        let rows = self.pages(Subject::Catalog(catalog), &path).await?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                let full_name = text(row, "full_name")?;
                let (in_catalog, in_schema) = full_name.split_once('.')?;
                Some(ListedSchema {
                    catalog: text(row, "catalog_name").unwrap_or_else(|| in_catalog.to_string()),
                    name: text(row, "name").unwrap_or_else(|| in_schema.to_string()),
                    full_name,
                })
            })
            .collect())
    }

    pub(crate) async fn tables(&self, catalog: &str, schema: &str) -> Result<Vec<ListedTable>> {
        let scope = format!("{catalog}.{schema}");
        let about = Subject::Schema(&scope);
        let path = format!(
            "/api/2.1/unity-catalog/tables?catalog_name={}&schema_name={}&omit_columns=true&",
            utf8_percent_encode(catalog, NAME),
            utf8_percent_encode(schema, NAME)
        );
        self.pages(about, &path)
            .await?
            .into_iter()
            .map(|row| {
                let record: TableRecord = serde_json::from_value(row)
                    .map_err(|e| about.failed(format!("unreadable table record: {e}")))?;
                Ok(ListedTable {
                    path: None,
                    full_name: record
                        .full_name
                        .clone()
                        .ok_or_else(|| about.failed("a listed table has no name".to_string()))?,
                    kind: record.kind().to_string(),
                    format: record.data_source_format.clone(),
                    comment: record.comment.clone(),
                    access_rule: record.access_rule().map(str::to_string),
                    unreadable: record.unreadable(),
                })
            })
            .collect()
    }

    /// Every page of a listing. `path` ends ready for another query parameter.
    async fn pages(&self, about: Subject<'_>, path: &str) -> Result<Vec<serde_json::Value>> {
        let mut rows = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page_path = match &token {
                Some(token) => format!("{path}page_token={}", utf8_percent_encode(token, NAME)),
                None => path.trim_end_matches(['?', '&']).to_string(),
            };
            let page: Page = serde_json::from_value(self.send(about, &page_path, None).await?)
                .map_err(|e| about.failed(format!("unreadable listing: {e}")))?;
            rows.extend(page.catalogs);
            match page.next_page_token.filter(|t| !t.is_empty()) {
                // A token that repeats would never end.
                Some(next) if token.as_ref() != Some(&next) => token = Some(next),
                _ => return Ok(rows),
            }
        }
    }

    async fn read_credentials(&self, table: &UnityTable) -> Result<Vended> {
        let body = serde_json::json!({ "table_id": table.id, "operation": "READ" });
        let refuse = |message: String| DeltaError::Catalog {
            table: table.full_name.clone(),
            message,
            denied: false,
        };
        let sent = self
            .send(
                Subject::Table(&table.full_name),
                "/api/2.1/unity-catalog/temporary-table-credentials",
                Some(&body),
            )
            .await;
        let answer = match (sent, table.governed) {
            (Ok(answer), _) => answer,
            // Unity's own words for this are about cluster modes.
            (
                Err(DeltaError::Catalog {
                    message, denied, ..
                }),
                Some(rule),
            ) => {
                return Err(DeltaError::Catalog {
                    table: table.full_name.clone(),
                    message: format!(
                        "Unity Catalog issued no credentials. The table has a {rule}, which \
                         Unity enforces only in its own compute. It said: {message}"
                    ),
                    denied,
                })
            }
            (Err(e), _) => return Err(e),
        };
        let issued: TemporaryCredentials = serde_json::from_value(answer)
            .map_err(|e| refuse(format!("unreadable credentials: {e}")))?;
        let expires = issued
            .expiration_time
            .map(|ms| UNIX_EPOCH + Duration::from_millis(ms))
            .ok_or_else(|| refuse("credentials carry no expiry".to_string()))?;
        let secret = if let Some(aws) = issued.aws_temp_credentials {
            Secret::Aws(Arc::new(AwsCredential {
                key_id: aws.access_key_id,
                secret_key: aws.secret_access_key,
                token: Some(aws.session_token),
            }))
        } else if let Some(azure) = issued.azure_user_delegation_sas {
            Secret::Azure(Arc::new(AzureCredential::SASToken(sas_pairs(
                &azure.sas_token,
            ))))
        } else {
            return Err(refuse(
                "credentials are for a store this reader has none for (S3 and Azure are read)"
                    .to_string(),
            ));
        };
        Ok(Vended { secret, expires })
    }

    /// The commits Unity has ratified for a catalog-managed table, which a
    /// snapshot of it must be built from: Kernel will not read such a table
    /// past what the catalog vouches for, and the newest commits may exist
    /// only as staged files the log listing never sees.
    ///
    /// Asks the Delta-Tables `load_table` API, which upstream Kernel's Unity
    /// client uses; where that endpoint is absent, the older Delta-Commits API
    /// it replaced.
    pub(crate) async fn ratified(&self, table: &UnityTable) -> Result<Ratified> {
        let about = Subject::Table(&table.full_name);
        let unreadable = |e: String| about.failed(format!("unreadable ratified commits: {e}"));
        let mut answer = None;
        if let [catalog, schema, name] = table.full_name.split('.').collect::<Vec<_>>()[..] {
            let path = format!(
                "/api/2.1/unity-catalog/delta/v1/catalogs/{}/schemas/{}/tables/{}",
                utf8_percent_encode(catalog, NAME),
                utf8_percent_encode(schema, NAME),
                utf8_percent_encode(name, NAME),
            );
            answer = Some(
                self.exchange(about, reqwest::Method::GET, &path, None)
                    .await?,
            );
        }
        let answer = match answer {
            Some(Answer::Refused { status, .. }) if endpoint_absent(status) => None,
            other => other,
        };
        let answer = match answer {
            Some(answer) => answer,
            None => {
                let body = serde_json::json!({
                    "table_id": table.id,
                    "table_uri": table.location,
                });
                self.exchange(
                    about,
                    reqwest::Method::GET,
                    "/api/2.1/unity-catalog/delta/preview/commits",
                    Some(&body),
                )
                .await?
            }
        };
        let record: CommitsRecord = serde_json::from_value(about.answered(answer)?)
            .map_err(|e| unreadable(e.to_string()))?;
        record.ratified().map_err(unreadable)
    }

    /// One authenticated request; a 401 refreshes the catalog token once.
    async fn send(
        &self,
        about: Subject<'_>,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let method = match body {
            Some(_) => reqwest::Method::POST,
            None => reqwest::Method::GET,
        };
        about.answered(self.exchange(about, method, path, body).await?)
    }

    /// One authenticated request, its refusal kept apart from a failure to
    /// get an answer at all; a 401 refreshes the catalog token once.
    async fn exchange(
        &self,
        about: Subject<'_>,
        method: reqwest::Method,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<Answer> {
        let failed = |message: String| about.failed(message);
        // The catalog identity's own refusals stay typed; other auth failures
        // are this request failing.
        let auth_failed = |e: fluree_db_iceberg::IcebergError| {
            if e.is_identity_refusal() {
                DeltaError::Identity(e)
            } else {
                failed(format!("catalog auth: {e}"))
            }
        };
        let url = format!("{}{path}", self.base);
        for retried in [false, true] {
            let mut request = self.http.request(method.clone(), &url);
            if let Some(body) = body {
                request = request.json(body);
            }
            let mut headers = self.auth.request_headers(&url).await.map_err(auth_failed)?;
            // Ours, whatever the auth provider sent: Unity identifies the
            // application by it.
            headers.insert(
                reqwest::header::USER_AGENT,
                reqwest::header::HeaderValue::from_static(USER_AGENT),
            );
            request = request.headers(headers);
            let response = request
                .send()
                .await
                .map_err(|e| failed(format!("request failed: {e}")))?;
            let status = response.status();
            if status == reqwest::StatusCode::UNAUTHORIZED && !retried {
                self.auth.refresh().await.map_err(auth_failed)?;
                continue;
            }
            let text = response
                .text()
                .await
                .map_err(|e| failed(format!("unreadable response: {e}")))?;
            if status.is_success() {
                return serde_json::from_str(&text)
                    .map(Answer::Ok)
                    .map_err(|e| failed(format!("unreadable response: {e}")));
            }
            // Unity's own message names the missing table or privilege.
            let said = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|v| v.get("message")?.as_str().map(str::to_string))
                .unwrap_or(text);
            return Ok(Answer::Refused { status, said });
        }
        unreachable!("the second pass returns")
    }
}

/// A status saying the endpoint, not the table, is missing here.
fn endpoint_absent(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::NOT_FOUND
            | reqwest::StatusCode::METHOD_NOT_ALLOWED
            | reqwest::StatusCode::NOT_IMPLEMENTED
    )
}

/// What a request to Unity is about, for the error it may end in.
#[derive(Clone, Copy)]
enum Subject<'a> {
    Metastore,
    Catalog(&'a str),
    Schema(&'a str),
    Table(&'a str),
}

impl Subject<'_> {
    fn answered(self, answer: Answer) -> Result<serde_json::Value> {
        match answer {
            Answer::Ok(value) => Ok(value),
            Answer::Refused { status, said } => Err(self.refused(
                format!("{said} ({status})"),
                matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                ),
            )),
        }
    }

    fn failed(self, message: String) -> DeltaError {
        self.refused(message, false)
    }

    /// `denied` when Unity answered 401/403. A table's refusal carries it to
    /// the query as a typed 403; a listing's has no query to reach.
    fn refused(self, message: String, denied: bool) -> DeltaError {
        let scope = match self {
            Self::Table(table) => {
                return DeltaError::Catalog {
                    table: table.to_string(),
                    message,
                    denied,
                }
            }
            Self::Metastore => "its catalogs".to_string(),
            Self::Catalog(name) => format!("catalog '{name}'"),
            Self::Schema(name) => format!("schema '{name}'"),
        };
        DeltaError::CatalogListing { scope, message }
    }
}

fn text(row: &serde_json::Value, key: &str) -> Option<String> {
    row.get(key)?.as_str().map(str::to_string)
}

/// A schema as Unity names it.
pub(crate) struct ListedSchema {
    /// `catalog.schema`
    pub(crate) full_name: String,
    pub(crate) catalog: String,
    pub(crate) name: String,
}

/// `k=v&…` as the decoded pairs the Azure store signs requests with.
fn sas_pairs(token: &str) -> Vec<(String, String)> {
    token
        .trim_start_matches('?')
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| {
            let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
            (decode(k), decode(v))
        })
        .collect()
}

#[derive(Clone)]
enum Secret {
    Aws(Arc<AwsCredential>),
    Azure(Arc<AzureCredential>),
}

#[derive(Clone)]
struct Vended {
    secret: Secret,
    expires: SystemTime,
}

impl Vended {
    fn usable(&self) -> bool {
        SystemTime::now() + REFRESH_MARGIN < self.expires
    }
}

/// One table's credentials, asked of Unity again as they near expiry.
pub(crate) struct Vending<C> {
    unity: Arc<UnityClient>,
    table: UnityTable,
    /// Held across a refresh, so concurrent requests share one.
    held: tokio::sync::Mutex<Option<Vended>>,
    pick: fn(&Secret) -> Option<Arc<C>>,
}

impl<C> std::fmt::Debug for Vending<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UnityCredentials({})", self.table.full_name)
    }
}

impl Vending<AwsCredential> {
    pub(crate) fn aws(unity: Arc<UnityClient>, table: UnityTable) -> Arc<Self> {
        Arc::new(Self {
            unity,
            table,
            held: tokio::sync::Mutex::default(),
            pick: |secret| match secret {
                Secret::Aws(credential) => Some(credential.clone()),
                Secret::Azure(_) => None,
            },
        })
    }
}

impl Vending<AzureCredential> {
    pub(crate) fn azure(unity: Arc<UnityClient>, table: UnityTable) -> Arc<Self> {
        Arc::new(Self {
            unity,
            table,
            held: tokio::sync::Mutex::default(),
            pick: |secret| match secret {
                Secret::Azure(credential) => Some(credential.clone()),
                Secret::Aws(_) => None,
            },
        })
    }
}

#[async_trait]
impl<C: Send + Sync + 'static> CredentialProvider for Vending<C> {
    type Credential = C;

    async fn get_credential(&self) -> object_store::Result<Arc<C>> {
        let refused = |e: DeltaError| object_store::Error::Generic {
            store: "UnityCatalog",
            source: Box::new(e),
        };
        let mut held = self.held.lock().await;
        let vended = match held.as_ref().filter(|v| v.usable()) {
            Some(vended) => vended.clone(),
            None => match self.unity.read_credentials(&self.table).await {
                Ok(vended) => {
                    tracing::info!(
                        table = %self.table.full_name,
                        renewed = held.is_some(),
                        valid_for_s = vended
                            .expires
                            .duration_since(SystemTime::now())
                            .map_or(0, |d| d.as_secs()),
                        "Unity Catalog issued table credentials"
                    );
                    *held = Some(vended.clone());
                    vended
                }
                // Renewal starts inside the refresh margin, so a set that
                // failed to renew may still be valid: read on with it rather
                // than fail a request Unity's blip had nothing to do with.
                Err(e) => match held.as_ref().filter(|v| SystemTime::now() < v.expires) {
                    Some(still_valid) => {
                        tracing::warn!(
                            table = %self.table.full_name,
                            error = %e,
                            "Unity Catalog did not renew table credentials; reading on with the held set"
                        );
                        still_valid.clone()
                    }
                    None => return Err(refused(e)),
                },
            },
        };
        (self.pick)(&vended.secret).ok_or_else(|| {
            refused(DeltaError::Catalog {
                table: self.table.full_name.clone(),
                message: format!(
                    "credentials are not for the store at {}",
                    self.table.location
                ),
                denied: false,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DeltaIoConfig;
    use crate::store::Credentials;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::object_store::ObjectStoreExt as _;
    use fluree_db_iceberg::auth::AuthConfig;
    use fluree_db_iceberg::ConfigValue;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{body_json, header, method, path, path_regex};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    const TABLES: &str = "/api/2.1/unity-catalog/tables/main.sales.orders";
    const CREDENTIALS: &str = "/api/2.1/unity-catalog/temporary-table-credentials";

    /// A plain HTTP client: the production one refuses the loopback mock.
    fn client(server: &MockServer) -> Arc<UnityClient> {
        let config = UnityConfig {
            uri: format!("{}/", server.uri()),
            auth: AuthConfig::Bearer {
                token: ConfigValue::literal("catalog-token"),
            },
            catalog: None,
            schema: None,
        };
        Arc::new(
            UnityClient::with_http(&config, reqwest::Client::new(), &IdentityContext::default())
                .unwrap(),
        )
    }

    fn orders(location: &str) -> UnityTable {
        UnityTable {
            full_name: "main.sales.orders".to_string(),
            id: "t-1".to_string(),
            location: location.to_string(),
            governed: None,
        }
    }

    fn ms_from_now(seconds: u64) -> u64 {
        (SystemTime::now() + Duration::from_secs(seconds))
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    /// Issues `KEY1`, `KEY2`, … each valid for `lifetime_s`.
    struct Issuer {
        issued: Arc<AtomicUsize>,
        lifetime_s: u64,
    }

    impl Respond for Issuer {
        fn respond(&self, _: &Request) -> ResponseTemplate {
            let n = self.issued.fetch_add(1, Ordering::SeqCst) + 1;
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(50))
                .set_body_json(serde_json::json!({
                    "aws_temp_credentials": {
                        "access_key_id": format!("KEY{n}"),
                        "secret_access_key": "secret",
                        "session_token": format!("SESSION{n}"),
                    },
                    "expiration_time": ms_from_now(self.lifetime_s),
                }))
        }
    }

    async fn issue(server: &MockServer, lifetime_s: u64) -> Arc<AtomicUsize> {
        let issued = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .and(body_json(
                serde_json::json!({"table_id": "t-1", "operation": "READ"}),
            ))
            .respond_with(Issuer {
                issued: issued.clone(),
                lifetime_s,
            })
            .mount(server)
            .await;
        issued
    }

    async fn serve_table(server: &MockServer, record: serde_json::Value) {
        Mock::given(method("GET"))
            .and(path(TABLES))
            .and(header("Authorization", "Bearer catalog-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record))
            .mount(server)
            .await;
    }

    fn message(error: DeltaError) -> String {
        match error {
            DeltaError::Catalog { table, message, .. } => {
                assert_eq!(table, "main.sales.orders");
                message
            }
            other => panic!("expected a catalog error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_delta_table_is_placed_where_unity_says() {
        let server = MockServer::start().await;
        serve_table(
            &server,
            serde_json::json!({
                "table_id": "t-1", "table_type": "MANAGED", "data_source_format": "DELTA",
                "storage_location": "s3://bucket/tables/t-1",
                "row_filter": null, "columns": [{"name": "id"}, {"name": "label", "mask": null}],
            }),
        )
        .await;

        let table = client(&server).table("main.sales.orders").await.unwrap();
        assert_eq!(table.id, "t-1");
        assert_eq!(table.location, "s3://bucket/tables/t-1");
    }

    /// The catalog identity's own refusals stay typed (`DeltaError::Identity`),
    /// whether building its auth provider or minting a token for a request,
    /// so the API reports them with the codes an Iceberg source would.
    #[tokio::test]
    async fn an_identity_refusal_from_unitys_auth_stays_typed() {
        let google = UnityConfig {
            uri: "https://workspace.invalid".to_string(),
            auth: AuthConfig::GoogleMetadata {
                scopes: None,
                metadata_url: None,
            },
            catalog: None,
            schema: None,
        };
        let closed = IdentityContext {
            policy: fluree_db_iceberg::HostIdentityPolicy::deny_all(),
            ..IdentityContext::default()
        };
        match UnityClient::new(&google, &closed) {
            Err(DeltaError::Identity(fluree_db_iceberg::IcebergError::HostIdentityRefused {
                ..
            })) => {}
            other => panic!("expected a typed refusal, got {:?}", other.err()),
        }

        #[derive(Debug)]
        struct Refused;
        #[async_trait]
        impl SendCatalogAuth for Refused {
            async fn request_headers(
                &self,
                _url: &str,
            ) -> fluree_db_iceberg::Result<reqwest::header::HeaderMap> {
                Err(fluree_db_iceberg::IcebergError::GoogleTokenExchange {
                    stage: fluree_db_iceberg::GoogleTokenStage::Sts,
                    status: Some(400),
                    reason: Some("invalid_grant".to_string()),
                })
            }
            async fn refresh(&self) -> fluree_db_iceberg::Result<()> {
                Ok(())
            }
        }
        let server = MockServer::start().await;
        let unity = UnityClient {
            base: server.uri(),
            auth: Arc::new(Refused),
            http: reqwest::Client::new(),
        };
        match unity.table("main.sales.orders").await {
            Err(DeltaError::Identity(fluree_db_iceberg::IcebergError::GoogleTokenExchange {
                reason,
                ..
            })) => assert_eq!(reason.as_deref(), Some("invalid_grant")),
            other => panic!("expected a typed refusal, got {:?}", other.err()),
        }
    }

    /// Every header the catalog auth provider sends reaches Unity, not just
    /// `Authorization`: a Google identity's quota project rides along.
    #[tokio::test]
    async fn every_auth_header_reaches_unity() {
        /// Records the URL each request names, to check it is the request's own.
        #[derive(Debug, Default)]
        struct WithQuotaProject(std::sync::Mutex<Vec<String>>);
        #[async_trait]
        impl SendCatalogAuth for WithQuotaProject {
            async fn request_headers(
                &self,
                url: &str,
            ) -> fluree_db_iceberg::Result<reqwest::header::HeaderMap> {
                self.0.lock().unwrap().push(url.to_string());
                let mut headers = reqwest::header::HeaderMap::new();
                headers.insert("authorization", "Bearer catalog-token".parse().unwrap());
                headers.insert("x-goog-user-project", "lake-project".parse().unwrap());
                Ok(headers)
            }
            async fn refresh(&self) -> fluree_db_iceberg::Result<()> {
                Ok(())
            }
        }
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(TABLES))
            .and(header("Authorization", "Bearer catalog-token"))
            .and(header("x-goog-user-project", "lake-project"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "table_id": "t-1", "table_type": "MANAGED", "data_source_format": "DELTA",
                "storage_location": "s3://bucket/tables/t-1",
            })))
            .mount(&server)
            .await;
        let auth = Arc::new(WithQuotaProject::default());
        let unity = UnityClient {
            base: server.uri(),
            auth: auth.clone(),
            http: reqwest::Client::new(),
        };
        assert_eq!(unity.table("main.sales.orders").await.unwrap().id, "t-1");
        let sent: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            // (wiremock reports the host as `localhost`; the path is the
            // request's.)
            .map(|r| format!("{}{}", server.uri(), r.url.path()))
            .collect();
        assert_eq!(
            *auth.0.lock().unwrap(),
            sent,
            "each request names its own URL"
        );
    }

    #[tokio::test]
    async fn what_is_not_a_delta_table_with_files_is_refused_by_name() {
        for (record, expected) in [
            (
                serde_json::json!({"table_id": "t-1", "table_type": "VIEW"}),
                "is a VIEW, not a Delta table",
            ),
            (
                serde_json::json!({
                    "table_id": "t-1", "table_type": "EXTERNAL", "data_source_format": "PARQUET",
                    "storage_location": "s3://bucket/t",
                }),
                "in PARQUET format",
            ),
            (
                serde_json::json!({"table_id": "t-1", "data_source_format": "DELTA"}),
                "no storage location",
            ),
        ] {
            let server = MockServer::start().await;
            serve_table(&server, record).await;
            let said = message(
                client(&server)
                    .table("main.sales.orders")
                    .await
                    .unwrap_err(),
            );
            assert!(said.contains(expected), "{said}");
        }
    }

    /// Whether a table with an access rule can be read is Unity's to decide:
    /// it is placed like any other, read if Unity issues credentials, and a
    /// refusal is explained by the rule rather than by Unity's words alone.
    #[tokio::test]
    async fn a_table_with_an_access_rule_is_unitys_to_refuse() {
        for (record, rule) in [
            (
                serde_json::json!({"row_filter": {"function_name": "main.sales.only_mine"}}),
                "row filter",
            ),
            (
                serde_json::json!({"columns": [{"name": "id"},
                                               {"name": "ssn", "mask": {"function_name": "f"}}]}),
                "column mask",
            ),
        ] {
            let mut full = serde_json::json!({
                "table_id": "t-1", "data_source_format": "DELTA",
                "storage_location": "s3://bucket/t",
            });
            full.as_object_mut()
                .unwrap()
                .extend(record.as_object().unwrap().clone());

            // Unity refuses, as it does today.
            let refusing = MockServer::start().await;
            serve_table(&refusing, full.clone()).await;
            Mock::given(method("POST"))
                .and(path(CREDENTIALS))
                .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "message": "Query on table not supported on assigned clusters.",
                })))
                .mount(&refusing)
                .await;
            let unity = client(&refusing);
            let table = unity.table("main.sales.orders").await.unwrap();
            let said = Vending::aws(unity, table)
                .get_credential()
                .await
                .unwrap_err()
                .to_string();
            assert!(said.contains(&format!("has a {rule}")), "{said}");
            assert!(said.contains("assigned clusters"), "{said}");

            // Were Unity to issue credentials, the table would be read.
            let issuing = MockServer::start().await;
            serve_table(&issuing, full).await;
            issue(&issuing, 3600).await;
            let unity = client(&issuing);
            let table = unity.table("main.sales.orders").await.unwrap();
            assert_eq!(
                Vending::aws(unity, table)
                    .get_credential()
                    .await
                    .unwrap()
                    .key_id,
                "KEY1"
            );
        }
    }

    /// The refusal travels up through the object store and Kernel; what the
    /// reader reports is the catalog's error, not the layers it came through.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refusal_met_while_reading_is_reported_as_the_catalogs() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "message": "User does not have SELECT on Table 'main.sales.orders'.",
            })))
            .mount(&server)
            .await;
        let io = DeltaIoConfig {
            s3_region: Some("us-east-1".to_string()),
            s3_endpoint: Some(server.uri()),
            s3_path_style: true,
            azure: None,
        };
        let location = "s3://bucket/tables/t-1";
        let opened = crate::store::open(
            location,
            &io,
            Credentials::Unity(client(&server), orders(location)),
            &IdentityContext::default(),
        )
        .unwrap();
        let table = crate::DeltaTable::over("orders", opened).unwrap();

        let refused = table
            .snapshot(crate::VersionSelector::Latest)
            .await
            .err()
            .expect("no credentials, no snapshot");
        assert!(
            matches!(refused, DeltaError::Catalog { denied: true, .. }),
            "a 403 is an access refusal: {refused:?}"
        );
        let said = message(refused);
        assert!(said.contains("does not have SELECT"), "{said}");
    }

    /// Databricks on Google Cloud places tables on `gs://`; the refusal says
    /// that, not which schemes a path source takes.
    #[tokio::test]
    async fn a_table_unity_places_on_google_cloud_storage_is_refused_by_name() {
        let server = MockServer::start().await;
        let location = "gs://bucket/tables/t-1";
        let err = match crate::store::open(
            location,
            &DeltaIoConfig::default(),
            Credentials::Unity(client(&server), orders(location)),
            &IdentityContext::default(),
        ) {
            Ok(_) => panic!("a gs:// placement is not read"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("Google Cloud Storage"), "{err}");
        assert!(!err.contains("file://"), "{err}");
        // The table's refusal, not the config's: it reads as unreadable, not
        // as a malformed request.
        let refused = crate::store::open(
            location,
            &DeltaIoConfig::default(),
            Credentials::Unity(client(&server), orders(location)),
            &IdentityContext::default(),
        )
        .expect_err("refused");
        assert!(
            matches!(refused, DeltaError::Catalog { denied: false, .. }),
            "{refused:?}"
        );
    }

    /// Only Unity's 401/403 is an access refusal; an outage is not.
    #[tokio::test]
    async fn an_unavailable_catalog_is_not_an_access_refusal() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
            .mount(&server)
            .await;
        let failed = client(&server)
            .read_credentials(&orders("s3://bucket/t"))
            .await
            .err()
            .expect("a 503 issues nothing");
        assert!(
            matches!(failed, DeltaError::Catalog { denied: false, .. }),
            "{failed:?}"
        );
    }

    /// Unity is told who is calling on every request: Databricks' Delta API
    /// refuses one with an empty User-Agent. Placing a table, issuing its
    /// credentials and listing its ratified commits each carry it.
    #[tokio::test]
    async fn every_request_names_fluree_as_its_user_agent() {
        assert!(USER_AGENT.starts_with(concat!("Fluree-DB/", env!("CARGO_PKG_VERSION"))));
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(TABLES))
            .and(header("User-Agent", USER_AGENT))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "table_id": "t-1", "data_source_format": "DELTA",
                "storage_location": "s3://bucket/t",
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .and(header("User-Agent", USER_AGENT))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "aws_temp_credentials": {
                    "access_key_id": "KEY1", "secret_access_key": "s", "session_token": "t",
                },
                "expiration_time": ms_from_now(3600),
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/sales/tables/orders",
            ))
            .and(header("User-Agent", USER_AGENT))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "commits": [], "latest-table-version": 4,
            })))
            .mount(&server)
            .await;
        let unity = client(&server);
        let table = unity.table("main.sales.orders").await.unwrap();
        unity.read_credentials(&table).await.unwrap();
        assert_eq!(unity.ratified(&table).await.unwrap().version, 4);
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }

    /// An auth provider's own User-Agent does not replace Fluree's, and is
    /// not sent alongside it.
    #[tokio::test]
    async fn the_auth_provider_does_not_replace_the_user_agent() {
        #[derive(Debug)]
        struct Branded;
        #[async_trait]
        impl SendCatalogAuth for Branded {
            async fn request_headers(
                &self,
                _url: &str,
            ) -> fluree_db_iceberg::Result<reqwest::header::HeaderMap> {
                let mut headers = reqwest::header::HeaderMap::new();
                headers.insert("authorization", "Bearer catalog-token".parse().unwrap());
                headers.insert("user-agent", "someone-else/1.0".parse().unwrap());
                Ok(headers)
            }
            async fn refresh(&self) -> fluree_db_iceberg::Result<()> {
                Ok(())
            }
        }
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(TABLES))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "table_id": "t-1", "data_source_format": "DELTA",
                "storage_location": "s3://bucket/t",
            })))
            .mount(&server)
            .await;
        let unity = UnityClient {
            base: server.uri(),
            auth: Arc::new(Branded),
            http: reqwest::Client::new(),
        };
        unity.table("main.sales.orders").await.unwrap();
        let sent = server.received_requests().await.unwrap();
        let agents: Vec<_> = sent[0].headers.get_all("user-agent").iter().collect();
        assert_eq!(agents, [USER_AGENT]);
        assert_eq!(
            sent[0].headers.get("authorization").unwrap(),
            "Bearer catalog-token"
        );
    }

    /// The kernel version the User-Agent names is the one Cargo.toml pins.
    #[test]
    fn the_user_agent_names_the_pinned_kernel() {
        assert!(
            include_str!("../Cargo.toml").contains(concat!(
                "delta_kernel = { version = \"=",
                kernel_version!(),
                "\""
            )),
            "bump kernel_version! with the delta_kernel pin"
        );
    }

    #[tokio::test]
    async fn unitys_own_words_reach_the_error() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(TABLES))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error_code": "TABLE_DOES_NOT_EXIST",
                "message": "Table 'main.sales.orders' does not exist.",
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "message": "User does not have USE CATALOG on Catalog 'main'.",
            })))
            .mount(&server)
            .await;

        let unity = client(&server);
        let said = message(unity.table("main.sales.orders").await.unwrap_err());
        assert!(
            said.contains("does not exist") && said.contains("404"),
            "{said}"
        );

        let vending = Vending::aws(unity, orders("s3://bucket/t"));
        let said = vending.get_credential().await.unwrap_err().to_string();
        assert!(said.contains("USE CATALOG"), "{said}");
    }

    #[tokio::test]
    async fn a_rejected_catalog_token_is_refreshed_once() {
        struct Once(AtomicUsize);
        impl Respond for Once {
            fn respond(&self, _: &Request) -> ResponseTemplate {
                match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 => ResponseTemplate::new(401),
                    _ => ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "table_id": "t-1", "data_source_format": "DELTA",
                        "storage_location": "s3://bucket/t",
                    })),
                }
            }
        }
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(TABLES))
            .respond_with(Once(AtomicUsize::new(0)))
            .mount(&server)
            .await;
        client(&server).table("main.sales.orders").await.unwrap();

        let always = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(401).set_body_string("no"))
            .mount(&always)
            .await;
        let said = message(
            client(&always)
                .table("main.sales.orders")
                .await
                .unwrap_err(),
        );
        assert!(said.contains("401"), "{said}");
        assert_eq!(always.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn credentials_are_kept_until_they_near_expiry() {
        let server = MockServer::start().await;
        let issued = issue(&server, 3600).await;
        let vending = Vending::aws(client(&server), orders("s3://bucket/t"));
        for _ in 0..3 {
            assert_eq!(vending.get_credential().await.unwrap().key_id, "KEY1");
        }
        assert_eq!(issued.load(Ordering::SeqCst), 1);

        // Inside the refresh margin, every request asks again.
        let server = MockServer::start().await;
        let issued = issue(&server, REFRESH_MARGIN.as_secs() - 60).await;
        let vending = Vending::aws(client(&server), orders("s3://bucket/t"));
        assert_eq!(vending.get_credential().await.unwrap().key_id, "KEY1");
        let second = vending.get_credential().await.unwrap();
        assert_eq!(second.key_id, "KEY2");
        assert_eq!(second.token.as_deref(), Some("SESSION2"));
        assert_eq!(issued.load(Ordering::SeqCst), 2);
    }

    /// Inside the refresh margin a renewal that fails leaves the held set in
    /// use, since it has not expired; only with nothing valid held is it fatal.
    #[tokio::test]
    async fn a_failed_renewal_reads_on_with_credentials_still_valid() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(Issuer {
                issued: Arc::new(AtomicUsize::new(0)),
                lifetime_s: REFRESH_MARGIN.as_secs() - 60,
            })
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
            .mount(&server)
            .await;
        let vending = Vending::aws(client(&server), orders("s3://bucket/t"));
        assert_eq!(vending.get_credential().await.unwrap().key_id, "KEY1");
        // Inside the margin: the renewal is asked for, fails, and KEY1 stands.
        assert_eq!(vending.get_credential().await.unwrap().key_id, "KEY1");

        // Nothing held: the same failure is the request's.
        let fresh = Vending::aws(client(&server), orders("s3://bucket/t"));
        assert!(fresh.get_credential().await.is_err());
    }

    #[tokio::test]
    async fn concurrent_requests_share_one_refresh() {
        let server = MockServer::start().await;
        let issued = issue(&server, 3600).await;
        let vending = Vending::aws(client(&server), orders("s3://bucket/t"));
        let all = futures::future::join_all((0..8).map(|_| vending.get_credential())).await;
        assert!(all.iter().all(|c| c.as_ref().unwrap().key_id == "KEY1"));
        assert_eq!(issued.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_sas_token_becomes_its_decoded_pairs() {
        assert_eq!(
            sas_pairs("?sv=2022-11-02&sig=a%2Bb%2Fc%3D&sp=rl"),
            [("sv", "2022-11-02"), ("sig", "a+b/c="), ("sp", "rl")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
        );
    }

    #[tokio::test]
    async fn azure_credentials_are_a_sas_and_do_not_pass_for_aws() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "azure_user_delegation_sas": {"sas_token": "sv=1&sig=x%3D"},
                "expiration_time": ms_from_now(3600),
            })))
            .mount(&server)
            .await;
        let location = "abfss://c@acct.dfs.core.windows.net/t";

        let azure = Vending::azure(client(&server), orders(location));
        match &*azure.get_credential().await.unwrap() {
            AzureCredential::SASToken(pairs) => {
                assert_eq!(pairs[1], ("sig".to_string(), "x=".to_string()));
            }
            other => panic!("expected a SAS token, got {other:?}"),
        }

        let aws = Vending::aws(client(&server), orders("s3://bucket/t"));
        let said = aws.get_credential().await.unwrap_err().to_string();
        assert!(said.contains("not for the store"), "{said}");
    }

    #[tokio::test]
    async fn credentials_for_a_store_the_reader_lacks_are_refused() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(CREDENTIALS))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "gcp_oauth_token": {"oauth_token": "x"},
                "expiration_time": ms_from_now(3600),
            })))
            .mount(&server)
            .await;
        let vending = Vending::aws(client(&server), orders("s3://bucket/t"));
        let said = vending.get_credential().await.unwrap_err().to_string();
        assert!(said.contains("S3 and Azure are read"), "{said}");
    }

    #[test]
    fn a_catalog_cannot_place_a_table_on_local_disk() {
        let server_less = UnityConfig {
            uri: "https://workspace.example.com".to_string(),
            auth: AuthConfig::Bearer {
                token: ConfigValue::literal("t"),
            },
            catalog: None,
            schema: None,
        };
        let unity = Arc::new(
            UnityClient::with_http(
                &server_less,
                reqwest::Client::new(),
                &IdentityContext::default(),
            )
            .unwrap(),
        );
        for location in ["/etc", "file:///etc"] {
            let refused = crate::store::open(
                location,
                &DeltaIoConfig::default(),
                Credentials::Unity(unity.clone(), orders(location)),
                &IdentityContext::default(),
            )
            .err()
            .unwrap_or_else(|| panic!("{location} was opened"));
            assert!(
                refused.to_string().contains("local filesystem"),
                "{refused}"
            );
        }
    }

    /// The stamp: the requests the S3 store actually sends are signed with
    /// what Unity issued, and with the next set once the first nears expiry.
    #[tokio::test]
    async fn s3_requests_are_signed_with_the_issued_credentials() {
        let server = MockServer::start().await;
        issue(&server, REFRESH_MARGIN.as_secs() - 60).await;
        Mock::given(method("HEAD"))
            .and(path_regex("^/bucket/"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("Content-Length", "3")
                    .insert_header("Last-Modified", "Tue, 01 Sep 2026 00:00:00 GMT")
                    .insert_header("ETag", "\"e\""),
            )
            .mount(&server)
            .await;

        let io = DeltaIoConfig {
            s3_region: Some("us-east-1".to_string()),
            s3_endpoint: Some(server.uri()),
            s3_path_style: true,
            azure: None,
        };
        let location = "s3://bucket/tables/t-1";
        let (_, store) = crate::store::open(
            location,
            &io,
            Credentials::Unity(client(&server), orders(location)),
            &IdentityContext::default(),
        )
        .unwrap();
        for _ in 0..2 {
            store
                .head(&Path::from("tables/t-1/_delta_log/0.json"))
                .await
                .unwrap();
        }

        let signed: Vec<(String, String)> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "HEAD")
            .map(|r| {
                let get = |name: &str| r.headers.get(name).unwrap().to_str().unwrap().to_string();
                (get("authorization"), get("x-amz-security-token"))
            })
            .collect();
        assert_eq!(signed.len(), 2);
        assert!(signed[0].0.contains("Credential=KEY1/"), "{}", signed[0].0);
        assert_eq!(signed[0].1, "SESSION1");
        assert!(signed[1].0.contains("Credential=KEY2/"), "{}", signed[1].0);
        assert_eq!(signed[1].1, "SESSION2");
    }
}
