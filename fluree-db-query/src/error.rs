//! Error types for query execution

use crate::binding::BatchError;
use crate::eval::{ArithmeticError, ComparisonError};
use std::borrow::Cow;
use thiserror::Error;

/// Query execution errors
#[derive(Error, Debug)]
pub enum QueryError {
    /// Error from fluree-db-core
    #[error("Core error: {0}")]
    Core(#[from] fluree_db_core::Error),

    /// Batch construction error
    #[error("Batch error: {0}")]
    Batch(#[from] BatchError),

    /// R2RML materialization error
    #[error("R2RML error: {0}")]
    R2rml(#[from] fluree_db_r2rml::R2rmlError),

    /// Operator not opened
    #[error("Operator not opened - call open() before next_batch()")]
    OperatorNotOpened,

    /// Operator already opened
    #[error("Operator already opened")]
    OperatorAlreadyOpened,

    /// Operator is closed
    #[error("Operator is closed")]
    OperatorClosed,

    /// Variable not found
    #[error("Variable not found: {0}")]
    VariableNotFound(String),

    /// Index selection failed
    #[error("No suitable index for query pattern")]
    NoSuitableIndex,

    /// Invalid query
    #[error("Invalid query: {0}")]
    InvalidQuery(String),

    /// An invalid query (the plan-time grouped-read check): after grouping, a
    /// stage reads a variable the grouping neither keys, aggregates nor binds;
    /// or an aggregate reads a variable nothing binds, or outputs one that is
    /// already bound.
    ///
    /// Typed rather than [`Self::InvalidQuery`] because the planner has no
    /// variable names: it carries the variable's id, and
    /// [`Self::name_variables`] renders the name wherever the query's
    /// registry is at hand. Treat it as `InvalidQuery` everywhere else.
    #[error("Invalid query: {}", .0.message())]
    UngroupedRead(crate::ir::UngroupedRead),

    /// A block over a source that answers only by lookup could run without a
    /// subject it reads. Typed for the reason [`Self::UngroupedRead`] is, and
    /// an `InvalidQuery` everywhere else.
    #[error("Invalid query: {}", .0.message())]
    LookupInput(crate::lookup::LookupRefusal),

    /// Invalid filter expression
    #[error("Invalid filter: {0}")]
    InvalidFilter(String),

    /// Invalid expression (function/BIND evaluation error)
    #[error("Invalid expression: {0}")]
    InvalidExpression(String),

    /// Dictionary lookup or encoded-value decode failed during query execution
    #[error("Dictionary lookup failed: {0}")]
    DictionaryLookup(String),

    /// A caller-requested Iceberg snapshot does not exist in the table's
    /// metadata — typically expired by the source table's snapshot retention.
    ///
    /// A typed variant (not `Internal`) so a consumer holding a snapshot pin
    /// can DISTINGUISH "pin expired → re-pin / full-run invalidation" from a
    /// transient scan failure it should retry — without string-matching.
    #[error("snapshot {snapshot_id} not found for table '{table}' (expired by retention, or never existed)")]
    SnapshotNotFound {
        /// The table whose metadata was consulted.
        table: String,
        /// The requested snapshot id.
        snapshot_id: i64,
    },

    /// A query named a graph, as of `t`, that a later commit (at `floor`)
    /// dropped: what it held as of `t` is no longer queryable.
    #[error(
        "graph <{graph}> was dropped at t={floor}; what it held as of t={t} is no longer \
         queryable"
    )]
    GraphDropped {
        /// The graph's IRI.
        graph: String,
        /// The `t` of the commit that dropped it.
        floor: i64,
        /// The `t` the query reads at.
        t: i64,
    },

    /// A time-pinned graph-source read (`@iso:` / `@recorded:`) names an
    /// instant before the table's oldest retained snapshot, so no snapshot can
    /// answer it. Typed, like [`Self::SnapshotNotFound`], and never satisfied
    /// by the oldest or the current snapshot instead.
    #[error(
        "no snapshot of table '{table}' at or before {requested}; {}",
        .oldest.as_deref().map_or_else(
            || "the table has no snapshots".to_string(),
            |oldest| format!("the oldest retained snapshot is {oldest}"),
        )
    )]
    NoSnapshotAtTime {
        /// The table whose metadata was consulted.
        table: String,
        /// The requested instant, RFC 3339.
        requested: String,
        /// The oldest retained snapshot's commit time, RFC 3339; `None` for a
        /// table with no snapshots.
        oldest: Option<String>,
    },

    /// Resource limit exceeded
    #[error("Resource limit exceeded: {0}")]
    ResourceLimit(String),

    /// Fuel limit exceeded
    #[error(transparent)]
    FuelLimitExceeded(#[from] fluree_db_core::FuelExceededError),

    /// Query execution was cancelled cooperatively.
    #[error("Query cancelled: {reason}")]
    Cancelled {
        reason: fluree_db_core::QueryCancellationReason,
    },

    /// An in-memory join build or GROUP-BY aggregate fold exceeded the query
    /// memory budget (R3-B). A cooperative pre-OOM abort: it fails the query with
    /// a typed error the caller can DISTINGUISH from a timeout (`Cancelled`) and
    /// degrade on, instead of the runtime killing the container with a raw OOM.
    #[error(
        "Query memory budget exceeded: used ~{used_bytes} B (estimated) > budget {budget_bytes} B"
    )]
    MemoryBudgetExceeded {
        /// APPROXIMATE recorded query memory (rows x declared-schema cols x a flat
        /// per-binding estimate), NOT measured bytes: it can be off in both directions
        /// on a wide, string-heavy build (under on long IRIs / GROUP_CONCAT state, over
        /// on narrow declared-but-empty columns). Enough to catch a runaway before OOM;
        /// don't debug exact allocations against it. Field name kept stable (public API).
        used_bytes: usize,
        budget_bytes: usize,
    },

    /// A syntactically valid query used a pattern the R2RML rewrite cannot
    /// convert to a table scan on a virtual (graph-source) dataset — currently a
    /// VARIABLE predicate paired with a BOUND term (`?s ?p <iri>` / `?s ?p "x"`),
    /// or a top-level VALUES clause on a subgraph crawl.
    ///
    /// Distinct from [`Self::InvalidQuery`] (which means *malformed*) so the API
    /// layer can surface the stable `err:r2rml/UnsupportedPattern` machine code
    /// at HTTP 400 that callers gate on, rather than matching the (previously
    /// wrong) prose. The `#[error]` Display keeps the "cannot be converted to
    /// R2RML scans" phrase existing prose-matchers rely on during migration; the
    /// `detail` names the ACTUAL unsupported shape and stays actionable.
    #[error(
        "R2RML graph source query contains a pattern that cannot be converted to \
         R2RML scans: {detail}"
    )]
    R2rmlUnsupportedPattern { detail: String },

    /// A registered mapped graph source (Iceberg / R2RML) whose R2RML mapping
    /// defines no triples: it has none (`empty_mapping: false`), or the one it
    /// has compiles to no `rr:TriplesMap` (`true`). Only a record stored before
    /// registration refused both can be in this state.
    ///
    /// Typed, and raised wherever the query names the source, so the query
    /// fails with its cause rather than reading the source as a ledger that is
    /// not there or as an empty graph.
    #[error("graph source '{graph_source_id}' {}", unmapped_cause(.empty_mapping))]
    GraphSourceUnmapped {
        graph_source_id: String,
        empty_mapping: bool,
    },

    /// An index graph source (BM25, vector, geo) named where a graph is read:
    /// the query target, `FROM` / `FROM NAMED`, or `GRAPH`. An index has no
    /// triples; its searches find it by the `f:graphSource` id in their own
    /// pattern, with the source ledger as the dataset.
    ///
    /// Typed so the query fails naming the documented form, rather than
    /// reading the index as an empty graph.
    #[error("graph source '{graph_source_id}' is {index}, not a graph: {remedy}")]
    GraphSourceNotAGraph {
        graph_source_id: String,
        /// The index kind, with its article ("a BM25 index").
        index: String,
        /// How a query reaches it instead.
        remedy: &'static str,
    },

    /// A registered graph source no reader in this build exists for: a family
    /// it was compiled without (an Iceberg / R2RML source without the
    /// `iceberg` feature, SQL without `sql`, Delta without `delta`), or a type
    /// it does not recognize (one a newer build registered).
    ///
    /// Typed so the query fails naming what the build lacks, rather than
    /// reading the source as an empty graph.
    #[error(
        "graph source '{graph_source_id}' is {family} graph source, which this build cannot \
         read: {cause}"
    )]
    GraphSourceUnsupported {
        graph_source_id: String,
        /// The family, with its article ("an Iceberg"), or the unrecognized
        /// type ("a 'f:FutureSource'").
        family: Cow<'static, str>,
        /// Why: the cargo feature it was compiled without, or that it does
        /// not recognize the type.
        cause: Cow<'static, str>,
    },

    /// A request to an API graph source failed, or its response does not fit
    /// the source's mapping. Typed so a client can tell a service the query
    /// depends on from a fault of this server.
    #[error("{0}")]
    GraphSourceCall(String),

    /// Object storage denied a read of an external table's data (S3 403 /
    /// `AccessDenied`).
    ///
    /// Kept iceberg-agnostic (plain fields, no crate dependency): the API layer
    /// lifts `IcebergError::StorageAccessDenied` into this so the server can
    /// surface HTTP 403 instead of a generic 400/500. Because S3 also returns
    /// `AccessDenied` for a missing object without `s3:ListBucket`, this means
    /// the credentials lack access **or** the object was moved/removed.
    #[error(
        "Storage access denied for {scheme}://{bucket}/{key}{region_suffix}: {message}",
        region_suffix = .region.as_deref().map(|r| format!(" (region {r})")).unwrap_or_default()
    )]
    StorageAccessDenied {
        /// The object path's scheme as written (`s3`, `s3a`, `gs`).
        scheme: &'static str,
        /// Bucket parsed from the object path.
        bucket: String,
        /// Object key parsed from the object path.
        key: String,
        /// Configured/resolved region, if known.
        region: Option<String>,
        /// The underlying storage error detail.
        message: String,
    },

    /// The source's storage identity does not serve this path's scheme (an
    /// AWS identity asked for `gs://` without a GCS interop endpoint, a Google
    /// identity asked for `s3://`). Refused, never re-routed.
    #[error("{message}")]
    StorageSchemeNotServed {
        /// The refused path's scheme (`s3`, `gs`, `file`, …).
        scheme: String,
        /// The rendered refusal, naming the path and the identity.
        message: String,
    },

    /// The catalog authorized the table but vended no storage credentials while
    /// the source requires them (`vended_credentials = true`).
    ///
    /// Fail-closed: the scan is refused rather than silently downgrading to
    /// ambient (process-default) AWS credentials.
    #[error(
        "Catalog {catalog_uri} authorized the table but vended no storage credentials; \
         either fix the catalog's credential vending or set vended_credentials=false on \
         the source to explicitly use ambient AWS credentials"
    )]
    CatalogCredentialsNotVended {
        /// The REST catalog URI that authorized the table.
        catalog_uri: String,
    },

    /// A BM25 or vector index whose source ledger's name now holds another
    /// ledger than the one it indexed: it answers for the new ledger only
    /// once recreated over it. The API surfaces HTTP 409.
    #[error("{0}")]
    GraphSourceSuspended(String),

    /// The catalog refused this principal access to the table (its 401/403),
    /// in the catalog's own words.
    #[error("Catalog denied access to table '{table}': {message}")]
    CatalogAccessDenied {
        /// The table as the catalog names it.
        table: String,
        /// The catalog's refusal.
        message: String,
    },

    /// A Google catalog refused the request because it names no quota project.
    #[error("{message}")]
    CatalogQuotaProjectRequired {
        /// The table the refused request was for.
        table: String,
        /// The rendered refusal, naming the fix.
        message: String,
    },

    /// A Google token exchange for a graph source's identity was refused or
    /// failed. Carries Google's status and error code, never a response body.
    #[error("{message}")]
    GoogleTokenExchange {
        /// Which exchange (`sts`, `impersonation`, `jwt`, `refresh`, `metadata`).
        stage: String,
        /// Google's HTTP status, or `None` when no response arrived.
        status: Option<u16>,
        /// Google's error code, or a fixed Fluree code.
        reason: Option<String>,
        /// The rendered refusal.
        message: String,
    },

    /// A graph source's Google credential configuration was refused. Names
    /// the field, never its value.
    #[error("Invalid Google credentials: {0}")]
    GoogleCredentialsInvalid(String),

    /// A host-derived identity was refused by the instance's host-identity
    /// policy.
    #[error("{message}")]
    HostIdentityRefused {
        /// The refused kind (`aws`, `google-metadata`, `google-adc`, `google-wif`).
        kind: String,
        /// The rendered refusal, naming the setting that governs it.
        message: String,
    },

    /// A token from a host identity was not sent to a host that is not one of
    /// Google's APIs (the source's catalog or endpoint pointed elsewhere).
    #[error("{message}")]
    GoogleTokenHostRefused {
        /// The host identity the token is from (`google-metadata`, …).
        kind: String,
        /// The host the request was for.
        host: String,
        /// The rendered refusal, naming the setting that governs it.
        message: String,
    },

    /// Internal error (should not happen in normal operation)
    #[error("Internal error: {0}")]
    Internal(String),

    /// A nameservice lookup the query depends on failed: a backend fault, not
    /// the caller's, so it is reported as a server error the client may retry
    /// (never as a 400).
    #[error("Nameservice error: {0}")]
    Nameservice(String),

    /// Policy evaluation error
    #[error("Policy error: {0}")]
    Policy(String),

    /// A sync read needed CAS bytes that are not resident (wasm/residency
    /// read tier). Typed so io-preserving frames can catch it without
    /// string matching — the store-level miss register
    /// ([`fluree_db_core::storage::residency::MissRegister`]) is the
    /// load-bearing carrier; this variant is belt-and-braces where the
    /// `io::Error` survives (mirrors the `FuelLimitExceeded` precedent).
    #[error("{0}")]
    NeedFetch(fluree_db_core::storage::residency::NeedFetch),

    /// Query mode not yet supported with binary indexes
    #[error("Unsupported mode: {0}")]
    UnsupportedMode(String),

    /// A syntactically valid query feature is not yet implemented.
    ///
    /// Distinguished from [`Self::UnsupportedMode`] (which is mode-bound) and
    /// [`Self::InvalidQuery`] (which is user-error). Examples: edge
    /// annotations parsed but no executor wired, deferred property-path
    /// shapes, etc.
    #[error("Unsupported feature: {0}")]
    UnsupportedFeature(String),

    /// Requested time range not covered by binary index
    #[error("Time range not covered: requested t={requested_t} but base_t={base_t}")]
    TimeRangeNotCovered { requested_t: i64, base_t: i64 },

    /// Arithmetic error during expression evaluation
    #[error("Arithmetic error: {0}")]
    Arithmetic(#[from] ArithmeticError),

    /// Comparison error during expression evaluation
    #[error("Comparison error: {0}")]
    Comparison(#[from] ComparisonError),
}

/// The tail of a [`QueryError::GraphSourceUnmapped`] message.
fn unmapped_cause(empty_mapping: &bool) -> &'static str {
    if *empty_mapping {
        "has an R2RML mapping that defines no rr:TriplesMap; register it again with a mapping \
         that defines one"
    } else {
        "has no R2RML mapping; register it again with a mapping"
    }
}

impl QueryError {
    /// Create a dictionary lookup failure with debug context.
    pub fn dictionary_lookup(msg: impl Into<String>) -> Self {
        Self::DictionaryLookup(msg.into())
    }

    /// Returns true when an expression error should degrade to false/unbound
    /// under normal SPARQL evaluation instead of aborting the query.
    pub fn can_demote_in_expression(&self) -> bool {
        matches!(
            self,
            Self::InvalidFilter(_)
                | Self::InvalidExpression(_)
                | Self::Arithmetic(_)
                | Self::Comparison(_)
        )
    }

    /// Returns true when an expression error should leave the variable UNBOUND
    /// for a SELECT/BIND/ORDER-BY solution (SPARQL 1.1 §18.5 `Extend`) instead
    /// of aborting the query.
    ///
    /// Narrower than [`Self::can_demote_in_expression`]: only *dynamic value*
    /// errors (arithmetic on incompatible operands, comparison errors) demote.
    /// *Structural* errors — a built-in called with the wrong arity, an unknown
    /// datatype IRI ([`Self::InvalidExpression`]), or a malformed filter
    /// ([`Self::InvalidFilter`]) — describe a malformed query, not dirty data, so
    /// they still surface as a query error. (Dynamic type mismatches already
    /// evaluate to `Ok(None)` → unbound without raising an error at all.)
    pub fn demotes_to_unbound_in_extend(&self) -> bool {
        matches!(self, Self::Arithmetic(_) | Self::Comparison(_))
    }

    /// Whether this error ends the query wherever it is met: a cancellation,
    /// or an exhausted memory budget or fuel. A fast path that declines to
    /// the general plan when a read fails raises these instead.
    pub fn ends_the_query(&self) -> bool {
        matches!(
            self,
            Self::Cancelled { .. } | Self::MemoryBudgetExceeded { .. } | Self::FuelLimitExceeded(_)
        )
    }

    /// Create an execution error (runtime configuration/environment issue).
    pub fn execution(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }

    /// Name the variables in an error that carries only their ids: an
    /// [`Self::UngroupedRead`] becomes an [`Self::InvalidQuery`] naming them
    /// from `vars`. Every other error is returned unchanged.
    #[must_use]
    pub fn name_variables(self, vars: &crate::var_registry::VarRegistry) -> Self {
        match self {
            Self::UngroupedRead(read) => Self::InvalidQuery(read.named_message(vars)),
            Self::LookupInput(refusal) => Self::InvalidQuery(refusal.named_message(vars)),
            other => other,
        }
    }

    /// A refusal naming a graph source no query reads as a graph: one with no
    /// mapping or an empty one, an index, or one this build has no reader for.
    /// A query that names the source fails with it; a `GRAPH ?g` whose `?g`
    /// took the source's IRI from data reads it instead as a graph outside the
    /// dataset, which yields no rows for that binding.
    pub fn is_unreadable_graph_source(&self) -> bool {
        matches!(
            self,
            Self::GraphSourceUnmapped { .. }
                | Self::GraphSourceNotAGraph { .. }
                | Self::GraphSourceUnsupported { .. }
        )
    }

    /// Create an [`Self::R2rmlUnsupportedPattern`] refusal with an actionable
    /// detail (the shape that was refused and the supported alternative). Used by
    /// the R2RML rewrite refusal sites and the graph-source crawl guard.
    pub fn r2rml_unsupported_pattern(detail: impl Into<String>) -> Self {
        Self::R2rmlUnsupportedPattern {
            detail: detail.into(),
        }
    }

    /// Convert an `io::Error` to a `QueryError`, preserving fuel-exhaustion
    /// errors (which `BinaryGraphView`/`BinaryCursor` smuggle through as
    /// `io::Error::other(FuelExceededError)`).
    pub fn from_io(context: &str, err: std::io::Error) -> Self {
        Self::from_io_ref(context, &err)
    }

    /// [`Self::from_io`] for an error that stays where it was recorded (a
    /// shared slot every check reads), keeping the same typed variants.
    pub fn from_io_ref(context: &str, err: &std::io::Error) -> Self {
        Self::typed_io(err).unwrap_or_else(|| Self::Internal(format!("{context}: {err}")))
    }

    /// The typed error an `io::Error` carries, if it is one: fuel exhaustion,
    /// a cancellation (a read that stopped when its query was cancelled), or
    /// a residency miss the host must fetch for.
    pub(crate) fn typed_io(err: &std::io::Error) -> Option<Self> {
        if let Some(fe) = err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<fluree_db_core::FuelExceededError>())
        {
            return Some(Self::FuelLimitExceeded(fe.clone()));
        }
        if let Some(reason) = err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<fluree_db_core::QueryCancellationReason>())
        {
            return Some(Self::Cancelled { reason: *reason });
        }
        fluree_db_core::storage::residency::NeedFetch::from_io_error(err)
            .map(|nf| Self::NeedFetch(nf.clone()))
    }
}

/// Result type for query operations
pub type Result<T> = std::result::Result<T, QueryError>;

#[cfg(test)]
mod tests {
    use super::QueryError;

    /// A read that stopped because its query was cancelled comes back as
    /// the cancellation, not as an internal I/O failure.
    #[test]
    fn a_cancelled_read_stays_a_cancellation() {
        let reason = fluree_db_core::QueryCancellationReason::Timeout;
        let err = QueryError::from_io("vector arena proof", std::io::Error::other(reason));
        assert!(
            matches!(err, QueryError::Cancelled { reason: r } if r == reason),
            "{err:?}"
        );
    }

    #[test]
    fn can_demote_expression_errors_only() {
        assert!(QueryError::InvalidFilter("bad regex".into()).can_demote_in_expression());
        assert!(QueryError::InvalidExpression("bad bind".into()).can_demote_in_expression());
        assert!(
            !QueryError::dictionary_lookup("missing string id".to_string())
                .can_demote_in_expression()
        );
        assert!(!QueryError::Internal("runtime failure".into()).can_demote_in_expression());
    }

    #[test]
    fn extend_demotes_only_dynamic_value_errors() {
        // §18.5 Extend: dynamic value errors leave the variable unbound.
        assert!(
            QueryError::Arithmetic(crate::eval::ArithmeticError::TypeMismatch)
                .demotes_to_unbound_in_extend()
        );
        // Structural errors (arity, unknown datatype IRI) stay query errors.
        assert!(
            !QueryError::InvalidExpression("IRI requires exactly 1 argument".into())
                .demotes_to_unbound_in_extend()
        );
        assert!(!QueryError::InvalidFilter("bad regex".into()).demotes_to_unbound_in_extend());
        // Fatal infrastructure errors always propagate.
        assert!(
            !QueryError::dictionary_lookup("missing string id".to_string())
                .demotes_to_unbound_in_extend()
        );
    }

    #[test]
    fn storage_access_denied_display_names_object_and_region() {
        let e = QueryError::StorageAccessDenied {
            scheme: "s3",
            bucket: "b".to_string(),
            key: "warehouse/t/data/f.parquet".to_string(),
            region: Some("us-east-2".to_string()),
            message: "service error: AccessDenied".to_string(),
        };
        let shown = e.to_string();
        assert!(
            shown.contains("s3://b/warehouse/t/data/f.parquet"),
            "{shown}"
        );
        assert!(shown.contains("region us-east-2"), "{shown}");

        // Region is omitted cleanly when unknown.
        let no_region = QueryError::StorageAccessDenied {
            scheme: "s3",
            bucket: "b".to_string(),
            key: "k".to_string(),
            region: None,
            message: "m".to_string(),
        };
        assert_eq!(
            no_region.to_string(),
            "Storage access denied for s3://b/k: m"
        );

        // A GCS object is named by its own scheme.
        let gcs = QueryError::StorageAccessDenied {
            scheme: "gs",
            bucket: "lake".to_string(),
            key: "k".to_string(),
            region: None,
            message: "m".to_string(),
        };
        assert_eq!(gcs.to_string(), "Storage access denied for gs://lake/k: m");
    }

    #[test]
    fn catalog_credentials_not_vended_display_is_actionable() {
        let e = QueryError::CatalogCredentialsNotVended {
            catalog_uri: "https://catalog.example/v1".to_string(),
        };
        let shown = e.to_string();
        assert!(shown.contains("https://catalog.example/v1"), "{shown}");
        assert!(shown.contains("vended_credentials=false"), "{shown}");
    }
}
