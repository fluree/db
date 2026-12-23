//! What can go wrong between a query and the API.

use fluree_db_iceberg::IcebergError;
use thiserror::Error;

use crate::error::HttpSourceError;

pub type Result<T> = std::result::Result<T, ConnectionError>;

/// A fault of a connection or a call. A call's message names its request by the
/// mapping's template, and never a value sent or received: it reaches a caller
/// whose view policy may hide it.
#[derive(Debug, Error)]
pub enum ConnectionError {
    #[error("API source configuration: {0}")]
    Config(String),
    /// Credential material that could not be resolved or obtained.
    #[error("API source authentication: {0}")]
    Auth(String),
    /// A graph-source identity refusal from the shared auth machinery, kept
    /// typed so it is reported with the same code and status as for an Iceberg
    /// source.
    #[error("{0}")]
    Identity(IcebergError),
    #[error("{request}: {reason}")]
    Call { request: String, reason: String },
    #[error(transparent)]
    Source(#[from] HttpSourceError),
}

impl From<IcebergError> for ConnectionError {
    fn from(e: IcebergError) -> Self {
        match e {
            IcebergError::Config(reason) => Self::Config(reason),
            e if e.is_identity_refusal() => Self::Identity(e),
            e => Self::Auth(e.to_string()),
        }
    }
}
