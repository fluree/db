//! What can go wrong, and where.

use std::fmt;

use thiserror::Error;

pub type Result<T> = std::result::Result<T, HttpSourceError>;

/// A part of a response that a mapping's author needs to see, and that whoever
/// runs a query may not. `Debug` leaves it out, as the error's message does.
#[derive(Clone, PartialEq, Eq)]
pub struct Withheld(pub String);

impl fmt::Debug for Withheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Withheld(..)")
    }
}

/// A fault in a mapping, a request or a response. A response's message names
/// the place and the kind of value there, never the value: it reaches a caller
/// whose view policy may hide that property.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HttpSourceError {
    /// The mapping document is not one this version accepts.
    #[error("mapping, at `{at}`: {reason}")]
    Mapping { at: String, reason: String },
    /// Two mappings of one source cannot be used together.
    #[error("mappings `{first}` and `{second}`: {reason}")]
    Together {
        first: String,
        second: String,
        reason: String,
    },
    /// The request cannot be made from the inputs given.
    #[error("request: {0}")]
    Request(String),
    /// The response does not fit the mapping.
    #[error("response, at `{at}`: {reason}")]
    Response { at: String, reason: String },
    /// A code of the response that the mapping does not list. Its author needs
    /// the code itself, which the message leaves out.
    #[error("response, at `{at}`: is a code the @map does not list and has no @default for")]
    UnknownCode { at: String, code: Withheld },
    /// The response says itself that the request failed.
    #[error("response, at `{at}`: the API reports a failure here")]
    Failed { at: String, report: Withheld },
    /// Text that is not JSON.
    #[error("not valid JSON: {0}")]
    Json(String),
}

impl HttpSourceError {
    pub(crate) fn mapping(at: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Mapping {
            at: at.into(),
            reason: reason.into(),
        }
    }

    pub(crate) fn response(at: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Response {
            at: at.into(),
            reason: reason.into(),
        }
    }
}
