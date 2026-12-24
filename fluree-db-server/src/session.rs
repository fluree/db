//! What a request tells an API graph source about its caller.
//!
//! A mapping or a connection of an API source can send a value of the caller's
//! session, `{session.customerId}`. The operator says where each comes from
//! (`--data-auth-session-value`): a claim of the verified token, or a header of
//! the request. A query cannot give one, and a source that needs a value nobody
//! named is refused.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderName};
use fluree_db_api::QueryExecutionOptions;
use fluree_db_core::VerifiedIdentity;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where one session value comes from: `customerId=claim:customer_id`, or
/// `accessToken=header:x-customer-token`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct SessionValueSource {
    name: String,
    from: Origin,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Origin {
    /// A top-level claim, by its whole name, dots included.
    Claim(String),
    Header(HeaderName),
}

impl FromStr for SessionValueSource {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let expected = || format!("'{text}' must be NAME=claim:CLAIM or NAME=header:HEADER");
        let (name, from) = text.trim().split_once('=').ok_or_else(expected)?;
        let mut chars = name.chars();
        let is_name = chars
            .next()
            .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
            && chars.all(|c| c == '_' || c.is_ascii_alphanumeric());
        if !is_name {
            return Err(format!(
                "'{name}' is not a name for a session value: letters, digits and `_`"
            ));
        }
        let from = match from.split_once(':') {
            Some(("claim", claim)) if !claim.is_empty() => Origin::Claim(claim.to_owned()),
            Some(("header", header)) => Origin::Header(
                HeaderName::from_str(header)
                    .map_err(|_| format!("'{header}' is not the name of a header"))?,
            ),
            _ => return Err(expected()),
        };
        Ok(Self {
            name: name.to_owned(),
            from,
        })
    }
}

impl TryFrom<String> for SessionValueSource {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        text.parse()
    }
}

impl From<SessionValueSource> for String {
    fn from(source: SessionValueSource) -> Self {
        source.to_string()
    }
}

impl fmt::Display for SessionValueSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.from {
            Origin::Claim(claim) => write!(f, "{}=claim:{claim}", self.name),
            Origin::Header(header) => write!(f, "{}=header:{header}", self.name),
        }
    }
}

/// Refuse a table that says twice where one value comes from.
pub(crate) fn validate(table: &[SessionValueSource]) -> Result<(), String> {
    for (i, source) in table.iter().enumerate() {
        if table[..i].iter().any(|other| other.name == source.name) {
            return Err(format!(
                "the session value '{}' is given twice in --data-auth-session-value",
                source.name
            ));
        }
    }
    Ok(())
}

/// The session values of one request. They can be credentials, so `Debug` prints
/// the names alone.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Session(Arc<BTreeMap<String, String>>);

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Session {
    /// Those that `table` takes from the claims of a verified token.
    pub(crate) fn of_claims(table: &[SessionValueSource], claims: &Value) -> Self {
        Self::collect(table, |from| match from {
            Origin::Claim(claim) => match &claims[claim.as_str()] {
                Value::String(text) => Some(text.clone()),
                Value::Number(number) => Some(number.to_string()),
                Value::Bool(is) => Some(is.to_string()),
                // No one text stands for a list or an object.
                Value::Null | Value::Array(_) | Value::Object(_) => None,
            },
            Origin::Header(_) => None,
        })
    }

    /// These, and those that `table` takes from the request's `headers`.
    pub(crate) fn with_headers(&self, table: &[SessionValueSource], headers: &HeaderMap) -> Self {
        let given = Self::collect(table, |from| match from {
            Origin::Header(name) => Some(headers.get(name)?.to_str().ok()?.to_owned()),
            Origin::Claim(_) => None,
        });
        if given.0.is_empty() {
            return self.clone();
        }
        let mut all = BTreeMap::clone(&self.0);
        all.extend(given.0.iter().map(|(k, v)| (k.clone(), v.clone())));
        Self(Arc::new(all))
    }

    fn collect(table: &[SessionValueSource], value: impl Fn(&Origin) -> Option<String>) -> Self {
        let values = table
            .iter()
            .filter_map(|source| Some((source.name.clone(), value(&source.from)?)));
        Self(Arc::new(values.collect()))
    }
}

/// Who a request's queries run for, as far as the server has verified it.
#[derive(Debug, Clone, Default)]
pub(crate) struct QueryCaller {
    /// The credential's DID, or the bearer's identity. Never a header or body
    /// value: `f:overrideControl` is decided by it.
    pub(crate) identity: Option<VerifiedIdentity>,
    pub(crate) session: Session,
}

impl QueryCaller {
    pub(crate) fn options(&self) -> QueryExecutionOptions {
        let mut options = QueryExecutionOptions::new();
        if let Some(identity) = &self.identity {
            options = options.with_server_identity(identity.clone());
        }
        if !self.session.0.is_empty() {
            let values = self.session.0.iter();
            options = options.with_session_values(values.map(|(k, v)| (k.as_str(), v.as_str())));
        }
        options
    }
}

impl From<Option<VerifiedIdentity>> for QueryCaller {
    fn from(identity: Option<VerifiedIdentity>) -> Self {
        Self {
            identity,
            session: Session::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table(sources: &[&str]) -> Vec<SessionValueSource> {
        sources.iter().map(|s| s.parse().unwrap()).collect()
    }

    #[test]
    fn a_source_is_a_claim_or_a_header() {
        for text in [
            "customerId=claim:customer_id",
            "who=claim:https://example.com/who",
            "token=header:x-customer-token",
        ] {
            assert_eq!(table(&[text])[0].to_string(), text);
        }
        for (text, why) in [
            ("customerId", "must be NAME="),
            ("customerId=customer_id", "must be NAME="),
            ("customerId=claim:", "must be NAME="),
            ("customerId=query:x", "must be NAME="),
            ("customer-id=claim:x", "not a name"),
            ("=claim:x", "not a name"),
            ("a=header:x y", "not the name of a header"),
        ] {
            let error = text.parse::<SessionValueSource>().unwrap_err();
            assert!(error.contains(why), "{text}: {error}");
        }
        assert!(validate(&table(&["a=claim:x", "b=claim:x"])).is_ok());
        assert!(validate(&table(&["a=claim:x", "a=header:x"])).is_err());
    }

    #[test]
    fn values_come_from_where_the_table_says() {
        let table = table(&[
            "id=claim:customer.id",
            "number=claim:n",
            "list=claim:l",
            "absent=claim:a",
            "token=header:X-Token",
            "none=header:X-None",
        ]);
        let claims = json!({"customer.id": "c-1", "n": 42, "l": ["x"], "token": "of the claims",
                            "none": "of the claims"});
        let mut headers = HeaderMap::new();
        headers.insert("x-token", "t-secret".parse().unwrap());
        headers.insert("id", "of a header".parse().unwrap());
        let session = Session::of_claims(&table, &claims).with_headers(&table, &headers);
        let got: Vec<(&str, &str)> = session
            .0
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(
            got,
            [("id", "c-1"), ("number", "42"), ("token", "t-secret")]
        );
        let shown = format!("{session:?}");
        assert!(
            shown.contains("token") && !shown.contains("t-secret"),
            "{shown}"
        );
    }
}
