//! The connection of an API source: where it is, how to authenticate, and how
//! much a query may ask of it.
//!
//! Stored as the opaque `config` JSON of a `f:ApiMapping` nameservice record.
//! The mappings themselves are stored in CAS and only referenced.

use std::collections::BTreeMap;
use std::sync::Arc;

use fluree_db_iceberg::auth::AuthConfig;
use fluree_db_iceberg::net::validate_service_url;
use fluree_db_iceberg::{ConfigValue, SecretResolver};
use reqwest::header::HeaderName;
use serde::{Deserialize, Serialize};

use crate::connection_error::{ConnectionError, Result};
use crate::request::{is_header_value, is_reserved_header};
use crate::template::{Part, Template, SESSION};

/// Persisted configuration of one API graph source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiGsConfig {
    /// What every request's path is under, such as
    /// `https://api.example.com/payments`.
    pub base_url: String,

    /// Shares the Iceberg REST catalog's shape, so the same `env_var` and
    /// `secret_ref` values apply.
    #[serde(default)]
    pub auth: AuthConfig,

    /// Sent with every request, such as an API key's header.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, ConfigValue>,

    /// Sent with every request, and made from the session of whoever runs the
    /// query, such as `"Authorization": "Bearer {session.accessToken}"` for an
    /// API that wants its own customer's token.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub session_headers: BTreeMap<String, String>,

    pub mappings: Vec<StoredMapping>,

    /// The ledger that a mapping's `subject` shape is checked in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<String>,

    /// The instance of `ledger` when the source was registered. One dropped
    /// and created again under the name is another ledger, and whoever created
    /// it could grant themselves any lookup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger_instance: Option<String>,

    /// Optional model ledger (`name:branch`) whose default graph supplies this
    /// source's view policies and class/property hierarchy (see the Iceberg
    /// config's field of the same name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,

    /// The instance of the `model` ledger when the source was registered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_instance: Option<String>,

    /// Optional `default-allow` for governed requests that match no policy
    /// (see the Iceberg config's field of the same name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_allow: Option<bool>,

    /// Whether the source is read under the policy of `ledger`, as a query of that
    /// ledger is, and has no `model` or `default_allow` of its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ledger_policy: bool,

    #[serde(default)]
    pub limits: Limits,
}

/// A mapping document in CAS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredMapping {
    pub name: String,
    /// Its content id.
    pub source: String,
}

/// How much one query may ask of the API, and how long it waits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    /// Requests one query may make. Checked before a batch of them is sent.
    pub calls_per_query: usize,
    /// Requests of one query in flight at a time.
    pub in_flight_per_query: usize,
    /// Requests in flight at a time, from every query this process runs.
    pub in_flight: usize,
    /// How long one request may take, the body included.
    pub timeout_secs: u64,
    /// How long a query waits on an API that answers 429 or 503 before it
    /// gives up.
    pub retry_secs: u64,
    /// The largest response read.
    pub response_bytes: usize,
    /// The most a query keeps of the responses it has read.
    pub kept_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            calls_per_query: 1000,
            in_flight_per_query: 8,
            in_flight: 32,
            timeout_secs: 10,
            retry_secs: 30,
            response_bytes: 1024 * 1024,
            kept_bytes: 64 * 1024 * 1024,
        }
    }
}

impl ApiGsConfig {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            auth: AuthConfig::default(),
            headers: BTreeMap::new(),
            session_headers: BTreeMap::new(),
            mappings: Vec::new(),
            ledger: None,
            ledger_instance: None,
            model: None,
            model_instance: None,
            default_allow: None,
            ledger_policy: false,
            limits: Limits::default(),
        }
    }

    pub fn from_json(json: &str) -> Result<Self> {
        serde_json::from_str(json)
            .map_err(|e| ConnectionError::Config(format!("invalid config JSON: {e}")))
    }

    pub fn to_json(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|e| ConnectionError::Config(format!("serialize config: {e}")))
    }

    /// Structural validation: the URL, the header names and the limits.
    pub fn validate(&self) -> Result<()> {
        let refuse = |reason: String| Err(ConnectionError::Config(reason));
        validate_service_url("base URL", &self.base_url)
            .map_err(|e| ConnectionError::Config(e.to_string()))?;
        if let Some(c) = self.base_url.chars().find(|c| ['?', '#'].contains(c)) {
            return refuse(format!(
                "the base URL has a `{c}`; a query goes in the mapping's request"
            ));
        }
        if base_has_credentials(&self.base_url) {
            return refuse(
                "the base URL holds a user name or password; use `auth` or `headers`".into(),
            );
        }
        for name in self.headers.keys().chain(self.session_headers.keys()) {
            if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err() {
                return refuse(format!("`{name}` is not a header name"));
            }
            // An API key is often sent as `Authorization`, which the
            // connection may set.
            if is_reserved_header(name) && !name.eq_ignore_ascii_case("authorization") {
                return refuse(format!("the header `{name}` is set by the client"));
            }
            if name.eq_ignore_ascii_case("authorization") && self.auth != AuthConfig::None {
                return refuse("`Authorization` is given twice, by `auth` and by a header".into());
            }
        }
        for name in self.session_headers.keys() {
            let mut fixed = self.headers.keys();
            if fixed.any(|fixed| fixed.eq_ignore_ascii_case(name)) {
                return refuse(format!(
                    "the header `{name}` is given twice, by `headers` and by `session_headers`"
                ));
            }
        }
        self.session_templates()?;
        let limits = &self.limits;
        for (name, zero) in [
            ("calls_per_query", limits.calls_per_query == 0),
            ("in_flight_per_query", limits.in_flight_per_query == 0),
            ("in_flight", limits.in_flight == 0),
            ("timeout_secs", limits.timeout_secs == 0),
            ("response_bytes", limits.response_bytes == 0),
            ("kept_bytes", limits.kept_bytes == 0),
        ] {
            if zero {
                return refuse(format!("the limit `{name}` must be positive"));
            }
        }
        // What counts them holds no more, and panics.
        let most = tokio::sync::Semaphore::MAX_PERMITS;
        if limits.in_flight > most {
            return refuse(format!("the limit `in_flight` cannot be over {most}"));
        }
        Ok(())
    }

    /// The session headers, by name, each with what it is made of.
    pub(crate) fn session_templates(&self) -> Result<Vec<(HeaderName, Template)>> {
        let templates = self.session_headers.iter().map(|(name, text)| {
            let refuse = |reason: String| {
                ConnectionError::Config(format!("the session header `{name}` {reason}"))
            };
            let key = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| refuse("is not a header name".into()))?;
            let template = Template::parse(text).map_err(refuse)?;
            let from_session = |part: &Part| match part {
                Part::Text(text) => is_header_value(text),
                Part::Input(name) => name.starts_with(SESSION),
                Part::Value(_) => false,
            };
            if !template.parts.iter().all(from_session) {
                return Err(refuse(
                    "can hold printable ASCII and `{session.name}` alone".into(),
                ));
            }
            if template.as_constant().is_some() {
                return Err(refuse(
                    "takes nothing from the session; give it under `headers`".into(),
                ));
            }
            Ok((key, template))
        });
        templates.collect()
    }

    /// The names of the session values that every request needs, as in
    /// `{session.name}`.
    pub fn session_inputs(&self) -> Result<Vec<String>> {
        let mut names: Vec<String> = self
            .session_templates()?
            .iter()
            .flat_map(|(_, template)| template.inputs())
            .map(ToOwned::to_owned)
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    /// Resolve every `secret_ref`. Fields without one clone through untouched.
    pub async fn hydrate(&self, resolver: Option<&Arc<dyn SecretResolver>>) -> Result<Self> {
        let auth = self.auth.hydrate(resolver).await?;
        let mut headers = BTreeMap::new();
        for (name, value) in &self.headers {
            headers.insert(name.clone(), value.hydrate(resolver).await?);
        }
        Ok(Self {
            auth,
            headers,
            ..self.clone()
        })
    }
}

fn base_has_credentials(base: &str) -> bool {
    reqwest::Url::parse(base)
        .is_ok_and(|url| !url.username().is_empty() || url.password().is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_minimal_config_takes_the_default_limits() {
        let config = ApiGsConfig::from_json(
            r#"{"base_url": "https://api.example.com/v1", "mappings": [],
                "limits": {"calls_per_query": 5}}"#,
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.limits.calls_per_query, 5);
        assert_eq!(config.limits.timeout_secs, 10);
        assert_eq!(config.auth, AuthConfig::None);
        let back = ApiGsConfig::from_json(&config.to_json().unwrap()).unwrap();
        assert_eq!(back.limits, config.limits);
    }

    #[test]
    fn a_config_no_request_could_use_is_refused() {
        let with = |change: &dyn Fn(&mut ApiGsConfig)| {
            let mut config = ApiGsConfig::new("https://api.example.com");
            change(&mut config);
            config.validate().map_err(|e| e.to_string())
        };
        with(&|_| {}).unwrap();
        with(&|c| c.base_url = "http://localhost:9000/api/".into()).unwrap();
        with(&|c| {
            c.headers.insert("X-Api-Key".into(), "k".into());
            c.headers.insert("Authorization".into(), "Key k".into());
        })
        .unwrap();
        let session = |name: &'static str, text: &'static str| {
            move |c: &mut ApiGsConfig| {
                c.session_headers.insert(name.into(), text.into());
            }
        };
        with(&session("Authorization", "Bearer {session.token}")).unwrap();
        let mut config = ApiGsConfig::new("https://api.example.com");
        session("Authorization", "Bearer {session.token}")(&mut config);
        session("X-Who", "{session.region}/{session.token}")(&mut config);
        assert_eq!(
            config.session_inputs().unwrap(),
            ["session.region", "session.token"]
        );
        for (name, text, reason) in [
            ("Host", "{session.a}", "set by the client"),
            ("X A", "{session.a}", "not a header name"),
            ("X-A", "fixed", "takes nothing from the session"),
            ("X-A", "{session.a", "never closed"),
            ("X-A", "{id}", "`{session.name}` alone"),
            ("X-A", "{new.uuid}", "`{session.name}` alone"),
            ("X-A", "{$.a}", "`{session.name}` alone"),
            ("X-A", "é {session.a}", "`{session.name}` alone"),
        ] {
            let error = with(&session(name, text)).unwrap_err();
            assert!(error.contains(reason), "{name}: {text}: {error}");
        }
        for (change, reason) in [
            (
                &(|c: &mut ApiGsConfig| c.base_url = "http://169.254.169.254/".into())
                    as &dyn Fn(&mut ApiGsConfig),
                "metadata",
            ),
            (&|c| c.base_url = "ftp://x".into(), "scheme"),
            (&|c| c.base_url = "https://x/?a=1".into(), "`?`"),
            (&|c| c.base_url = "https://u:p@x".into(), "password"),
            (
                &|c| {
                    c.headers.insert("Host".into(), "x".into());
                },
                "set by the client",
            ),
            (
                &|c| {
                    c.auth = AuthConfig::Bearer { token: "t".into() };
                    c.headers.insert("authorization".into(), "x".into());
                },
                "twice",
            ),
            (
                &|c| {
                    c.auth = AuthConfig::Bearer { token: "t".into() };
                    c.session_headers
                        .insert("authorization".into(), "{session.a}".into());
                },
                "twice",
            ),
            (
                &|c| {
                    c.headers.insert("X-Key".into(), "k".into());
                    c.session_headers
                        .insert("x-key".into(), "{session.a}".into());
                },
                "twice",
            ),
            (&|c| c.limits.in_flight = 0, "`in_flight`"),
            (&|c| c.limits.in_flight = usize::MAX, "cannot be over"),
        ] {
            let error = with(change).unwrap_err();
            assert!(error.contains(reason), "{reason}: {error}");
        }
    }
}
