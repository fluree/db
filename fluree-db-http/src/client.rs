//! Requests to the API a connection names.
//!
//! The connection fixes the scheme, host and base path, and a request can only
//! add to them: its URL is checked again once parsed. Redirects are not
//! followed, and link-local addresses are refused
//! ([`fluree_db_iceberg::net::service_client_builder`]).
//!
//! No message or trace holds a value of a request, a credential or a part of a
//! response: they name the request by the mapping's own template.

use std::sync::Arc;
use std::time::{Duration, Instant};

use fluree_db_iceberg::auth::SendCatalogAuth;
use fluree_db_iceberg::net::service_client_builder;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, CONTENT_TYPE, RETRY_AFTER};
use reqwest::{StatusCode, Url};
use tokio::sync::Semaphore;
use tracing::Instrument;

use crate::config::{ApiGsConfig, Limits};
use crate::connection_error::{ConnectionError, Result};
use crate::error::HttpSourceError;
use crate::request::{fill, is_header_value, Method, RenderedRequest, Values};
use crate::template::Template;

/// The least wait after a 429 or 503: it doubles each time, up to the longest.
/// An API that says to come back at once, or does not say when, is not asked
/// without a pause.
const FIRST_WAIT: Duration = Duration::from_millis(250);
const LONGEST_WAIT: Duration = Duration::from_secs(5);

/// What the API said about one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Body(Arc<str>),
    /// 404, 410 or 204: there is nothing there.
    Nothing,
}

/// A client bound to one connection.
pub struct ApiClient {
    http: reqwest::Client,
    base: Url,
    headers: HeaderMap,
    /// Filled for each request: the client serves every caller.
    session_headers: Vec<(HeaderName, Template)>,
    auth: Arc<dyn SendCatalogAuth>,
    limits: Limits,
    in_flight: Semaphore,
}

impl std::fmt::Debug for ApiClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiClient")
            .field("base", &self.base.as_str())
            .finish_non_exhaustive()
    }
}

impl ApiClient {
    /// `config` must already be hydrated (no `secret_ref` left).
    pub fn new(config: &ApiGsConfig, auth: Arc<dyn SendCatalogAuth>) -> Result<Self> {
        config.validate()?;
        let limits = config.limits.clone();
        let http = service_client_builder()
            .connect_timeout(Duration::from_secs(limits.timeout_secs))
            .timeout(Duration::from_secs(limits.timeout_secs))
            .build()
            .map_err(|e| ConnectionError::Config(format!("build HTTP client: {e}")))?;
        let mut headers = HeaderMap::new();
        for (name, value) in &config.headers {
            let refuse = |what| ConnectionError::Config(format!("the header `{name}` {what}"));
            let key = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| refuse("is not a header name"))?;
            let mut value = HeaderValue::from_str(&value.resolve()?)
                .map_err(|_| refuse("has a value no header can hold"))?;
            value.set_sensitive(true);
            headers.insert(key, value);
        }
        let base = Url::parse(config.base_url.trim_end_matches('/'))
            .map_err(|e| ConnectionError::Config(format!("the base URL is not a URL: {e}")))?;
        Ok(Self {
            http,
            base,
            headers,
            session_headers: config.session_templates()?,
            auth,
            in_flight: Semaphore::new(limits.in_flight),
            limits,
        })
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// Make `request`, which `name` describes in messages. A 429 or 503 is
    /// tried again, as the same request, until the limit on that runs out, if
    /// the request is `repeatable`. `session` holds the values that the
    /// connection's own headers take from the caller's session.
    pub async fn send(
        &self,
        request: &RenderedRequest,
        name: &str,
        repeatable: bool,
        session: &Values,
    ) -> Result<Answer> {
        let span = tracing::debug_span!(
            "api_call",
            request = name,
            status = tracing::field::Empty,
            attempts = tracing::field::Empty,
            bytes = tracing::field::Empty,
            elapsed_ms = tracing::field::Empty,
        );
        let started = Instant::now();
        async {
            let answer = self
                .send_patiently(request, name, repeatable, session)
                .await;
            let span = tracing::Span::current();
            span.record("elapsed_ms", started.elapsed().as_millis() as u64);
            if let Ok(Answer::Body(body)) = &answer {
                span.record("bytes", body.len());
            }
            match &answer {
                Ok(_) => tracing::debug!("api call answered"),
                Err(error) => tracing::debug!(%error, "api call failed"),
            }
            answer
        }
        .instrument(span)
        .await
    }

    async fn send_patiently(
        &self,
        request: &RenderedRequest,
        name: &str,
        repeatable: bool,
        session: &Values,
    ) -> Result<Answer> {
        let url = self.url(request)?;
        let session = self.session_headers(session)?;
        let patience = Duration::from_secs(self.limits.retry_secs);
        let mut wait = FIRST_WAIT;
        let mut attempts = 0;
        // Since the first request went out: a wait for this server's own other
        // requests is not a wait on the API.
        let mut first_sent = None;
        loop {
            attempts += 1;
            // Held for the attempt alone, so waiting blocks no other request.
            let permit = self.in_flight.acquire().await;
            let started = *first_sent.get_or_insert_with(Instant::now);
            let response = self.send_once(&url, request, &session, name).await?;
            let status = response.status();
            tracing::Span::current()
                .record("status", status.as_u16())
                .record("attempts", attempts);
            if !matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            ) {
                return self.read(response, name).await;
            }
            if !repeatable {
                return Err(call(
                    name,
                    format!(
                        "the API answered {status}, and the mapping does not say that this \
                         request is `repeatable`"
                    ),
                ));
            }
            let pause = retry_after(&response).unwrap_or_default().max(wait);
            drop((permit, response));
            // Saturating, as the API may ask for any number of seconds.
            if started.elapsed().saturating_add(pause) >= patience {
                return Err(call(
                    name,
                    format!(
                        "the API answered {status} each of {attempts} times, and to ask again \
                         would take longer than the `retry_secs` limit of {} s",
                        self.limits.retry_secs
                    ),
                ));
            }
            tokio::time::sleep(pause).await;
            wait = (wait * 2).min(LONGEST_WAIT);
        }
    }

    /// The request's URL, still under the base path once it is parsed.
    fn url(&self, request: &RenderedRequest) -> Result<Url> {
        let base = self.base.as_str().trim_end_matches('/');
        let url = Url::parse(&format!("{base}{}", request.target))
            .map_err(|e| source_error(format!("its URL is not valid: {e}")))?;
        // A parser may rewrite a path (`..`, `%2e`, a backslash). The mapping
        // refuses each it knows of; what comes out must be what went in.
        let path = request.target.split('?').next().unwrap_or_default();
        let expected = format!("{}{path}", self.base.path().trim_end_matches('/'));
        if url.origin() != self.base.origin() || url.path() != expected {
            return Err(source_error(
                "its path does not stay as written under the base URL".into(),
            ));
        }
        Ok(url)
    }

    /// The connection's headers for this caller. An error does not hold a value.
    fn session_headers(&self, session: &Values) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        for (name, template) in &self.session_headers {
            let mut inputs = template.inputs();
            if let Some(missing) = inputs.find(|input| session.is_blank(input)) {
                return Err(source_error(format!(
                    "the session has no value for `{missing}`, which the header `{name}` needs"
                )));
            }
            let text = fill(template, session)?;
            let value = HeaderValue::from_str(&text)
                .ok()
                .filter(|_| is_header_value(&text));
            let mut value = value.ok_or_else(|| {
                source_error(format!(
                    "the header `{name}` cannot hold what the session gives for it"
                ))
            })?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok(headers)
    }

    async fn send_once(
        &self,
        url: &Url,
        request: &RenderedRequest,
        session: &HeaderMap,
        name: &str,
    ) -> Result<reqwest::Response> {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        for (key, value) in &request.headers {
            let parsed = HeaderName::from_bytes(key.as_bytes())
                .ok()
                .zip(HeaderValue::from_str(value).ok());
            let Some((key, value)) = parsed else {
                return Err(source_error(format!("`{key}` cannot be sent as a header")));
            };
            headers.insert(key, value);
        }
        // Last, so a mapping's header never stands in for a credential.
        headers.extend(self.auth.request_headers(url.as_str()).await?);
        for (key, value) in self.headers.iter().chain(session) {
            headers.insert(key, value.clone());
        }
        let method = match request.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
        };
        let mut sending = self.http.request(method, url.clone());
        if let Some(body) = &request.body {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            sending = sending.body(body.clone());
        }
        sending
            .headers(headers)
            .send()
            .await
            .map_err(|e| call(name, transport_failure(&e, &self.limits)))
    }

    async fn read(&self, mut response: reqwest::Response, name: &str) -> Result<Answer> {
        let status = response.status();
        if matches!(
            status,
            StatusCode::NOT_FOUND | StatusCode::GONE | StatusCode::NO_CONTENT
        ) {
            return Ok(Answer::Nothing);
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            return Err(call(
                name,
                format!("the API answered {status}: it refused the credentials it was sent"),
            ));
        }
        if status.is_redirection() {
            return Err(call(
                name,
                format!("the API answered {status}, and redirects are not followed"),
            ));
        }
        if status != StatusCode::OK {
            return Err(call(name, format!("the API answered {status}")));
        }
        let limit = self.limits.response_bytes;
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| call(name, transport_failure(&e, &self.limits)))?
        {
            if body.len() + chunk.len() > limit {
                return Err(call(
                    name,
                    format!("the response is over the `response_bytes` limit of {limit}"),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        String::from_utf8(body)
            .map(|text| Answer::Body(text.into()))
            .map_err(|_| call(name, "the response is not UTF-8 text".into()))
    }
}

fn source_error(reason: String) -> ConnectionError {
    HttpSourceError::Request(reason).into()
}

fn call(request: &str, reason: String) -> ConnectionError {
    ConnectionError::Call {
        request: request.to_owned(),
        reason,
    }
}

/// What went wrong, without the URL `reqwest` puts in its own message.
fn transport_failure(error: &reqwest::Error, limits: &Limits) -> String {
    if error.is_timeout() {
        format!(
            "no answer within the `timeout_secs` limit of {} s",
            limits.timeout_secs
        )
    } else if error.is_connect() {
        "could not connect to the API".into()
    } else {
        "the connection to the API failed".into()
    }
}

/// How long the API asks to wait: seconds, or a date.
fn retry_after(response: &reqwest::Response) -> Option<Duration> {
    let text = response.headers().get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = text.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let at = chrono::DateTime::parse_from_rfc2822(text).ok()?;
    let wait = at.with_timezone(&chrono::Utc) - chrono::Utc::now();
    Some(wait.to_std().unwrap_or_default())
}
