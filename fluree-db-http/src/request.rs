//! `request`: what a mapping asks the API, and its placeholders filled.

use std::collections::BTreeMap;
use std::fmt;

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

use crate::error::{HttpSourceError, Result};
use crate::json::Json;
use crate::path::Path;
use crate::subject::{members, only, string};
use crate::template::{Part, Template};

/// Everything but RFC 3986's unreserved characters, so a value can never end
/// the path segment or query parameter it is in.
const VALUE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Headers a mapping may not set: those that authenticate belong to the
/// connection, and the rest describe the message itself.
const RESERVED_HEADERS: [&str; 14] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "host",
    "connection",
    "content-length",
    "content-type",
    "expect",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Whether a mapping may not set the header `name`.
pub(crate) fn is_reserved_header(name: &str) -> bool {
    RESERVED_HEADERS.contains(&name.to_ascii_lowercase().as_str())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    Get,
    Post,
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Get => "GET",
            Self::Post => "POST",
        })
    }
}

/// The values of a mapping's inputs, by the name written in its placeholders.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct Values(BTreeMap<String, String>);

/// The names alone: the values are a caller's keys and session.
impl fmt::Debug for Values {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Values {
    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.insert(name.into(), value.into());
    }

    pub fn contains(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    pub fn value(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// Whether it has no value for `name`, or an empty one.
    pub fn is_blank(&self, name: &str) -> bool {
        self.0.get(name).is_none_or(String::is_empty)
    }

    /// Add `others`, which win over a value of the same name.
    pub fn extend(&mut self, others: &Self) {
        let others = others.0.iter().map(|(k, v)| (k.clone(), v.clone()));
        self.0.extend(others);
    }

    pub(crate) fn get(&self, name: &str) -> Result<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| HttpSourceError::Request(format!("no value for the input `{name}`")))
    }
}

/// A request with every placeholder filled, without what the connection adds:
/// the scheme, host and base path, and the credentials.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RenderedRequest {
    pub method: Method,
    /// The path, percent-encoded, with its query.
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<String>,
}

/// The method and the headers' names: the rest holds what [`Values`] leaves out.
impl fmt::Debug for RenderedRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("RenderedRequest")
            .field("method", &self.method)
            .field("headers", &headers)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RequestTemplate {
    pub method: Method,
    /// The path's segments, after its leading `/`.
    segments: Vec<Template>,
    query: Vec<(String, Template)>,
    headers: Vec<(String, Template)>,
    body: Option<Body>,
    /// A `POST` its author allows to be sent again after a failure.
    pub repeatable: bool,
}

/// The method and path, and the query's names and values, as written.
impl fmt::Display for RequestTemplate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ", self.method)?;
        for segment in &self.segments {
            write!(f, "/{segment}")?;
        }
        for (i, (name, value)) in self.query.iter().enumerate() {
            write!(f, "{}{name}={value}", if i == 0 { '?' } else { '&' })?;
        }
        Ok(())
    }
}

/// A JSON body whose strings may hold placeholders.
#[derive(Debug, Clone)]
enum Body {
    Text(Template),
    Array(Vec<Body>),
    Object(Vec<(String, Body)>),
    Constant(Json),
}

/// A template that may read inputs and not the response.
fn asking(json: &Json, at: &str) -> Result<Template> {
    let text = string(json, at)?;
    let template = Template::parse(text).map_err(|reason| HttpSourceError::mapping(at, reason))?;
    if template.reads_response() || Path::is_path(text) {
        return Err(HttpSourceError::mapping(
            at,
            format!("`{text}` reads the response, which the request comes before"),
        ));
    }
    Ok(template)
}

impl RequestTemplate {
    pub fn parse(json: &Json) -> Result<Self> {
        let at = "request";
        let object = members(json, at)?;
        only(
            object,
            &["get", "post", "query", "headers", "body", "repeatable"],
            at,
        )?;
        let (method, path) = match (json.get("get"), json.get("post")) {
            (Some(path), None) => (Method::Get, path),
            (None, Some(path)) => (Method::Post, path),
            _ => {
                return Err(HttpSourceError::mapping(
                    at,
                    "needs a path under `get` or `post`, and only one of them",
                ))
            }
        };
        let path_at = format!("request > {}", method.to_string().to_lowercase());
        let body = json.get("body");
        let repeatable = match json.get("repeatable") {
            None => method == Method::Get,
            Some(Json::Bool(repeatable)) if method == Method::Post => *repeatable,
            Some(_) => {
                return Err(HttpSourceError::mapping(
                    "request > repeatable",
                    "must be true or false, on a `post`",
                ))
            }
        };
        if method == Method::Get && body.is_some() {
            return Err(HttpSourceError::mapping(
                "request > body",
                "a `get` has no body",
            ));
        }
        Ok(Self {
            method,
            segments: segments(path, &path_at)?,
            query: match json.get("query") {
                Some(query) => parse_query(query)?,
                None => Vec::new(),
            },
            headers: match json.get("headers") {
                Some(headers) => parse_headers(headers)?,
                None => Vec::new(),
            },
            body: body
                .map(|body| Body::parse(body, "request > body"))
                .transpose()?,
            repeatable,
        })
    }

    /// Each input the request uses, once, in the order first used.
    pub fn inputs(&self) -> Vec<&str> {
        let mut inputs: Vec<&str> = self
            .segments
            .iter()
            .chain(self.query.iter().map(|(_, t)| t))
            .chain(self.headers.iter().map(|(_, t)| t))
            .flat_map(Template::inputs)
            .collect();
        if let Some(body) = &self.body {
            body.collect_inputs(&mut inputs);
        }
        let mut seen = std::collections::HashSet::new();
        inputs.retain(|name| seen.insert(*name));
        inputs
    }

    pub fn header_names(&self) -> impl Iterator<Item = &str> {
        self.headers.iter().map(|(name, _)| name.as_str())
    }

    /// Why a request with `values` would ask for something other than what they
    /// name: an empty one, as `?id=` can ask for everything, or one that leaves
    /// its place in the path. An input that has no value yet is not judged.
    pub fn misdirected(&self, values: &Values) -> Option<HttpSourceError> {
        let empty = self
            .inputs()
            .into_iter()
            .find(|name| values.get(name).is_ok_and(str::is_empty));
        if let Some(name) = empty {
            return Some(HttpSourceError::Request(format!(
                "the input `{name}` is empty, which would ask for something else"
            )));
        }
        self.segments.iter().find_map(|segment| {
            let text = render_segment(segment, values).ok()?;
            let leaves = segment.as_constant().is_none() && has_dots(&text);
            leaves.then(|| {
                let names: Vec<&str> = segment.inputs().collect();
                HttpSourceError::Request(format!(
                    "`{}` makes the path segment `{text}`, which would ask for something else",
                    names.join("`, `")
                ))
            })
        })
    }

    /// Fill the request. One that is [`Self::misdirected`] is refused: its
    /// answer would be credited to the subject.
    pub fn render(&self, values: &Values) -> Result<RenderedRequest> {
        if let Some(refusal) = self.misdirected(values) {
            return Err(refusal);
        }
        let mut target = String::new();
        for segment in &self.segments {
            target.push('/');
            target.push_str(&render_segment(segment, values)?);
        }
        for (i, (name, value)) in self.query.iter().enumerate() {
            target.push(if i == 0 { '?' } else { '&' });
            target.extend(utf8_percent_encode(name, VALUE));
            target.push('=');
            target.extend(utf8_percent_encode(&fill(value, values)?, VALUE));
        }
        let mut headers = Vec::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let value = fill(value, values)?;
            if !is_header_value(&value) {
                return Err(HttpSourceError::Request(format!(
                    "the value of the header `{name}` has a line break or a character that is \
                     not printable ASCII"
                )));
            }
            headers.push((name.clone(), value));
        }
        Ok(RenderedRequest {
            method: self.method,
            target,
            headers,
            body: match &self.body {
                Some(body) => Some(body.fill(values)?.to_string()),
                None => None,
            },
        })
    }
}

/// The template's text with each input as it is.
pub(crate) fn fill(template: &Template, values: &Values) -> Result<String> {
    fill_with(template, values, String::push_str)
}

fn fill_with(
    template: &Template,
    values: &Values,
    push: impl Fn(&mut String, &str),
) -> Result<String> {
    let mut out = String::new();
    for part in &template.parts {
        match part {
            Part::Text(text) => out.push_str(text),
            Part::Input(name) => push(&mut out, values.get(name)?),
            Part::Value(path) => {
                return Err(HttpSourceError::Request(format!(
                    "`{path}` reads the response"
                )))
            }
        }
    }
    Ok(out)
}

fn render_segment(segment: &Template, values: &Values) -> Result<String> {
    fill_with(segment, values, |out, value| {
        out.extend(utf8_percent_encode(value, VALUE));
    })
}

fn segments(json: &Json, at: &str) -> Result<Vec<Template>> {
    let refuse = |reason: String| Err(HttpSourceError::mapping(at, reason));
    let path = string(json, at)?;
    let Some(rest) = path.strip_prefix('/') else {
        return refuse(format!(
            "`{path}` must start with `/`; the connection gives the host and base path"
        ));
    };
    if path.contains(['?', '#']) {
        return refuse("a query goes under `query`, and a path has no `#`".into());
    }
    let mut segments = Vec::new();
    // Input names hold no `/`, so a segment is a template of its own.
    for (i, text) in rest.split('/').enumerate() {
        let segment = asking(&Json::String(text.to_owned()), at)?;
        for part in &segment.parts {
            if let Part::Text(text) = part {
                if let Some(c) = text.chars().find(|c| !is_path_char(*c)) {
                    return refuse(format!("`{c}` must be percent-encoded in a path"));
                }
                if !are_escapes_whole(text) {
                    return refuse(
                        "a `%` in a path starts an escape, such as `%20`; write `%25` for the \
                         character itself"
                            .into(),
                    );
                }
            }
        }
        let last = i == rest.matches('/').count();
        match segment.as_constant() {
            Some(text) if has_dots(text) => {
                return refuse(format!("`{path}` has a `.` or `..` segment"))
            }
            Some("") if !last => return refuse(format!("`{path}` has an empty segment")),
            _ => segments.push(segment),
        }
    }
    Ok(segments)
}

/// RFC 3986 `pchar`, with the `%` of an encoded one.
fn is_path_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "-._~!$&'()*+,;=:@%".contains(c)
}

/// Whether two hex digits follow each `%`.
fn are_escapes_whole(text: &str) -> bool {
    text.split('%').skip(1).all(|after| {
        let digits = after.as_bytes().get(..2);
        digits.is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    })
}

/// Whether a segment is `.` or `..`, which a URL parser also takes `%2e` for,
/// or holds one between slashes: a gateway may decode `%2F` before it resolves
/// them.
fn has_dots(segment: &str) -> bool {
    let bytes: Vec<u8> = percent_decode_str(segment).collect();
    bytes
        .split(|b| matches!(b, b'/' | b'\\'))
        .any(|part| matches!(part, b"." | b".."))
}

/// Refuse a placeholder in the name of a query parameter or of a body's member:
/// names are sent as they are written.
fn check_name(name: &str, at: &str) -> Result<()> {
    if name.contains(['{', '}']) {
        return Err(HttpSourceError::mapping(
            at,
            "a name is sent as it is written, so it cannot hold a placeholder",
        ));
    }
    Ok(())
}

fn parse_query(json: &Json) -> Result<Vec<(String, Template)>> {
    let mut query = Vec::new();
    for (name, value) in members(json, "request > query")? {
        let at = format!("request > query > {name}");
        check_name(name, &at)?;
        let values = match value {
            Json::Array(values) => values.as_slice(),
            one => std::slice::from_ref(one),
        };
        for value in values {
            query.push((name.clone(), asking(value, &at)?));
        }
    }
    Ok(query)
}

fn parse_headers(json: &Json) -> Result<Vec<(String, Template)>> {
    let mut headers: Vec<(String, Template)> = Vec::new();
    for (name, value) in members(json, "request > headers")? {
        let at = format!("request > headers > {name}");
        let refuse = |reason: &str| Err(HttpSourceError::mapping(&*at, reason));
        let is_token = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
        if !is_token {
            return refuse("is not a header name");
        }
        if is_reserved_header(name) {
            return refuse(
                "is not the mapping's to set: credentials belong to the connection, and the \
                 client writes the headers that describe the message",
            );
        }
        if headers
            .iter()
            .any(|(set, _)| set.eq_ignore_ascii_case(name))
        {
            return refuse("is given twice");
        }
        let value = asking(value, &at)?;
        for part in &value.parts {
            if matches!(part, Part::Text(text) if !is_header_value(text)) {
                return refuse("has a line break or a character that is not printable ASCII");
            }
        }
        headers.push((name.clone(), value));
    }
    Ok(headers)
}

pub(crate) fn is_header_value(text: &str) -> bool {
    text.bytes().all(|b| matches!(b, b'\t' | b' '..=b'~'))
}

impl Body {
    fn parse(json: &Json, at: &str) -> Result<Self> {
        Ok(match json {
            Json::String(_) => Self::Text(asking(json, at)?),
            Json::Array(items) => Self::Array(
                items
                    .iter()
                    .map(|item| Self::parse(item, at))
                    .collect::<Result<_>>()?,
            ),
            Json::Object(members) => Self::Object(
                members
                    .iter()
                    .map(|(name, value)| {
                        let at = format!("{at} > {name}");
                        check_name(name, &at)?;
                        let value = Self::parse(value, &at)?;
                        Ok((name.clone(), value))
                    })
                    .collect::<Result<_>>()?,
            ),
            constant => Self::Constant(constant.clone()),
        })
    }

    fn collect_inputs<'a>(&'a self, inputs: &mut Vec<&'a str>) {
        match self {
            Self::Text(template) => inputs.extend(template.inputs()),
            Self::Array(items) => items.iter().for_each(|b| b.collect_inputs(inputs)),
            Self::Object(members) => members.iter().for_each(|(_, b)| b.collect_inputs(inputs)),
            Self::Constant(_) => {}
        }
    }

    /// The body as JSON. A value goes in as a JSON string, so nothing in it
    /// can change the body's shape.
    fn fill(&self, values: &Values) -> Result<Json> {
        Ok(match self {
            Self::Text(template) => Json::String(fill(template, values)?),
            Self::Array(items) => Json::Array(
                items
                    .iter()
                    .map(|b| b.fill(values))
                    .collect::<Result<_>>()?,
            ),
            Self::Object(members) => Json::Object(
                members
                    .iter()
                    .map(|(name, b)| Ok((name.clone(), b.fill(values)?)))
                    .collect::<Result<_>>()?,
            ),
            Self::Constant(json) => json.clone(),
        })
    }
}
