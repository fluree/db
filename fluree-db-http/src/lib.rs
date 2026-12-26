//! Mappings from a JSON API to RDF.
//!
//! A mapping says how to ask an API about a subject and which triples its
//! answer holds. [`ApiMapping::compile`] checks a mapping document and compiles
//! it; from then on [`ApiMapping::render_request`] fills its request from the
//! inputs, and [`ApiMapping::read_response`] turns a response into flat tables
//! that the mapping's [`TriplesMap`]s read, the model R2RML sources use.
//!
//! A source is a connection and its mappings. With the `client` feature, a
//! [`config::ApiGsConfig`] describes the connection and a [`client::ApiClient`]
//! makes its requests; without it nothing here makes a call.
//!
//! - [`json`]: JSON that keeps each number's own text.
//! - [`path`]: the paths that read a response.
//! - [`subject`]: which subjects may be looked up.
//! - [`request`]: the request, and its placeholders filled.
//! - [`response`]: a response as tables, and as triples.
//! - [`lookup`]: what a query needs of a mapping to ask about one subject.

#[cfg(feature = "client")]
pub mod client;
mod compile;
#[cfg(feature = "client")]
pub mod config;
#[cfg(feature = "client")]
mod connection_error;
mod context;
mod dates;
pub mod error;
pub mod json;
mod literal;
pub mod lookup;
pub mod path;
pub mod request;
pub mod response;
pub mod subject;
mod template;

#[cfg(feature = "client")]
pub use client::{Answer, ApiClient};
pub use compile::{check_together, ApiMapping, Input, InputSource};
#[cfg(feature = "client")]
pub use config::{ApiGsConfig, Limits, StoredMapping};
#[cfg(feature = "client")]
pub use connection_error::ConnectionError;
pub use error::{HttpSourceError, Result, Withheld};
pub use fluree_db_r2rml::mapping::{EdgeTo, IriForm, NodeKind, TriplesMap};
pub use json::Json;
pub use lookup::RequestIdentity;
pub use request::{Method, RenderedRequest, Values};
pub use response::{Guard, Skipped, Table};
pub use subject::{Shape, ShapeValue, SubjectRule, Term};

/// The version of the mapping format this crate reads.
pub const FORMAT_VERSION: u32 = 1;

/// The JSON Schema of the mapping format, for editors.
pub const MAPPING_SCHEMA: &str = include_str!("../schema/api-mapping.v1.schema.json");
