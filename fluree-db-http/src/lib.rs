//! Mappings from a JSON API to RDF.
//!
//! A mapping says how to ask an API about a subject and which triples its
//! answer holds. [`ApiMapping::compile`] checks a mapping document and compiles
//! it; from then on [`ApiMapping::render_request`] fills its request from the
//! inputs, and [`ApiMapping::read_response`] turns a response into flat tables
//! that the mapping's [`TriplesMap`]s read, the model R2RML sources use.
//!
//! Nothing here makes a call.
//!
//! - [`json`]: JSON that keeps each number's own text.
//! - [`path`]: the paths that read a response.
//! - [`subject`]: which subjects may be looked up.
//! - [`request`]: the request, and its placeholders filled.
//! - [`response`]: a response as tables, and as triples.

mod compile;
mod context;
mod dates;
pub mod error;
pub mod json;
mod literal;
pub mod path;
pub mod request;
pub mod response;
pub mod subject;
mod template;

pub use compile::{check_together, ApiMapping, Input, InputSource};
pub use error::{Code, HttpSourceError, Result};
pub use fluree_db_r2rml::mapping::TriplesMap;
pub use json::Json;
pub use request::{Method, RenderedRequest, Values};
pub use response::{Skipped, Table};
pub use subject::{Shape, ShapeValue, SubjectRule, Term};

/// The version of the mapping format this crate reads.
pub const FORMAT_VERSION: u32 = 1;

/// The JSON Schema of the mapping format, for editors.
pub const MAPPING_SCHEMA: &str = include_str!("../schema/api-mapping.v1.schema.json");
