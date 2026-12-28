//! Format-agnostic RDF graph intermediate representation
//!
//! This crate provides canonical types for representing RDF graphs that can be
//! produced by parsers and consumed by formatters, regardless of the serialization
//! format (JSON-LD, Turtle, N-Quads, etc.).
//!
//! # Key Design Principles
//!
//! 1. **Expanded IRIs only** - All IRIs are stored in expanded form. Compaction
//!    is handled by formatters at output time.
//!
//! 2. **Explicit datatypes** - Literals always have an explicit datatype, never
//!    optional. Plain strings use `xsd:string`, language-tagged strings use
//!    `rdf:langString`.
//!
//! 3. **Bag semantics by default** - The `Graph` type uses `Vec<Triple>` to
//!    preserve duplicates. Call `dedupe()` explicitly for set semantics.
//!
//! 4. **Deterministic output** - Call `sort()` before formatting for
//!    deterministic triple ordering (SPO lexicographic).
//!
//! # Example
//!
//! ```
//! use fluree_graph_ir::{Graph, Term, Triple, Datatype};
//!
//! let mut graph = Graph::new();
//!
//! // Add a triple with expanded IRIs
//! graph.add_triple(
//!     Term::iri("http://example.org/alice"),
//!     Term::iri("http://xmlns.com/foaf/0.1/name"),
//!     Term::string("Alice"),
//! );
//!
//! // Sort for deterministic output
//! graph.sort();
//! ```

mod dataset;
pub mod datatype;
mod graph;
pub mod json_canonical;
mod json_number;
mod sink;
pub mod syntax;
mod term;
mod triple;
pub mod xsd_double;

pub use dataset::Dataset;
pub use datatype::Datatype;
pub use graph::{Graph, Reification};
pub use json_canonical::{canonicalize_json, canonicalize_json_value};
pub use json_number::{json_integer, JsonNumber};
pub use sink::{
    CollectionStyle, GraphCollectorSink, GraphSink, OrderedDataset, SinkError, SinkResult,
    StatementPosition, TermId,
};
pub use term::{BlankId, LiteralValue, Term};
pub use triple::Triple;
pub use xsd_double::{
    canonical_xsd_double, canonical_xsd_float, double_from_float_text, float_as_stored_double,
    float_from_double, parse_xsd_double, parse_xsd_float, push_canonical_xsd_double,
    write_canonical_xsd_double, XsdFloat,
};
