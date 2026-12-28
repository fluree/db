//! RDF graph formatters
//!
//! This crate provides formatters that convert a `fluree_graph_ir::Graph` to
//! various output formats:
//!
//! - **JSON-LD**: `{"@context": ..., "@graph": [...]}`
//! - **Turtle**: subject-grouped, prefixed names from a [`PrefixMap`]
//! - **N-Triples**: one triple per line, full IRIs
//!
//! # Example
//!
//! ```
//! use fluree_graph_ir::{Graph, Term};
//! use fluree_graph_format::{JsonLdFormatConfig, ContextPolicy, format_jsonld};
//!
//! let mut graph = Graph::new();
//! graph.add_triple(
//!     Term::iri("http://example.org/alice"),
//!     Term::iri("http://xmlns.com/foaf/0.1/name"),
//!     Term::string("Alice"),
//! );
//! graph.sort();
//!
//! let config = JsonLdFormatConfig::default();
//! let json = format_jsonld(&graph, &config).unwrap();
//!
//! // {"@graph": [{"@id": "http://example.org/alice", ...}]}
//! ```

pub mod canon;
mod collections;
mod jsonld;
mod policy;
mod prefix;
mod rdf_text;
mod rdf_xml;
pub mod xml_escape;

pub use jsonld::{
    format_jsonld, format_jsonld_dataset, format_jsonld_dataset_ordered, JsonLdFormatConfig,
    LiteralAsNode,
};
pub use policy::{BlankNodePolicy, ContextPolicy, TypeHandling};
pub use prefix::PrefixMap;
pub use rdf_text::{
    format_nquads, format_nquads_ordered, format_nquads_statements, format_nt_term,
    format_ntriples, format_trig, format_trig_ordered, format_turtle, InvalidLangTag,
};
pub use rdf_xml::{format_rdf_xml, RdfXmlUnwritable};
