//! RDF/XML reader for Fluree graphs.
//!
//! Reads an RDF/XML document (RDF 1.1 XML Syntax, with the RDF 1.2
//! additions) into a [`GraphSink`](fluree_graph_ir::GraphSink), the same
//! seam the Turtle parser drives, so a document lands exactly as the
//! equivalent Turtle would on every path that takes a sink: transactions,
//! bulk import, and the standalone readers.
//!
//! - `rdf:parseType="Collection"` reaches the sink as indexed list items by
//!   default, as Turtle's `( … )` does ([`CollectionStyle`]).
//! - The internal DTD subset's general entities are expanded (OWL tools
//!   write `rdf:resource="&owl;Thing"`); external entities are never fetched.
//! - Every error names the line and column it was found at.
//!
//! ```
//! use fluree_graph_ir::{Graph, GraphCollectorSink};
//!
//! let doc = r#"<?xml version="1.0"?>
//! <rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
//!          xmlns:ex="http://example.org/">
//!   <ex:Person rdf:about="http://example.org/alice">
//!     <ex:name xml:lang="en">Alice</ex:name>
//!   </ex:Person>
//! </rdf:RDF>"#;
//! let mut sink = GraphCollectorSink::new();
//! fluree_graph_rdfxml::parse(doc, &mut sink).unwrap();
//! assert_eq!(sink.into_graph().len(), 2);
//! ```
//!
//! [`CollectionStyle`]: fluree_graph_ir::CollectionStyle

mod entities;
mod error;
mod namespaces;
mod parser;
mod xml_literal;

pub use error::{RdfXmlError, Result};
pub use parser::{parse, parse_with_options, RdfXmlOptions};
