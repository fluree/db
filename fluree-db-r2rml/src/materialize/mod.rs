//! Term materialization module
//!
//! This module provides functions for generating RDF terms from tabular
//! column values according to R2RML term map specifications.
//!
//! Two APIs are provided:
//!
//! - **HashMap API**: `materialize_subject`, `materialize_object`, `expand_template`
//!   For testing and simple use cases.
//!
//! - **ColumnBatch API**: `materialize_subject_from_batch`, `materialize_object_from_batch`,
//!   `expand_template_from_batch`, `get_join_key_from_batch`
//!   For efficient production use with Iceberg tabular data.

mod graph;
mod term;

// Whole-graph triple enumeration (bulk materialization / twin builder).
pub use graph::{
    canonical_join, dependency_order, emit_batch, emit_row, emit_row_terms, enumerate_by_waves,
    enumerate_from_batches, parent_key_insert, plan, render_term, subject_sort_key,
    MaterializationPlan, MaterializeStats, NTriplesCollector, ParentIndexSet, ParentKeyInsert,
    ParentSubjects, TmEmitContext, TripleObserver,
};

// HashMap-based API (for testing and simple use)
pub use term::{expand_template, materialize_object, materialize_subject, RdfTerm};

// Subject-template reversal (constant IRI → raw column values), for pushing a
// bound-subject predicate down to the Iceberg scan.
pub use term::{reverse_subject_template, TemplateReverser};

// Whether a template's expansion can map two value tuples to one string.
pub use term::template_is_injective;

pub(crate) use term::{TemplatePart, TemplateParts};

// ColumnBatch-based API (for production efficiency)
pub use term::{
    batch_has_column, column_is_orderable, column_sort_key, column_string,
    expand_template_from_batch, fill_join_key_from_batch, get_join_key_from_batch, lexical_column,
    materialize_graph_from_batch, materialize_object_from_batch, materialize_predicate_from_batch,
    materialize_subject_from_batch,
};
