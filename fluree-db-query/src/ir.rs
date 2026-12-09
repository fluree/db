//! Intermediate Representation for query execution
//!
//! This module provides the logical pattern IR that represents query structure.
//! The planner transforms this IR into physical operators.
//!
//! # Design
//!
//! - `Query` is the top-level structure: output spec, WHERE patterns,
//!   grouping, ordering, slicing modifiers, reasoning config, and an
//!   optional post-VALUES clause
//! - `Pattern` enum mirrors the where clause structure, preserving order for filter inlining
//! - The planner chooses physical join operators based on pattern analysis
//!
//! # Module layout
//!
//! - [`query`] — top-level `Query`, `QueryOutput`, `Restriction`,
//!   `ConstructTemplate`: the resolved-and-lowered query that flows through
//!   parse → plan → execute → format
//! - [`grouping`] — `Grouping` (Implicit / Explicit), `Aggregation`, and the
//!   aggregate-spec primitives (`AggregateFn`, `AggregateSpec`)
//! - [`reasoning`] — `ReasoningConfig` and `ReasoningModes`: the rewriter's
//!   inputs (mode flags plus an optional pre-resolved schema bundle)
//! - [`triple`] — `TriplePattern`, `Ref`, `Term`: the s/p/o vocabulary used
//!   by triple patterns (and reused by other pattern variants for s/p
//!   positions)
//! - [`projection`] — projection / hydration specs (`Projection`, `Column`,
//!   `HydrationSpec`, `NestedSelectSpec`, `ForwardItem`, `Root`)
//! - [`path`] — property-path patterns (transitive predicate traversal)
//! - [`adapters`] — scan patterns over non-graph data sources (BM25, vector,
//!   geo, S2, R2RML) adapted to plug into the pattern tree
//! - [`pattern`] — `Pattern` enum and the variants that recursively wrap
//!   `Vec<Pattern>` (Subquery, Service, Graph)
//! - [`expression`] — filter / bind expression AST, comparison and arithmetic
//!   operators, and the built-in function catalog

pub mod adapters;
pub mod expression;
pub mod graph_reads;
pub mod grouping;
pub mod path;
pub mod pattern;
pub mod projection;
pub mod query;
pub mod reasoning;
pub mod result_cache;
pub mod term_components;
pub mod triple;
pub mod walk;

pub use adapters::{
    GeoSearchCenter, GeoSearchPattern, IndexSearchPattern, IndexSearchTarget, R2rmlPattern,
    S2QueryGeom, S2SearchPattern, S2SpatialOp, VectorSearchPattern, VectorSearchTarget,
};
pub use expression::{ArithmeticOp, CompareOp, Expression, Function};
pub use fluree_db_core::value::FlakeValue;
pub use graph_reads::{rename_graphs, rename_pattern_graphs, GraphReads};
pub use grouping::{
    having_as_filter, read_as_unbound, sample_ungrouped_reads, AggregateFn, AggregateSpec,
    Aggregation, Grouping, GroupingError, InputSemantics, ReadStage, SelectExprPlacement,
    SelectExprPlacer, UngroupedRead,
};
pub use path::{
    PathDirection, PathModifier, PathNodeFilter, PathStep, PropertyPathPattern, ShortestPathMode,
    ShortestPathPattern,
};
pub use pattern::{
    GraphName, OrderRole, Pattern, ServiceEndpoint, ServicePattern, SubqueryPattern,
};
pub use projection::{
    Column, ForwardItem, HydrationSpec, NestedModifiers, NestedOrderKey, NestedSelectSpec,
    Projection, Root,
};
pub use query::{
    ConstructTemplate, ListEntryVars, PostValues, Query, QueryOutput, Restriction,
    TemplateReification, UngroupedProjection,
};
pub use reasoning::{ReasoningConfig, ReasoningFreshness, ReasoningModes, RulesFrom};
pub use term_components::{
    lower_reified_link, lower_term_object, lower_term_value, Component, TermComponentsPattern,
};
pub use triple::{Ref, Term, TriplePattern};
