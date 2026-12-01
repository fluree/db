//! AST to IR lowering
//!
//! Converts unresolved AST types (with string IRIs) to resolved IR types
//! (with Sids and VarIds) using an IriEncoder.

use super::ast::{
    LiteralValue, UnresolvedAggregateFn, UnresolvedAggregateSpec, UnresolvedColumn,
    UnresolvedConstructTemplate, UnresolvedDatatypeConstraint, UnresolvedExpression,
    UnresolvedForwardItem, UnresolvedHydrationSpec, UnresolvedNestedSelectSpec, UnresolvedOptions,
    UnresolvedPathExpr, UnresolvedPattern, UnresolvedProjection, UnresolvedQuery, UnresolvedRoot,
    UnresolvedSortDirection, UnresolvedSortSpec, UnresolvedTerm, UnresolvedTermObject,
    UnresolvedTermPattern, UnresolvedTriplePattern, UnresolvedValue,
};
use super::encode::{IriEncoder, NoEncoder};
use super::error::{ParseError, Result};
use crate::binding::Binding;
use crate::context::WellKnownDatatypes;
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::ReasoningConfig;
use crate::ir::{AggregateFn, AggregateSpec, InputSemantics};
use crate::ir::{
    Column, ConstructTemplate, ForwardItem, Grouping, HydrationSpec, NestedSelectSpec, Projection,
    Query, QueryOutput, Restriction, Root,
};
use crate::ir::{
    Expression, Function, IndexSearchPattern, IndexSearchTarget, PathModifier, PathStep, Pattern,
    PropertyPathPattern, ShortestPathPattern, SubqueryPattern, VectorSearchPattern,
    VectorSearchTarget,
};
use crate::sort::{SortDirection, SortSpec};
use crate::var_registry::{VarId, VarRegistry};
use crate::vector::DistanceMetric;
use fluree_db_core::DatatypeConstraint;
use fluree_db_core::{FlakeValue, Sid};
#[cfg(test)]
use fluree_graph_json_ld::ParsedContext;
use std::sync::Arc;

/// Select mode determines result shape.
///
/// Derived from the parsed query (select / selectOne / construct / ask).
/// Wildcard (`select: "*"`) is not represented here — it lives entirely in
/// the projection (`UnresolvedProjection::Wildcard`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SelectMode {
    /// Normal select: return array of rows
    #[default]
    Many,

    /// selectOne: return first row or null
    One,

    /// CONSTRUCT: return JSON-LD graph `{"@context": ..., "@graph": [...]}`
    ///
    /// Template patterns are instantiated with bindings to produce RDF triples.
    /// Projection is skipped (all bindings needed for templating).
    Construct,

    /// ASK: return boolean based on whether any solution exists
    ///
    /// No variables are projected. LIMIT 1 is applied internally for efficiency.
    /// Result format: `{"head": {}, "boolean": true|false}`
    Ask,
}

/// Lower an unresolved query to a resolved [`Query`]
///
/// # Arguments
///
/// * `ast` - The unresolved query AST
/// * `encoder` - IRI encoder for converting IRIs to Sids
/// * `vars` - Variable registry (caller provides to enable sharing across subqueries)
/// * `select_mode` - Result shaping mode (Many, One, or Wildcard)
///
/// # Returns
///
/// A resolved `Query` with Sids and VarIds
pub(crate) fn lower_query<E: IriEncoder>(
    ast: UnresolvedQuery,
    encoder: &E,
    vars: &mut VarRegistry,
    select_mode: SelectMode,
) -> Result<Query> {
    let mut pp_counter: u32 = 0;

    // A crawl reads a subject's stored triples, which a list's cells are not.
    if ast.options.rdf_lists
        && ast
            .select
            .columns()
            .iter()
            .any(|c| matches!(c, UnresolvedColumn::Hydration(_)))
    {
        return Err(ParseError::InvalidOption(
            "opts.rdfLists reads lists as RDF cells, which a graph crawl cannot expand; \
             select variables instead"
                .to_string(),
        ));
    }

    // Lower the projection (columns + shape). For `Expr` columns this only
    // registers the alias VarId; the expression itself is desugared below.
    let projection = lower_projection(&ast.select, encoder, vars)?;

    // Lower patterns
    let mut patterns = Vec::new();
    for unresolved_pattern in &ast.patterns {
        let lowered = lower_unresolved_pattern(unresolved_pattern, encoder, vars, &mut pp_counter)?;
        patterns.extend(lowered);
    }

    // Desugar SELECT-clause scalar expressions: WHERE binds before grouping,
    // or per-group binds after it, by the rule SPARQL uses too.
    let (post_binds, select_aliases) = lower_select_computations(
        ast.select.columns(),
        &ast.options,
        encoder,
        vars,
        &mut pp_counter,
        &mut patterns,
    )?;

    // Lower the reasoning config, ordering, and grouping (each is its own axis).
    // Post-aggregation binds collected above ride inside the grouping phase.
    let reasoning = lower_options(&ast.options);
    let mut ordering = lower_ordering(&ast.options, vars);
    let grouping = lower_grouping(
        &ast.options,
        vars,
        post_binds,
        &mut patterns,
        &mut ordering,
        &select_aliases,
    )?;
    let limit = ast.options.limit;
    let offset = ast.options.offset;

    // Build QueryOutput from mode + lowered components. The parser guarantees
    // `selectOne` and `selectDistinct` are mutually exclusive (if-else dispatch
    // on the syntactic key); the IR enforces it structurally via Option<Restriction>.
    let restriction = match select_mode {
        SelectMode::One => Some(Restriction::One),
        SelectMode::Many if ast.options.distinct => Some(Restriction::Distinct),
        _ => None,
    };
    let output = match select_mode {
        // `Reject` by default: the JSON-LD user-query entry (`parse_query`)
        // allows per-group lists; datalog rule bodies, which also lower here,
        // do not.
        SelectMode::Many | SelectMode::One => QueryOutput::Select {
            projection,
            restriction,
            ungrouped: crate::ir::UngroupedProjection::Reject,
        },
        SelectMode::Construct => {
            let mut template = match ast.construct_template {
                Some(ref t) => lower_construct_template(t, encoder, vars)?,
                None => ConstructTemplate::new(Vec::new()),
            };
            if let Some(grouping) = &grouping {
                template.unbind_outside_group_row(grouping, vars);
            }
            QueryOutput::Construct(template)
        }
        SelectMode::Ask => QueryOutput::Ask,
    };

    Ok(Query {
        context: ast.context,
        orig_context: ast.orig_context,
        output,
        patterns,
        grouping,
        ordering,
        // JSON-LD query syntax has no expression-based ORDER BY form.
        order_binds: Vec::new(),
        limit,
        offset,
        reasoning,
        post_values: None,
        include_system_facts: ast.options.include_system_facts,
        union_default_graph: ast.options.union_default_graph,
        cypher_vocab: None,
        unmatched_optional: Default::default(),
        rdf_list_view: ast.options.rdf_lists,
    })
}

fn lower_column<E: IriEncoder>(
    col: &UnresolvedColumn,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<Column> {
    match col {
        UnresolvedColumn::Var(name) => Ok(Column::Var(vars.get_or_insert(name))),
        UnresolvedColumn::Hydration(spec) => {
            Ok(Column::Hydration(lower_hydration(spec, encoder, vars)?))
        }
        UnresolvedColumn::Computation { alias, .. } => {
            // The inner expression desugars to a `Pattern::Bind` (or to
            // `options.post_binds`) inside `lower_query`. The projection
            // itself is just the alias variable.
            Ok(Column::Var(vars.get_or_insert(alias)))
        }
    }
}

fn lower_projection<E: IriEncoder>(
    projection: &UnresolvedProjection,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<Projection> {
    match projection {
        UnresolvedProjection::Wildcard => Ok(Projection::Wildcard),
        UnresolvedProjection::Tuple(cs) => {
            let lowered = cs
                .iter()
                .map(|c| lower_column(c, encoder, vars))
                .collect::<Result<Vec<_>>>()?;
            Ok(Projection::Tuple(lowered))
        }
        UnresolvedProjection::Scalar(c) => Ok(Projection::Scalar(lower_column(c, encoder, vars)?)),
    }
}

/// Lower an unresolved pattern to resolved Pattern(s).
///
/// This converts string IRIs to encoded Sids using the provided encoder.
/// Returns a `Vec<Pattern>` because some patterns (e.g., sequence property paths)
/// expand into multiple triple patterns joined by intermediate variables.
///
/// Also used by fluree-db-transact for lowering WHERE clause patterns.
pub fn lower_unresolved_pattern<E: IriEncoder>(
    pattern: &UnresolvedPattern,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    match pattern {
        UnresolvedPattern::Triple(tp) => {
            let lowered = lower_triple_pattern(tp, encoder, vars)?;
            Ok(vec![Pattern::Triple(lowered)])
        }
        UnresolvedPattern::Filter(expr) => {
            let lowered = lower_filter_expr_with_encoder(expr, vars, encoder, pp_counter)?;
            Ok(vec![Pattern::Filter(lowered)])
        }
        UnresolvedPattern::Optional(inner) => {
            let lowered = lower_unresolved_patterns(inner, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::Optional(lowered)])
        }
        UnresolvedPattern::Union(branches) => {
            let lowered_branches: Result<Vec<Vec<Pattern>>> = branches
                .iter()
                .map(|branch| lower_unresolved_patterns(branch, encoder, vars, pp_counter))
                .collect();
            Ok(vec![Pattern::Union(lowered_branches?)])
        }
        UnresolvedPattern::Bind { var, expr } => {
            let var_id = vars.get_or_insert(var);
            let lowered_expr = lower_filter_expr_with_encoder(expr, vars, encoder, pp_counter)?;
            Ok(vec![Pattern::Bind {
                var: var_id,
                expr: lowered_expr,
            }])
        }
        UnresolvedPattern::Unwind { var, expr } => {
            let var_id = vars.get_or_insert(var);
            let lowered_expr = lower_filter_expr_with_encoder(expr, vars, encoder, pp_counter)?;
            Ok(vec![Pattern::Unwind {
                var: var_id,
                list: lowered_expr,
            }])
        }
        UnresolvedPattern::ShortestPath {
            start,
            end,
            predicate,
            direction,
            mode,
            path_var,
            min_hops,
            max_hops,
        } => {
            let start_ref = lower_ref_term(start, encoder, vars)?;
            let end_ref = lower_ref_term(end, encoder, vars)?;
            let path_var_id = vars.get_or_insert(path_var);
            match encoder.encode_iri(predicate) {
                Some(predicate) => Ok(vec![Pattern::ShortestPath(ShortestPathPattern {
                    start: start_ref,
                    end: end_ref,
                    predicate: Some(predicate),
                    direction: *direction,
                    mode: *mode,
                    path_var: path_var_id,
                    min_hops: *min_hops,
                    max_hops: *max_hops,
                    // JSON-LD/FQL has no `relationships()`; never build edges.
                    needs_relationships: false,
                    node_filter: None,
                })]),
                // Predicate IRI not in the dictionary → no edges of that type
                // exist → the search yields no rows.
                None => {
                    let mut bound = Vec::new();
                    for r in [&start_ref, &end_ref] {
                        if let Ref::Var(v) = r {
                            if !bound.contains(v) {
                                bound.push(*v);
                            }
                        }
                    }
                    bound.push(path_var_id);
                    Ok(vec![Pattern::Values {
                        vars: bound,
                        rows: Vec::new(),
                    }])
                }
            }
        }
        UnresolvedPattern::Values { vars: v, rows } => {
            let var_ids: Vec<VarId> = v.iter().map(|name| vars.get_or_insert(name)).collect();
            let rows: Result<Vec<Vec<Binding>>> = rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|cell| lower_values_cell(cell, encoder))
                        .collect::<Result<Vec<_>>>()
                })
                .collect();
            Ok(vec![Pattern::Values {
                vars: var_ids,
                rows: rows?,
            }])
        }
        UnresolvedPattern::Minus(inner) => {
            let lowered = lower_unresolved_patterns(inner, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::Minus(lowered)])
        }
        UnresolvedPattern::Exists(inner) => {
            let lowered = lower_unresolved_patterns(inner, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::Exists(lowered)])
        }
        UnresolvedPattern::NotExists(inner) => {
            let lowered = lower_unresolved_patterns(inner, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::NotExists(lowered)])
        }
        UnresolvedPattern::Path {
            subject,
            path,
            object,
        } => lower_path_to_patterns(subject, path, object, encoder, vars, pp_counter),
        UnresolvedPattern::Subquery(subquery) => {
            let lowered = lower_subquery(subquery, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::Subquery(lowered)])
        }
        UnresolvedPattern::IndexSearch(isp) => {
            // Lower index search (BM25 / graph source search) pattern.
            let graph_source_id = isp.graph_source_id.as_ref().to_string();

            let target = match &isp.target {
                super::ast::UnresolvedIndexSearchTarget::Const(s) => {
                    IndexSearchTarget::Const(s.as_ref().to_string())
                }
                super::ast::UnresolvedIndexSearchTarget::Var(v) => {
                    IndexSearchTarget::Var(vars.get_or_insert(v))
                }
            };

            let id_var = vars.get_or_insert(&isp.id_var);
            let mut pat = IndexSearchPattern::new(graph_source_id, target, id_var);

            pat.limit = isp.limit;
            pat.score_var = isp.score_var.as_ref().map(|v| vars.get_or_insert(v));
            pat.ledger_var = isp.ledger_var.as_ref().map(|v| vars.get_or_insert(v));
            pat.sync = isp.sync;
            pat.timeout = isp.timeout;

            Ok(vec![Pattern::IndexSearch(pat)])
        }
        UnresolvedPattern::VectorSearch(vsp) => {
            // Lower vector search (similarity search) pattern.
            let graph_source_id = vsp.graph_source_id.as_ref().to_string();

            let target = match &vsp.target {
                super::ast::UnresolvedVectorSearchTarget::Const(v) => {
                    VectorSearchTarget::Const(v.clone())
                }
                super::ast::UnresolvedVectorSearchTarget::Var(v) => {
                    VectorSearchTarget::Var(vars.get_or_insert(v))
                }
            };

            let metric = DistanceMetric::parse(&vsp.metric).unwrap_or(DistanceMetric::Cosine);

            let id_var = vars.get_or_insert(&vsp.id_var);
            let mut pat =
                VectorSearchPattern::new(graph_source_id, target, id_var).with_metric(metric);

            if let Some(limit) = vsp.limit {
                pat = pat.with_limit(limit);
            }
            if let Some(sv) = &vsp.score_var {
                pat = pat.with_score_var(vars.get_or_insert(sv));
            }
            if let Some(lv) = &vsp.ledger_var {
                pat = pat.with_ledger_var(vars.get_or_insert(lv));
            }
            if vsp.sync {
                pat = pat.with_sync(true);
            }
            if let Some(t) = vsp.timeout {
                pat = pat.with_timeout(t);
            }

            Ok(vec![Pattern::VectorSearch(pat)])
        }
        UnresolvedPattern::Graph { name, patterns } => {
            // Lower GRAPH pattern - scope inner patterns to a named graph
            use crate::ir::GraphName;
            use std::sync::Arc;

            let ir_name = if name.starts_with('?') {
                // Variable graph name
                let var_id = vars.get_or_insert(name);
                GraphName::Var(var_id)
            } else {
                // Concrete graph IRI (kept as string, not encoded)
                GraphName::Iri(Arc::from(name.as_ref()))
            };

            let lowered_patterns = lower_unresolved_patterns(patterns, encoder, vars, pp_counter)?;

            Ok(vec![Pattern::Graph {
                name: ir_name,
                patterns: lowered_patterns,
            }])
        }
        UnresolvedPattern::EdgeAnnotation {
            edge,
            annotation,
            body,
        } => {
            let lowered_edge = lower_triple_pattern(edge, encoder, vars)?;
            let lowered_annotation = lower_ref_term(annotation, encoder, vars)?;
            let lowered_body = lower_unresolved_patterns(body, encoder, vars, pp_counter)?;
            Ok(vec![Pattern::EdgeAnnotation {
                edge: lowered_edge,
                annotation: lowered_annotation,
                body: lowered_body,
                term: crate::ir::term_components::fresh_term_var(vars),
            }])
        }
        UnresolvedPattern::AnnotationTarget {
            annotation,
            edge,
            body,
        } => {
            let lowered_annotation = lower_ref_term(annotation, encoder, vars)?;
            let mut out = Vec::new();
            let lowered_edge = lower_term_pattern(edge, encoder, vars, &mut out)?;
            crate::ir::lower_reified_link(
                lowered_annotation,
                lowered_edge,
                encoder,
                vars,
                &mut out,
            );
            out.extend(lower_unresolved_patterns(body, encoder, vars, pp_counter)?);
            Ok(out)
        }
        UnresolvedPattern::TripleTermValue {
            subject,
            predicate,
            term,
        } => {
            let subject = lower_ref_term(subject, encoder, vars)?;
            let predicate = lower_ref_term(predicate, encoder, vars)?;
            let mut out = Vec::new();
            let term = lower_term_pattern(term, encoder, vars, &mut out)?;
            crate::ir::lower_term_value(subject, predicate, term, encoder, vars, &mut out);
            Ok(out)
        }
    }
}

/// Lower a slice of unresolved patterns to a flat `Vec<Pattern>`.
///
/// Handles the flattening needed when individual patterns may expand into
/// multiple resolved patterns (e.g., sequence property paths).
pub fn lower_unresolved_patterns<E: IriEncoder>(
    patterns: &[UnresolvedPattern],
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    let mut result = Vec::new();
    for p in patterns {
        result.extend(lower_unresolved_pattern(p, encoder, vars, pp_counter)?);
    }
    Ok(result)
}

fn lower_values_cell<E: IriEncoder>(cell: &UnresolvedValue, encoder: &E) -> Result<Binding> {
    let dts = WellKnownDatatypes::new();
    match cell {
        UnresolvedValue::Unbound => Ok(Binding::Unbound),
        UnresolvedValue::PreBound(binding) => Ok(binding.clone()),
        UnresolvedValue::Iri(iri) => {
            let sid = encoder
                .encode_iri(iri)
                .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?;
            Ok(Binding::sid(sid))
        }
        UnresolvedValue::TripleTerm {
            subject,
            predicate,
            object,
        } => {
            let encode = |iri: &str| {
                encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))
            };
            let (o, dt, lang) = match lower_values_cell(object, encoder)? {
                Binding::Sid { sid, .. } => (
                    FlakeValue::Ref(sid),
                    fluree_db_core::edge::id_datatype_sid(),
                    None,
                ),
                Binding::Lit { val, dtc, .. } => {
                    let lang = dtc.lang_tag().map(str::to_string);
                    (val, dtc.datatype().clone(), lang)
                }
                _ => {
                    return Err(ParseError::InvalidWhere(
                        "a triple term's object in values must be a constant".to_string(),
                    ))
                }
            };
            Ok(Binding::lit(
                FlakeValue::TripleTerm(Box::new(fluree_db_core::TripleTermValue {
                    s: encode(subject)?,
                    p: encode(predicate)?,
                    o,
                    dt,
                    lang,
                })),
                fluree_db_core::triple_term_datatype_sid().clone(),
            ))
        }
        UnresolvedValue::Literal { value, dtc } => {
            // Build initial FlakeValue from the literal
            let initial_fv = match value {
                LiteralValue::String(s) => FlakeValue::String(s.as_ref().to_string()),
                LiteralValue::Long(i) => FlakeValue::Long(*i),
                LiteralValue::Double(f) => FlakeValue::double(*f),
                LiteralValue::Decimal(d) => FlakeValue::decimal((**d).clone()),
                LiteralValue::BigInt(n) => FlakeValue::BigInt(n.clone()),
                LiteralValue::Boolean(b) => FlakeValue::Boolean(*b),
                LiteralValue::Vector(v) => FlakeValue::Vector(v.as_slice().into()),
            };

            match dtc {
                Some(UnresolvedDatatypeConstraint::LangTag(lang)) => {
                    // rdf:langString requires a string lexical form
                    if !matches!(initial_fv, FlakeValue::String(_)) {
                        return Err(ParseError::InvalidWhere(
                            "Language-tagged VALUES literals must be strings".to_string(),
                        ));
                    }
                    Ok(Binding::lit_lang(initial_fv, lang.as_ref()))
                }
                Some(UnresolvedDatatypeConstraint::Explicit(dt_iri)) => {
                    let sid = encoder
                        .encode_iri(dt_iri)
                        .ok_or_else(|| ParseError::UnknownNamespace(dt_iri.to_string()))?;
                    let coerced = coerce_value_by_datatype(initial_fv, dt_iri)?;
                    Ok(Binding::lit(coerced, sid))
                }
                None => {
                    let sid = match value {
                        LiteralValue::String(_) => dts.xsd_string,
                        // RDF 1.1: a bare integer is xsd:integer, matching
                        // storage and arithmetic tagging (#1319).
                        LiteralValue::Long(_) => dts.xsd_integer,
                        LiteralValue::Double(_) => dts.xsd_double,
                        LiteralValue::Decimal(_) => dts.xsd_decimal,
                        LiteralValue::BigInt(_) => dts.xsd_integer,
                        LiteralValue::Boolean(_) => dts.xsd_boolean,
                        LiteralValue::Vector(_) => dts.fluree_vector,
                    };
                    Ok(Binding::lit(initial_fv, sid))
                }
            }
        }
    }
}

// XSD datatype IRIs for typed literal coercion are imported from fluree_vocab::xsd

/// Coerce a FlakeValue based on its datatype IRI.
///
/// This handles typed literals like `{"@value": "3", "@type": "xsd:integer"}` where
/// the string "3" needs to be coerced to Long(3).
///
/// Policy:
/// - String @value + xsd:integer/long/int/short/byte → Long (or BigInt if > i64)
/// - String @value + xsd:decimal → BigDecimal
/// - String @value + xsd:double/float → Double
/// - String @value + xsd:dateTime/date/time → DateTime/Date/Time
/// - JSON number @value + xsd:string → ERROR (incompatible)
/// - JSON boolean @value + xsd:string → ERROR (incompatible)
///
/// Coerce a FlakeValue to match the target datatype.
///
/// This is a thin wrapper around `fluree_db_core::coerce::coerce_value` that
/// maps the core `CoercionError` to query `ParseError::TypeCoercion`.
///
/// # Arguments
/// * `value` - The value to coerce
/// * `datatype_iri` - Fully expanded datatype IRI (e.g., `http://www.w3.org/2001/XMLSchema#integer`)
///
/// # Contract
/// The caller is responsible for ensuring the datatype IRI is fully expanded.
/// Prefix expansion should happen at the JSON-LD parsing boundary, not here.
/// Use constants from `fluree_vocab::xsd` for common datatypes.
///
/// # Returns
/// * `Ok(FlakeValue)` - The coerced value
/// * `Err(ParseError::TypeCoercion)` - If coercion fails
pub fn coerce_value_by_datatype(value: FlakeValue, datatype_iri: &str) -> Result<FlakeValue> {
    fluree_db_core::coerce::coerce_value(value, datatype_iri)
        .map_err(|e| ParseError::TypeCoercion(e.message))
}

/// Lower an unresolved triple pattern to a resolved TriplePattern
/// A triple term's triple; a nested term object lowers to a term variable
/// (or a composed constant) whose patterns go into `out`.
fn lower_term_pattern<E: IriEncoder>(
    tp: &UnresolvedTermPattern,
    encoder: &E,
    vars: &mut VarRegistry,
    out: &mut Vec<Pattern>,
) -> Result<TriplePattern> {
    match &tp.o {
        UnresolvedTermObject::Value { o, dtc } => lower_triple_pattern(
            &UnresolvedTriplePattern {
                s: tp.s.clone(),
                p: tp.p.clone(),
                o: o.clone(),
                dtc: dtc.clone(),
            },
            encoder,
            vars,
        ),
        UnresolvedTermObject::Term(inner) => {
            let inner = lower_term_pattern(inner, encoder, vars, out)?;
            let (o, dtc) = crate::ir::lower_term_object(inner, encoder, vars, out);
            Ok(TriplePattern {
                s: lower_ref_term(&tp.s, encoder, vars)?,
                p: lower_ref_term(&tp.p, encoder, vars)?,
                o,
                dtc,
            })
        }
    }
}

fn lower_triple_pattern<E: IriEncoder>(
    pattern: &UnresolvedTriplePattern,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<TriplePattern> {
    let s = lower_ref_term(&pattern.s, encoder, vars)?;
    let p = lower_ref_term(&pattern.p, encoder, vars)?;
    let mut o = lower_term(&pattern.o, encoder, vars)?;

    // Lower constraint (datatype or language tag)
    let dtc = match &pattern.dtc {
        Some(UnresolvedDatatypeConstraint::Explicit(dt_iri)) => {
            let dt_sid = encoder
                .encode_iri(dt_iri)
                .ok_or_else(|| ParseError::UnknownNamespace(dt_iri.to_string()))?;

            // Coerce literal values based on datatype
            if let Term::Value(ref value) = o {
                let coerced = coerce_value_by_datatype(value.clone(), dt_iri)?;
                o = Term::Value(coerced);
            }

            Some(DatatypeConstraint::Explicit(dt_sid))
        }
        Some(UnresolvedDatatypeConstraint::LangTag(tag)) => {
            // BCP 47 tags compare case-insensitively; match the stored
            // (lowercase) form.
            Some(DatatypeConstraint::LangTag(
                match fluree_db_core::normalize_lang_tag(tag) {
                    std::borrow::Cow::Borrowed(_) => tag.clone(),
                    std::borrow::Cow::Owned(s) => Arc::from(s),
                },
            ))
        }
        None => None,
    };

    Ok(TriplePattern { s, p, o, dtc })
}

/// Lower a property path pattern (from `@path` alias) to resolved Pattern(s).
///
/// Different path expressions compile to different pattern types:
/// - `p+` / `p*` → `Pattern::PropertyPath` (existing transitive operator)
/// - `^p` → `Pattern::Triple` with subject/object swapped
/// - `a|b|...` → `Pattern::Union` of triple branches (bag semantics)
/// - `a/b/c` → chain of `Pattern::Triple` joined by `?__pp{n}` variables
/// - `^p` inside `|` and `/` steps is supported
///
/// Validates subject/object are not literals.
fn lower_path_to_patterns<E: IriEncoder>(
    subject: &UnresolvedTerm,
    path: &UnresolvedPathExpr,
    object: &UnresolvedTerm,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    let s = lower_ref_term(subject, encoder, vars)?;
    let o = lower_ref_term(object, encoder, vars)?;

    // Rewrite complex inverses (^(a/b), ^(a|b), ^(^x)) before dispatching.
    let rewritten;
    let effective_path = if let Some(r) = rewrite_inverse_of_complex(path) {
        rewritten = r;
        &rewritten
    } else {
        path
    };

    match effective_path {
        // Transitive: `p+` / `p*`, plus alternation-transitive `(a|b…)+` / `(a|b…)*`
        // whose closure follows an edge of any listed predicate per hop.
        UnresolvedPathExpr::OneOrMore(_)
        | UnresolvedPathExpr::ZeroOrMore(_)
        | UnresolvedPathExpr::ZeroOrOne(_) => {
            // Collapse directly-nested modifiers (`((p)*)*`, `(p+)?`, …) to one
            // modifier over the innermost path. See `collapse_path_modifiers`.
            let ((zero, unbounded), innermost) = collapse_path_modifiers(effective_path);
            let modifier = match (unbounded, zero) {
                (true, true) => PathModifier::ZeroOrMore,
                (true, false) => PathModifier::OneOrMore,
                (false, _) => PathModifier::ZeroOrOne,
            };

            // `(^X)+ ≡ ^(X+)`: peel inverse wrappers around the repeated unit,
            // swapping endpoints each time, then traverse the core forward. This
            // reduces `(^p)+`, `(^(a|b))+`, and `(^(a/b))+` to forward paths.
            let mut swapped = false;
            let mut core = innermost;
            while let UnresolvedPathExpr::Inverse(inner) = core {
                swapped = !swapped;
                core = inner.as_ref();
            }
            let (pp_subject, pp_object) = if swapped { (o, s) } else { (s, o) };

            // Composite (sequence) inner — `(p1/p2/…)+` — each hop follows the
            // whole sub-path.
            if let UnresolvedPathExpr::Sequence(steps) = core {
                let composite = extract_composite_path_steps(steps, encoder)?;
                return Ok(vec![Pattern::PropertyPath(
                    PropertyPathPattern::new_composite(pp_subject, composite, modifier, pp_object),
                )]);
            }

            let iris = extract_transitive_predicate_iris(core)?;
            let mut predicates = Vec::with_capacity(iris.len());
            for iri in iris {
                predicates.push(
                    encoder
                        .encode_iri(iri)
                        .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?,
                );
            }
            Ok(vec![Pattern::PropertyPath(
                PropertyPathPattern::new_alternatives(pp_subject, predicates, modifier, pp_object),
            )])
        }

        // Inverse: ^path
        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
            // Inverse-transitive: ^p+ or ^p* or ^p? → PropertyPathPattern with swapped s/o
            UnresolvedPathExpr::OneOrMore(tp_inner)
            | UnresolvedPathExpr::ZeroOrMore(tp_inner)
            | UnresolvedPathExpr::ZeroOrOne(tp_inner) => {
                let iri = expect_simple_iri(tp_inner)?;
                let modifier = match inner.as_ref() {
                    UnresolvedPathExpr::OneOrMore(_) => PathModifier::OneOrMore,
                    UnresolvedPathExpr::ZeroOrOne(_) => PathModifier::ZeroOrOne,
                    _ => PathModifier::ZeroOrMore,
                };
                let predicate = encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?;
                // Swap subject/object for inverse traversal
                Ok(vec![Pattern::PropertyPath(PropertyPathPattern::new(
                    o, predicate, modifier, s,
                ))])
            }
            // Simple inverse: ^p → Triple with s/o swapped
            _ => {
                let iri = expect_simple_iri(inner)?;
                Ok(vec![Pattern::Triple(TriplePattern::new(
                    o,
                    Ref::Iri(iri.clone()),
                    s.into(),
                ))])
            }
        },

        // Alternative: compile to Union of triple branches (bag semantics)
        UnresolvedPathExpr::Alternative(alts) => {
            let branches: Vec<Vec<Pattern>> = alts
                .iter()
                .map(|alt| lower_alternative_branch(alt, &s, &o, encoder, vars, pp_counter))
                .collect::<Result<_>>()?;
            Ok(vec![Pattern::Union(branches)])
        }

        // Sequence: compile to chain of triple patterns with join variables
        UnresolvedPathExpr::Sequence(steps) => {
            let mut chain = lower_sequence_chain(&s, steps, &o, encoder, vars, pp_counter)?;
            if is_list_member_walk(steps) {
                crate::list_view::mark_list_walk(&mut chain);
            }
            Ok(chain)
        }

        // Unsupported operators
        UnresolvedPathExpr::Iri(_) => Err(ParseError::InvalidWhere(
            "@path with plain IRI (no modifier) is not a valid property path; \
             use a regular predicate or add + or *"
                .to_string(),
        )),
    }
}

/// Whether `steps` are `p/rdf:rest*/rdf:first`, for a `p` other than
/// `rdf:first` and `rdf:rest`: the walk from an owner to its lists' members.
fn is_list_member_walk(steps: &[UnresolvedPathExpr]) -> bool {
    use fluree_vocab::rdf::{FIRST, REST};
    match steps {
        [UnresolvedPathExpr::Iri(owner), UnresolvedPathExpr::ZeroOrMore(rest), UnresolvedPathExpr::Iri(first)] => {
            matches!(rest.as_ref(), UnresolvedPathExpr::Iri(rest) if &**rest == REST)
                && &**first == FIRST
                && &**owner != FIRST
                && &**owner != REST
        }
        _ => false,
    }
}

/// Recursively rewrite `Inverse(Sequence/Alternative)` so that `Inverse` only
/// appears directly around leaf IRIs. Also cancels double-inverse (`^(^x)` → `x`).
///
/// Rewrite rules (applied recursively):
///   `^(^x)`    → `normalize(x)` — double-inverse cancellation
///   `^(a/b/c)` → `(^c)/(^b)/(^a)` — reverse sequence, invert each step
///   `^(a|b|c)` → `(^a)|(^b)|(^c)` — distribute inverse into each branch
///
/// Returns `Some(rewritten)` if the input was a complex inverse that was
/// transformed, `None` if no rewrite was needed (simple/transitive inverse).
/// Collapse a chain of directly-nested transitive/optional modifiers into a
/// single modifier over the innermost path, returning `((allows_zero,
/// unbounded), innermost)`. Mirrors the SPARQL-side collapse: the chain allows a
/// zero-length match if ANY layer is `*`/`?`, and is unbounded if ANY layer is
/// `+`/`*`. So `(p*)*`→`*`, `(p+)?`→`*`, `(p?)?`→`?`.
fn collapse_path_modifiers(path: &UnresolvedPathExpr) -> ((bool, bool), &UnresolvedPathExpr) {
    let mut cur = path;
    let (mut zero, mut unbounded) = (false, false);
    loop {
        let (layer_zero, layer_unbounded, inner) = match cur {
            UnresolvedPathExpr::OneOrMore(inner) => (false, true, inner),
            UnresolvedPathExpr::ZeroOrMore(inner) => (true, true, inner),
            UnresolvedPathExpr::ZeroOrOne(inner) => (true, false, inner),
            _ => break,
        };
        zero |= layer_zero;
        unbounded |= layer_unbounded;
        cur = inner;
    }
    ((zero, unbounded), cur)
}

fn rewrite_inverse_of_complex(path: &UnresolvedPathExpr) -> Option<UnresolvedPathExpr> {
    match path {
        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
            // Double inverse: ^(^x) → x (then normalize in case x is also complex)
            UnresolvedPathExpr::Inverse(inner_inner) => {
                let cancelled = inner_inner.as_ref().clone();
                Some(rewrite_inverse_of_complex(&cancelled).unwrap_or(cancelled))
            }
            // ^(a/b/c) → (^c)/(^b)/(^a)
            UnresolvedPathExpr::Sequence(steps) => Some(UnresolvedPathExpr::Sequence(
                steps
                    .iter()
                    .rev()
                    .map(|step| {
                        let inv = UnresolvedPathExpr::Inverse(Box::new(step.clone()));
                        rewrite_inverse_of_complex(&inv).unwrap_or(inv)
                    })
                    .collect(),
            )),
            // ^(a|b|c) → (^a)|(^b)|(^c)
            UnresolvedPathExpr::Alternative(branches) => Some(UnresolvedPathExpr::Alternative(
                branches
                    .iter()
                    .map(|branch| {
                        let inv = UnresolvedPathExpr::Inverse(Box::new(branch.clone()));
                        rewrite_inverse_of_complex(&inv).unwrap_or(inv)
                    })
                    .collect(),
            )),
            // Simple inverse (^p), transitive (^p+, ^p*), etc. — existing handling
            _ => None,
        },
        _ => None,
    }
}

/// Maximum number of expanded chains when distributing alternatives in a
/// sequence path. Prevents combinatorial explosion from expressions like
/// `(a|b)/(c|d)/(e|f)/...`.
const MAX_SEQUENCE_EXPANSION: usize = 64;

/// Lower a sequence (/) property path into a chain of triple patterns.
///
/// Each step produces a triple pattern, with adjacent steps joined by generated
/// intermediate variables (`?__pp0`, `?__pp1`, ...).
///
/// Example: `Sequence([a, b, c])` with subject `?s` and object `?o`:
/// ```text
///   Triple(?s,     a, ?__pp0)
///   Triple(?__pp0, b, ?__pp1)
///   Triple(?__pp1, c, ?o)
/// ```
///
/// Steps can be forward (`Iri(p)`) or inverse (`Inverse(Iri(p))`).
/// Alternative steps (`(a|b)`) are distributed into a `Union` of simple chains.
/// All other step types are rejected with a clear error.
fn lower_sequence_chain<E: IriEncoder>(
    s: &Ref,
    steps: &[UnresolvedPathExpr],
    o: &Ref,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    debug_assert!(
        !steps.is_empty(),
        "BUG: parser produced empty Sequence — this should never happen"
    );

    // Degenerate single-step sequence (parser should collapse, but guard)
    if steps.len() == 1 {
        return lower_sequence_step(&steps[0], s, o, encoder);
    }

    // Build step choices: each step → vec of simple alternatives.
    // Non-alternative steps → single-element vec. Alternative steps → branches.
    let mut step_choices: Vec<Vec<&UnresolvedPathExpr>> = Vec::with_capacity(steps.len());
    let mut has_alt = false;

    for step in steps {
        match step {
            UnresolvedPathExpr::Alternative(branches) => {
                has_alt = true;
                for branch in branches {
                    validate_simple_step(branch)?;
                }
                step_choices.push(branches.iter().collect());
            }
            _ => {
                step_choices.push(vec![step]);
            }
        }
    }

    if has_alt {
        return lower_distributed_sequence(s, &step_choices, o, encoder, vars, pp_counter);
    }

    // Fast path: no alternatives — generate simple chain
    let mut patterns = Vec::with_capacity(steps.len());
    let mut prev = s.clone();

    for (i, step) in steps.iter().enumerate() {
        let is_last = i == steps.len() - 1;
        let next = if is_last {
            o.clone()
        } else {
            let var_name = format!("?__pp{}", *pp_counter);
            *pp_counter += 1;
            Ref::Var(vars.get_or_insert(&var_name))
        };

        let pat = lower_sequence_step_pattern(step, &prev, &next, encoder)?;
        patterns.push(pat);

        prev = next;
    }

    Ok(patterns)
}

/// Validate that a step inside an Alternative (within a sequence) is a "simple"
/// step: `Iri(p)`, `Inverse(Iri(p))`, transitive `p+`/`p*` on a simple predicate,
/// or inverse of a transitive simple predicate.
fn validate_simple_step(step: &UnresolvedPathExpr) -> Result<()> {
    match step {
        UnresolvedPathExpr::Iri(_) => Ok(()),
        UnresolvedPathExpr::OneOrMore(inner) | UnresolvedPathExpr::ZeroOrMore(inner) => {
            match inner.as_ref() {
                UnresolvedPathExpr::Iri(_) => Ok(()),
                other => Err(ParseError::InvalidWhere(format!(
                    "Transitive steps within a sequence must apply +/* to a simple predicate; got {}",
                    path_expr_name(other),
                ))),
            }
        }
        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
            UnresolvedPathExpr::Iri(_) => Ok(()),
            UnresolvedPathExpr::OneOrMore(tp_inner) | UnresolvedPathExpr::ZeroOrMore(tp_inner) => {
                match tp_inner.as_ref() {
                    UnresolvedPathExpr::Iri(_) => Ok(()),
                    other => Err(ParseError::InvalidWhere(format!(
                        "Transitive inverse steps within a sequence must apply +/* to a simple predicate; got inverse of {}",
                        path_expr_name(other),
                    ))),
                }
            }
            other => Err(ParseError::InvalidWhere(format!(
                "Alternative steps within a sequence must be simple predicates or \
                 inverse simple predicates (^ex:p); got inverse of {}",
                path_expr_name(other),
            ))),
        },
        other => Err(ParseError::InvalidWhere(format!(
            "Alternative steps within a sequence must be simple predicates or \
             inverse simple predicates (^ex:p); got {}",
            path_expr_name(other),
        ))),
    }
}

/// Compute the Cartesian product of step choices.
///
/// Given `[[a, b], [c], [d, e]]`, produces:
/// `[[a, c, d], [a, c, e], [b, c, d], [b, c, e]]`
fn cartesian_product<'a>(
    step_choices: &'a [Vec<&'a UnresolvedPathExpr>],
) -> Vec<Vec<&'a UnresolvedPathExpr>> {
    let mut result: Vec<Vec<&UnresolvedPathExpr>> = vec![vec![]];
    for choices in step_choices {
        let mut new_result = Vec::new();
        for existing in &result {
            for choice in choices {
                let mut combo = existing.clone();
                combo.push(choice);
                new_result.push(combo);
            }
        }
        result = new_result;
    }
    result
}

/// Lower a distributed sequence (containing alternative steps) into a Union.
///
/// Expands the Cartesian product of step choices into individual simple chains,
/// each becoming a branch of a `Pattern::Union`.
fn lower_distributed_sequence<E: IriEncoder>(
    s: &Ref,
    step_choices: &[Vec<&UnresolvedPathExpr>],
    o: &Ref,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    let combos = cartesian_product(step_choices);
    let n = combos.len();
    if n > MAX_SEQUENCE_EXPANSION {
        return Err(ParseError::InvalidWhere(format!(
            "Property path sequence expands to {n} chains (limit {MAX_SEQUENCE_EXPANSION})",
        )));
    }

    let branches: Vec<Vec<Pattern>> = combos
        .into_iter()
        .map(|combo| lower_simple_sequence_chain(s, &combo, o, encoder, vars, pp_counter))
        .collect::<Result<_>>()?;

    Ok(vec![Pattern::Union(branches)])
}

/// Lower a simple sequence chain (no alternative steps) to a list of triple patterns.
///
/// Each step must be `Iri(p)` or `Inverse(Iri(p))`. Adjacent steps are joined
/// by generated intermediate variables (`?__pp{n}`).
fn lower_simple_sequence_chain<E: IriEncoder>(
    s: &Ref,
    steps: &[&UnresolvedPathExpr],
    o: &Ref,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    let mut patterns = Vec::with_capacity(steps.len());
    let mut prev = s.clone();

    for (i, step) in steps.iter().enumerate() {
        let is_last = i == steps.len() - 1;
        let next = if is_last {
            o.clone()
        } else {
            let var_name = format!("?__pp{}", *pp_counter);
            *pp_counter += 1;
            Ref::Var(vars.get_or_insert(&var_name))
        };

        let pat = lower_sequence_step_pattern(step, &prev, &next, encoder)?;
        patterns.push(pat);

        prev = next;
    }

    Ok(patterns)
}

/// Lower a single step of a sequence path to a Pattern.
///
/// Forward step `p`: `Triple(prev, p, next)`
/// Inverse step `^p`: `Triple(next, p, prev)` (swapped)
/// Transitive step `p+`/`p*`: `PropertyPath(prev, p, next)`
/// Inverse-transitive step `^p+`/`^p*`: `PropertyPath(next, p, prev)` (swapped)
///
/// Note: Alternative steps (`(a|b)`) are handled by distribution in
/// `lower_sequence_chain` before this function is called.
fn lower_sequence_step_pattern<E: IriEncoder>(
    step: &UnresolvedPathExpr,
    prev: &Ref,
    next: &Ref,
    encoder: &E,
) -> Result<Pattern> {
    match step {
        UnresolvedPathExpr::Iri(iri) => {
            let p = Ref::Iri(iri.clone());
            Ok(Pattern::Triple(TriplePattern::new(
                prev.clone(),
                p,
                next.clone().into(),
            )))
        }
        UnresolvedPathExpr::OneOrMore(inner)
        | UnresolvedPathExpr::ZeroOrMore(inner)
        | UnresolvedPathExpr::ZeroOrOne(inner) => {
            if prev.is_bound() && next.is_bound() {
                return Err(ParseError::InvalidWhere(
                    "Property path requires at least one variable (cannot have both subject and object as constants)"
                        .to_string(),
                ));
            }
            let iri = expect_simple_iri(inner)?;
            let modifier = match step {
                UnresolvedPathExpr::OneOrMore(_) => PathModifier::OneOrMore,
                UnresolvedPathExpr::ZeroOrOne(_) => PathModifier::ZeroOrOne,
                _ => PathModifier::ZeroOrMore,
            };
            let predicate = encoder
                .encode_iri(iri)
                .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?;
            Ok(Pattern::PropertyPath(PropertyPathPattern::new(
                prev.clone(),
                predicate,
                modifier,
                next.clone(),
            )))
        }
        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
            UnresolvedPathExpr::Iri(iri) => {
                let p = Ref::Iri(iri.clone());
                Ok(Pattern::Triple(TriplePattern::new(
                    next.clone(),
                    p,
                    prev.clone().into(),
                )))
            }
            UnresolvedPathExpr::OneOrMore(tp_inner)
            | UnresolvedPathExpr::ZeroOrMore(tp_inner)
            | UnresolvedPathExpr::ZeroOrOne(tp_inner) => {
                if prev.is_bound() && next.is_bound() {
                    return Err(ParseError::InvalidWhere(
                        "Property path requires at least one variable (cannot have both subject and object as constants)"
                            .to_string(),
                    ));
                }
                let iri = expect_simple_iri(tp_inner)?;
                let modifier = match inner.as_ref() {
                    UnresolvedPathExpr::OneOrMore(_) => PathModifier::OneOrMore,
                    UnresolvedPathExpr::ZeroOrOne(_) => PathModifier::ZeroOrOne,
                    _ => PathModifier::ZeroOrMore,
                };
                let predicate = encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?;
                Ok(Pattern::PropertyPath(PropertyPathPattern::new(
                    next.clone(),
                    predicate,
                    modifier,
                    prev.clone(),
                )))
            }
            other => Err(ParseError::InvalidWhere(format!(
                "Sequence (/) steps must be simple predicates, inverse simple predicates (^ex:p), \
                 transitive predicates (ex:p+ or ex:p*), or alternatives of simple predicates \
                 ((ex:a|ex:b)); got inverse of {}",
                path_expr_name(other),
            ))),
        },
        other => Err(ParseError::InvalidWhere(format!(
            "Sequence (/) steps must be simple predicates, inverse simple predicates (^ex:p), \
             transitive predicates (ex:p+ or ex:p*), or alternatives of simple predicates \
             ((ex:a|ex:b)); got {}",
            path_expr_name(other),
        ))),
    }
}

/// Lower a degenerate single-step sequence to a pattern list.
fn lower_sequence_step<E: IriEncoder>(
    step: &UnresolvedPathExpr,
    s: &Ref,
    o: &Ref,
    encoder: &E,
) -> Result<Vec<Pattern>> {
    let pat = lower_sequence_step_pattern(step, s, o, encoder)?;
    Ok(vec![pat])
}

/// Lower a single branch of an Alternative path to a pattern list.
///
/// Each branch becomes one or more patterns. Supports:
/// - `Iri(p)` → `Pattern::Triple(s, p, o)`
/// - `Inverse(Iri(p))` → `Pattern::Triple(o, p, s)` (swapped)
/// - `Sequence([...])` → chain of `Pattern::Triple` joined by `?__pp{n}` variables
fn lower_alternative_branch(
    alt: &UnresolvedPathExpr,
    s: &Ref,
    o: &Ref,
    encoder: &impl IriEncoder,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<Vec<Pattern>> {
    match alt {
        UnresolvedPathExpr::Iri(iri) => {
            let p = Ref::Iri(iri.clone());
            Ok(vec![Pattern::Triple(TriplePattern::new(
                s.clone(),
                p,
                o.clone().into(),
            ))])
        }
        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
            UnresolvedPathExpr::Iri(iri) => {
                let p = Ref::Iri(iri.clone());
                Ok(vec![Pattern::Triple(TriplePattern::new(
                    o.clone(),
                    p,
                    s.clone().into(),
                ))])
            }
            other => Err(ParseError::InvalidWhere(format!(
                "Alternative (|) branches support simple predicates, inverse simple \
                 predicates (^ex:p), or sequence chains (ex:a/ex:b); got inverse of {}",
                path_expr_name(other),
            ))),
        },
        UnresolvedPathExpr::Sequence(steps) => {
            lower_sequence_chain(s, steps, o, encoder, vars, pp_counter)
        }
        other => Err(ParseError::InvalidWhere(format!(
            "Alternative (|) branches support simple predicates, inverse simple \
             predicates (^ex:p), or sequence chains (ex:a/ex:b); got {}",
            path_expr_name(other),
        ))),
    }
}

/// Human-readable name for an `UnresolvedPathExpr` variant (for error messages).
fn path_expr_name(expr: &UnresolvedPathExpr) -> &'static str {
    match expr {
        UnresolvedPathExpr::Iri(_) => "IRI",
        UnresolvedPathExpr::Inverse(_) => "Inverse (^)",
        UnresolvedPathExpr::Sequence(_) => "Sequence (/)",
        UnresolvedPathExpr::Alternative(_) => "Alternative (|)",
        UnresolvedPathExpr::ZeroOrMore(_) => "ZeroOrMore (*)",
        UnresolvedPathExpr::OneOrMore(_) => "OneOrMore (+)",
        UnresolvedPathExpr::ZeroOrOne(_) => "ZeroOrOne (?)",
    }
}

/// What [`lower_select_computations`] returns: the per-group binds (for the
/// grouping phase) and every select-expression alias.
type SelectComputations = (Vec<(VarId, Expression)>, std::collections::HashSet<VarId>);

/// Lower a query level's SELECT-clause computations (`(as <expr> ?alias)`), in
/// SELECT order, by the placement rule SPARQL shares
/// ([`crate::ir::SelectExprPlacer`]).
///
/// In a query that groups (a `groupBy`, or an aggregate anywhere), an
/// expression that reads only group keys, aggregate outputs and earlier
/// per-group aliases — or nothing, a constant — is evaluated once per group,
/// after `having`: it returns the post-group binds for the grouping phase. An
/// expression over a variable that is neither a key nor an aggregate is a
/// WHERE bind appended to `patterns`, so its alias is a per-group list (the
/// documented JSON-LD behavior), and so is an expression whose alias is a
/// `groupBy` key or an aggregate input. In a query that does not group, every
/// expression is a WHERE bind.
///
/// Also returns every alias, for the HAVING-as-filter rename.
fn lower_select_computations<'a, E: IriEncoder>(
    columns: impl IntoIterator<Item = &'a UnresolvedColumn>,
    opts: &UnresolvedOptions,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
    patterns: &mut Vec<Pattern>,
) -> Result<SelectComputations> {
    let keys: Vec<VarId> = opts
        .group_by
        .iter()
        .map(|v| vars.get_or_insert(v))
        .collect();
    let aggregates: Vec<AggregateSpec> = opts
        .aggregates
        .iter()
        .map(|a| lower_aggregate_spec(a, vars))
        .collect();

    // (alias name, alias, expression), in SELECT order.
    let mut computed: Vec<(&str, VarId, Expression)> = Vec::new();
    for column in columns {
        let UnresolvedColumn::Computation { expr, alias } = column else {
            continue;
        };
        let alias_var = vars.get_or_insert(alias);
        let lowered = lower_filter_expr_with_encoder(expr, vars, encoder, pp_counter)?;
        computed.push((alias, alias_var, lowered));
    }
    if computed.is_empty() {
        return Ok((Vec::new(), std::collections::HashSet::new()));
    }
    // The WHERE's variables matter only to a grouping level's placement (and
    // its per-group alias check below), so only a grouping level collects them.
    let (placer, where_vars) = if keys.is_empty() && aggregates.is_empty() {
        (
            crate::ir::SelectExprPlacer::ungrouped(),
            std::collections::HashSet::new(),
        )
    } else {
        let where_vars = crate::ir::pattern::produced_vars_of(patterns);
        (
            crate::ir::SelectExprPlacer::grouped(keys, &aggregates, where_vars.clone()),
            where_vars,
        )
    };
    let placements = placer.place_all(
        &computed
            .iter()
            .map(|(_, alias_var, expr)| (*alias_var, expr, false))
            .collect::<Vec<_>>(),
    );

    let mut post_binds: Vec<(VarId, Expression)> = Vec::new();
    let mut aliases: std::collections::HashSet<VarId> = std::collections::HashSet::new();
    for ((alias, alias_var, lowered), placement) in computed.into_iter().zip(placements) {
        aliases.insert(alias_var);
        match placement {
            crate::ir::SelectExprPlacement::PostGroup => {
                // A per-group bind onto a variable the WHERE binds would
                // replace that variable's value — a group key's included —
                // after grouping. SPARQL rejects the same alias (V6).
                if where_vars.contains(&alias_var) {
                    return Err(ParseError::InvalidSelect(format!(
                        "select alias {alias} is already bound by the where clause; a \
                         select expression evaluated per group would silently replace \
                         its value. Alias to a fresh variable."
                    )));
                }
                post_binds.push((alias_var, lowered));
            }
            crate::ir::SelectExprPlacement::PreGroup => patterns.push(Pattern::Bind {
                var: alias_var,
                expr: lowered,
            }),
        }
    }
    Ok((post_binds, aliases))
}

/// Expect a path expression to be a simple IRI. Returns the Arc'd IRI string.
/// Collect the predicate IRI(s) directly under a transitive operator.
///
/// `p+`/`p*` yields one IRI; `(a|b|…)+`/`(a|b|…)*` yields one per branch and
/// lowers to an alternation-transitive path whose closure follows an edge of
/// any branch per hop. Branches must be simple forward predicate IRIs —
/// inverse/compound branches are rejected. Mirrors the SPARQL lowering in
/// `fluree-db-sparql/src/lower/path.rs::extract_transitive_predicate_iris`.
fn extract_transitive_predicate_iris(path: &UnresolvedPathExpr) -> Result<Vec<&Arc<str>>> {
    match path {
        UnresolvedPathExpr::Alternative(alts) => alts.iter().map(expect_simple_iri).collect(),
        _ => Ok(vec![expect_simple_iri(path)?]),
    }
}

fn expect_simple_iri(path: &UnresolvedPathExpr) -> Result<&Arc<str>> {
    match path {
        UnresolvedPathExpr::Iri(iri) => Ok(iri),
        _ => Err(ParseError::InvalidWhere(
            "Transitive paths (+ or *) currently require a simple predicate IRI".to_string(),
        )),
    }
}

/// Resolve the per-step [`PathStep`]s of a composite-transitive path
/// `(p1/p2/…)+`. Each step must be a simple predicate, an alternation of simple
/// predicates, or either of those inverted (`^p`, `^(a|b)`); other step shapes
/// are rejected.
fn extract_composite_path_steps<E: IriEncoder>(
    steps: &[UnresolvedPathExpr],
    encoder: &E,
) -> Result<Vec<PathStep>> {
    let mut out = Vec::with_capacity(steps.len());
    for step in steps {
        let (inner, inverse) = match step {
            UnresolvedPathExpr::Inverse(inner) => (inner.as_ref(), true),
            other => (other, false),
        };
        let iris = extract_transitive_predicate_iris(inner)?;
        let mut sids = Vec::with_capacity(iris.len());
        for iri in iris {
            sids.push(
                encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.to_string()))?,
            );
        }
        out.push(PathStep {
            predicates: sids,
            inverse,
        });
    }
    Ok(out)
}

/// Lower an unresolved subquery to a resolved SubqueryPattern
///
/// Processes the subquery's select list, patterns, and options.
fn lower_subquery<E: IriEncoder>(
    subquery: &UnresolvedQuery,
    encoder: &E,
    vars: &mut VarRegistry,
    pp_counter: &mut u32,
) -> Result<SubqueryPattern> {
    // Lower select list to VarIds (subqueries support variables only, no
    // hydration or wildcard)
    let columns = match &subquery.select {
        UnresolvedProjection::Tuple(cs) => cs,
        UnresolvedProjection::Wildcard => {
            return Err(ParseError::InvalidSelect(
                "subqueries do not support SELECT *".to_string(),
            ));
        }
        UnresolvedProjection::Scalar(_) => {
            return Err(ParseError::InvalidSelect(
                "subqueries do not support scalar select form".to_string(),
            ));
        }
    };
    // Pre-register alias VarIds for any `Expr` columns so the projection has
    // them, then lower their expressions to a `Pattern::Bind` appended to the
    // subquery's WHERE patterns below.
    let select: Vec<VarId> = columns
        .iter()
        .map(|c| match c {
            UnresolvedColumn::Var(name) => Ok(vars.get_or_insert(name)),
            UnresolvedColumn::Computation { alias, .. } => Ok(vars.get_or_insert(alias)),
            UnresolvedColumn::Hydration(_) => Err(ParseError::InvalidSelect(
                "hydrations are not allowed inside subqueries".to_string(),
            )),
        })
        .collect::<Result<_>>()?;

    // Lower WHERE patterns, then append select-expression BINDs.
    let mut patterns = lower_unresolved_patterns(&subquery.patterns, encoder, vars, pp_counter)?;

    // SELECT-expression binds: WHERE binds before grouping, or per-group
    // binds after it (applied by the shared `apply_solution_modifiers` tail,
    // the same channel the top-level SELECT uses).
    let (post_binds, select_aliases) = lower_select_computations(
        columns,
        &subquery.options,
        encoder,
        vars,
        pp_counter,
        &mut patterns,
    )?;

    // GROUP BY / aggregates / HAVING / post-aggregation binds (needed for
    // subqueries used in filters/unions). Post-binds collected above ride in
    // the grouping phase's `binds`; a HAVING on a subquery that does not group
    // becomes a filter on its patterns, and a grouped `orderBy` read of a
    // non-key variable a SAMPLE.
    let mut ordering: Vec<SortSpec> = subquery
        .options
        .order_by
        .iter()
        .map(|s| lower_sort_spec(s, vars))
        .collect();
    let grouping = lower_grouping(
        &subquery.options,
        vars,
        post_binds,
        &mut patterns,
        &mut ordering,
        &select_aliases,
    )?;

    // Build SubqueryPattern with options
    let mut sq = SubqueryPattern::new(select, patterns);

    if let Some(limit) = subquery.options.limit {
        sq = sq.with_limit(limit);
    }
    if let Some(offset) = subquery.options.offset {
        sq = sq.with_offset(offset);
    }
    if subquery.options.distinct {
        sq = sq.with_distinct();
    }
    if !ordering.is_empty() {
        sq = sq.with_ordering(ordering);
    }
    sq.grouping = grouping;

    Ok(sq)
}

/// Lower an unresolved CONSTRUCT template to a resolved ConstructTemplate
///
/// Triples, edge annotations and named-graph blocks become template patterns,
/// reifier attachments and per-pattern graphs; other patterns (filters,
/// optionals, binds) are ignored.
fn lower_construct_template<E: IriEncoder>(
    template: &UnresolvedConstructTemplate,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<ConstructTemplate> {
    let mut out = ConstructTemplate::new(Vec::new());
    lower_construct_patterns(&template.patterns, None, encoder, vars, &mut out)?;
    // An `@annotation` block without an `@id` names its reifier with a
    // synthetic variable no WHERE clause binds: mint a fresh blank node for
    // it on each row, as SPARQL does for a `[ ]` reifier.
    out.bnode_vars = out
        .reifications()
        .iter()
        .filter_map(|r| r.reifier.as_var())
        .filter(|&v| vars.try_name(v).is_some_and(|n| n.starts_with("?__ann")))
        .collect();
    // So is a template node without an `@id`.
    out.bnode_vars.extend(
        template
            .blank_nodes
            .iter()
            .filter_map(|name| vars.get(name)),
    );
    Ok(out)
}

fn lower_construct_patterns<E: IriEncoder>(
    patterns: &[UnresolvedPattern],
    graph: Option<&Ref>,
    encoder: &E,
    vars: &mut VarRegistry,
    out: &mut ConstructTemplate,
) -> Result<()> {
    for unresolved in patterns {
        match unresolved {
            UnresolvedPattern::Triple(tp) => {
                out.push_pattern(lower_triple_pattern(tp, encoder, vars)?, graph.cloned());
            }
            UnresolvedPattern::EdgeAnnotation {
                edge,
                annotation,
                body,
            } => {
                let triple =
                    out.push_pattern(lower_triple_pattern(edge, encoder, vars)?, graph.cloned());
                out.push_reification(triple, lower_ref_term(annotation, encoder, vars)?);
                lower_construct_patterns(body, graph, encoder, vars, out)?;
            }
            UnresolvedPattern::Graph { name, patterns } => {
                let name = if name.starts_with('?') {
                    Ref::Var(vars.get_or_insert(name))
                } else {
                    Ref::Iri(std::sync::Arc::from(name.as_ref()))
                };
                lower_construct_patterns(patterns, Some(&name), encoder, vars, out)?;
            }
            UnresolvedPattern::TripleTermValue {
                subject,
                predicate,
                term,
            } => {
                let o = construct_term_var(term, encoder, vars, out)?;
                out.push_pattern(
                    TriplePattern::new(
                        lower_ref_term(subject, encoder, vars)?,
                        lower_ref_term(predicate, encoder, vars)?,
                        Term::Var(o),
                    ),
                    graph.cloned(),
                );
            }
            // Filters, optionals and binds have no meaning in a template.
            _ => {}
        }
    }
    Ok(())
}

/// A template variable standing for the triple term `term` instantiates to,
/// its nested term registered first.
fn construct_term_var<E: IriEncoder>(
    term: &UnresolvedTermPattern,
    encoder: &E,
    vars: &mut VarRegistry,
    out: &mut ConstructTemplate,
) -> Result<VarId> {
    let pattern = match &term.o {
        UnresolvedTermObject::Value { o, dtc } => lower_triple_pattern(
            &UnresolvedTriplePattern {
                s: term.s.clone(),
                p: term.p.clone(),
                o: o.clone(),
                dtc: dtc.clone(),
            },
            encoder,
            vars,
        )?,
        UnresolvedTermObject::Term(inner) => {
            let o = construct_term_var(inner, encoder, vars, out)?;
            TriplePattern::new(
                lower_ref_term(&term.s, encoder, vars)?,
                lower_ref_term(&term.p, encoder, vars)?,
                Term::Var(o),
            )
        }
    };
    let var = vars.get_or_insert(&format!("?__tt{}", vars.len()));
    out.push_term_template(var, pattern);
    Ok(var)
}

// ============================================================================
// Hydration lowering
// ============================================================================

/// Lower an unresolved graph select specification to a resolved HydrationSpec
fn lower_hydration<E: IriEncoder>(
    spec: &UnresolvedHydrationSpec,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<HydrationSpec> {
    // Handle root - variable or IRI constant
    let root = match &spec.root {
        UnresolvedRoot::Var(name) => {
            // Use get_or_insert: don't require root var to be in WHERE
            // (Allows unbound root vars; formatting skips those rows)
            let var_id = vars.get_or_insert(name);
            Root::Var(var_id)
        }
        UnresolvedRoot::Iri(expanded_iri) => {
            // Allow non-IRI (and “faux compact”) ids to be used as subjects.
            //
            // If the IRI encoder can't encode the value via namespaces, fall back to namespace_code=0
            // (raw id string). This supports ids like "foo" and "foaf:bar" without requiring @base/@vocab.
            let sid = encoder
                .encode_iri(expanded_iri)
                .unwrap_or_else(|| Sid::new(0, expanded_iri));
            Root::Sid(sid)
        }
    };

    let level = lower_level(&spec.level, encoder)?;

    Ok(HydrationSpec {
        root,
        level,
        depth: spec.depth,
    })
}

/// Lower one forward item (only meaningful in `Explicit` levels).
fn lower_forward_item<E: IriEncoder>(
    item: &UnresolvedForwardItem,
    encoder: &E,
) -> Result<ForwardItem> {
    match item {
        UnresolvedForwardItem::Id => Ok(ForwardItem::Id),
        UnresolvedForwardItem::Property {
            predicate,
            sub_spec,
            modifiers,
        } => {
            let sid = encoder
                .encode_iri(predicate)
                .ok_or_else(|| ParseError::UnknownNamespace(predicate.clone()))?;
            let lowered_sub = sub_spec
                .as_ref()
                .map(|nested| lower_level_boxed(nested, encoder))
                .transpose()?;
            let lowered_modifiers = modifiers
                .as_ref()
                .map(|m| lower_nested_modifiers(m, encoder))
                .transpose()?;
            Ok(ForwardItem::Property {
                predicate: sid,
                sub_spec: lowered_sub,
                modifiers: lowered_modifiers,
            })
        }
    }
}

/// Encode the sort predicates of a level's per-value modifiers.
fn lower_nested_modifiers<E: IriEncoder>(
    modifiers: &crate::parse::ast::UnresolvedNestedModifiers,
    encoder: &E,
) -> Result<Box<crate::ir::projection::NestedModifiers>> {
    let mut order = Vec::with_capacity(modifiers.order.len());
    for key in &modifiers.order {
        let predicate = match &key.predicate {
            Some(iri) => Some(
                encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.clone()))?,
            ),
            None => None,
        };
        order.push(crate::ir::projection::NestedOrderKey {
            predicate,
            descending: key.descending,
        });
    }
    Ok(Box::new(crate::ir::projection::NestedModifiers {
        order,
        offset: modifiers.offset,
        limit: modifiers.limit,
    }))
}

/// Lower a reverse map (`predicate IRI -> Option<nested level>`).
fn lower_reverse_map<E: IriEncoder>(
    reverse: &std::collections::HashMap<String, Option<Box<UnresolvedNestedSelectSpec>>>,
    encoder: &E,
) -> Result<std::collections::HashMap<Sid, Option<Box<NestedSelectSpec>>>> {
    let mut out = std::collections::HashMap::new();
    for (iri, nested_opt) in reverse {
        let sid = encoder
            .encode_iri(iri)
            .ok_or_else(|| ParseError::UnknownNamespace(iri.clone()))?;
        let lowered = nested_opt
            .as_ref()
            .map(|nested| lower_level_boxed(nested, encoder))
            .transpose()?;
        out.insert(sid, lowered);
    }
    Ok(out)
}

/// Lower one selection level into `NestedSelectSpec`.
fn lower_level<E: IriEncoder>(
    spec: &UnresolvedNestedSelectSpec,
    encoder: &E,
) -> Result<NestedSelectSpec> {
    match spec {
        UnresolvedNestedSelectSpec::Wildcard {
            refinements,
            reverse,
        } => {
            let mut lowered_refinements = std::collections::HashMap::new();
            for (iri, nested) in refinements {
                let sid = encoder
                    .encode_iri(iri)
                    .ok_or_else(|| ParseError::UnknownNamespace(iri.clone()))?;
                lowered_refinements.insert(sid, lower_level_boxed(nested, encoder)?);
            }
            Ok(NestedSelectSpec::Wildcard {
                refinements: lowered_refinements,
                reverse: lower_reverse_map(reverse, encoder)?,
            })
        }
        UnresolvedNestedSelectSpec::Explicit { forward, reverse } => {
            let lowered_forward = forward
                .iter()
                .map(|item| lower_forward_item(item, encoder))
                .collect::<Result<Vec<_>>>()?;
            Ok(NestedSelectSpec::Explicit {
                forward: lowered_forward,
                reverse: lower_reverse_map(reverse, encoder)?,
            })
        }
    }
}

/// Lower a level into a `Box<NestedSelectSpec>` (the form used by sub-specs
/// inside reverse maps and wildcard refinements).
fn lower_level_boxed<E: IriEncoder>(
    spec: &UnresolvedNestedSelectSpec,
    encoder: &E,
) -> Result<Box<NestedSelectSpec>> {
    Ok(Box::new(lower_level(spec, encoder)?))
}

/// Lower an unresolved filter expression to a resolved Expression
pub(crate) fn lower_filter_expr(
    expr: &UnresolvedExpression,
    vars: &mut VarRegistry,
) -> Result<Expression> {
    lower_filter_expr_inner::<NoEncoder>(expr, vars, None, &mut 0)
}

/// Lower a filter expression with encoder access for EXISTS pattern lowering.
pub(crate) fn lower_filter_expr_with_encoder<E: IriEncoder>(
    expr: &UnresolvedExpression,
    vars: &mut VarRegistry,
    encoder: &E,
    pp_counter: &mut u32,
) -> Result<Expression> {
    lower_filter_expr_inner(expr, vars, Some(encoder), pp_counter)
}

/// Inner filter expression lowering, optionally encoder-aware for EXISTS.
fn lower_filter_expr_inner<E: IriEncoder>(
    expr: &UnresolvedExpression,
    vars: &mut VarRegistry,
    encoder: Option<&E>,
    pp_counter: &mut u32,
) -> Result<Expression> {
    match expr {
        UnresolvedExpression::Var(name) => {
            let var_id = vars.get_or_insert(name);
            Ok(Expression::Var(var_id))
        }
        // An IRI operand becomes `IRI("<iri>")`, exactly as the SPARQL lowering
        // does for `?p = ex:knows`: the evaluator resolves the string to the
        // ledger's `Sid` (or keeps it as an IRI value when the namespace is
        // unknown), so the comparison is by term identity rather than by
        // string, and an IRI-bound variable can match it.
        UnresolvedExpression::Const(crate::parse::ast::UnresolvedFilterValue::Iri(iri)) => {
            Ok(Expression::Call {
                func: crate::ir::Function::Iri,
                args: vec![Expression::Const(FlakeValue::String(iri.to_string()))],
            })
        }
        UnresolvedExpression::Const(val) => Ok(Expression::Const(val.into())),
        UnresolvedExpression::And(exprs) => {
            let lowered: Result<Vec<Expression>> = exprs
                .iter()
                .map(|e| lower_filter_expr_inner(e, vars, encoder, pp_counter))
                .collect();
            Ok(Expression::and(lowered?))
        }
        UnresolvedExpression::Or(exprs) => {
            let lowered: Result<Vec<Expression>> = exprs
                .iter()
                .map(|e| lower_filter_expr_inner(e, vars, encoder, pp_counter))
                .collect();
            Ok(Expression::or(lowered?))
        }
        UnresolvedExpression::Not(inner) => {
            let lowered = lower_filter_expr_inner(inner, vars, encoder, pp_counter)?;
            Ok(Expression::not(lowered))
        }
        UnresolvedExpression::In {
            expr,
            values,
            negated,
        } => {
            let lowered_expr = lower_filter_expr_inner(expr, vars, encoder, pp_counter)?;
            let lowered_values: Result<Vec<Expression>> = values
                .iter()
                .map(|v| lower_filter_expr_inner(v, vars, encoder, pp_counter))
                .collect();
            if *negated {
                Ok(Expression::not_in_list(lowered_expr, lowered_values?))
            } else {
                Ok(Expression::in_list(lowered_expr, lowered_values?))
            }
        }
        UnresolvedExpression::Call { func, args } => {
            let lowered_args: Result<Vec<Expression>> = args
                .iter()
                .map(|a| lower_filter_expr_inner(a, vars, encoder, pp_counter))
                .collect();
            let func_name = lower_function_name(func);
            if let Function::Custom(unknown) = &func_name {
                return Err(ParseError::InvalidFilter(format!(
                    "Unknown function: {unknown}{}",
                    unknown_function_hint(unknown),
                )));
            }
            Ok(Expression::Call {
                func: func_name,
                args: lowered_args?,
            })
        }
        UnresolvedExpression::Exists { patterns, negated } => {
            let enc = encoder.ok_or_else(|| {
                ParseError::InvalidFilter(
                    "EXISTS in filter expression requires an IRI encoder context".to_string(),
                )
            })?;
            let lowered_patterns = lower_unresolved_patterns(patterns, enc, vars, pp_counter)?;
            Ok(Expression::Exists {
                patterns: lowered_patterns,
                negated: *negated,
            })
        }
    }
}

/// Lower a function name string to a Function enum
fn lower_function_name(name: &str) -> Function {
    match name.to_lowercase().as_str() {
        // Comparison operators
        "=" => Function::Eq,
        "!=" => Function::Ne,
        "<" => Function::Lt,
        "<=" => Function::Le,
        ">" => Function::Gt,
        ">=" => Function::Ge,
        // Arithmetic operators
        "+" => Function::Add,
        "-" => Function::Sub,
        "*" => Function::Mul,
        "/" => Function::Div,
        "%" | "mod" => Function::Mod,
        "xor" => Function::Xor,
        "negate" => Function::Negate,
        // String functions
        "strlen" => Function::Strlen,
        "substr" | "substring" => Function::Substr,
        "ucase" => Function::Ucase,
        "lcase" => Function::Lcase,
        "contains" => Function::Contains,
        "strstarts" => Function::StrStarts,
        "strends" => Function::StrEnds,
        "regex" => Function::Regex,
        "concat" => Function::Concat,
        "strbefore" => Function::StrBefore,
        "strafter" => Function::StrAfter,
        "replace" => Function::Replace,
        "str" => Function::Str,
        "strdt" | "str-dt" => Function::StrDt,
        "strlang" | "str-lang" => Function::StrLang,
        "encode_for_uri" | "encodeforuri" => Function::EncodeForUri,
        // Numeric functions
        "abs" => Function::Abs,
        "round" => Function::Round,
        "ceil" => Function::Ceil,
        "floor" => Function::Floor,
        "rand" => Function::Rand,
        "iri" => Function::Iri,
        "bnode" => Function::Bnode,
        // DateTime functions
        "now" => Function::Now,
        "year" => Function::Year,
        "month" => Function::Month,
        "day" => Function::Day,
        "hours" => Function::Hours,
        "minutes" => Function::Minutes,
        "seconds" => Function::Seconds,
        "tz" => Function::Tz,
        "timezone" => Function::Timezone,
        // Type functions
        "isiri" | "isuri" | "is-iri" | "is-uri" => Function::IsIri,
        "isblank" | "is-blank" => Function::IsBlank,
        "isliteral" | "is-literal" => Function::IsLiteral,
        "isnumeric" | "is-numeric" => Function::IsNumeric,
        // RDF term functions — JSON-LD surface: lenient non-literal handling
        // (DATATYPE of an IRI reports `@id`; LANG of a non-literal is "").
        // See the Function docs / decision D-12.
        "lang" => Function::Lang { strict: false },
        "datatype" => Function::Datatype { strict: false },
        "langmatches" => Function::LangMatches,
        "sameterm" => Function::SameTerm,
        // RDF 1.2 triple terms (SPARQL's TRIPLE, SUBJECT, PREDICATE, OBJECT, isTRIPLE)
        "triple" => Function::Triple,
        "subject" => Function::TripleSubject,
        "predicate" => Function::TriplePredicate,
        "object" => Function::TripleObject,
        "istriple" | "is-triple" => Function::IsTriple,
        // Fluree-specific: transaction time
        "t" => Function::T,
        "op" => Function::Op,
        // Hash functions
        "md5" => Function::Md5,
        "sha1" => Function::Sha1,
        "sha256" => Function::Sha256,
        "sha384" => Function::Sha384,
        "sha512" => Function::Sha512,
        // UUID functions
        "uuid" => Function::Uuid,
        "struuid" => Function::StrUuid,
        // Vector/embedding similarity functions
        "dotproduct" | "dot_product" => Function::DotProduct,
        "cosinesimilarity" | "cosine_similarity" => Function::CosineSimilarity,
        "euclideandistance" | "euclidean_distance" | "euclidiandistance" => {
            Function::EuclideanDistance
        }
        // Geospatial functions (OGC GeoSPARQL)
        // Note: plain "distance" intentionally omitted to avoid collision with vector/edit distance
        "geof:distance"
        | "geo_distance"
        | "geodistance"
        | "http://www.opengis.net/def/function/geosparql/distance" => Function::GeofDistance,
        // Fulltext scoring
        "fulltext" | "full_text" => Function::Fulltext,
        // List values & generators (drive UNWIND; also usable in BIND/SELECT)
        "range" => Function::Range,
        "list" | "make-list" | "makelist" => Function::MakeList,
        // List accessors / transforms
        "size" => Function::Size,
        "head" => Function::Head,
        "last" => Function::Last,
        "tail" => Function::Tail,
        "reverse" => Function::Reverse,
        "nth" => Function::ListIndex,
        // Path-value accessors (consume a shortestPath result)
        "nodes" => Function::Nodes,
        "path-pairs" | "pathpairs" => Function::PathPairs,
        // Other
        "bound" => Function::Bound,
        "if" => Function::If,
        "coalesce" => Function::Coalesce,
        // XSD datatype constructor (cast) functions — W3C SPARQL 1.1 §17.5.
        // SPARQL routes these through `FunctionName::Extension(iri)`. JSON-LD
        // queries arrive as a raw operator string, so accept both the compact
        // prefix form (`xsd:integer`) and the fully-expanded IRI.
        "xsd:boolean" | "http://www.w3.org/2001/xmlschema#boolean" => Function::XsdBoolean,
        "xsd:integer" | "http://www.w3.org/2001/xmlschema#integer" => Function::XsdInteger,
        "xsd:float" | "http://www.w3.org/2001/xmlschema#float" => Function::XsdFloat,
        "xsd:double" | "http://www.w3.org/2001/xmlschema#double" => Function::XsdDouble,
        "xsd:decimal" | "http://www.w3.org/2001/xmlschema#decimal" => Function::XsdDecimal,
        "xsd:string" | "http://www.w3.org/2001/xmlschema#string" => Function::XsdString,
        other => Function::Custom(other.to_string()),
    }
}

/// Format an actionable hint to append to an "Unknown function" parse error.
///
/// Two cases worth catching:
///
/// 1. Tokens that *imply* an unbound-variable test (`!bound`, `nil?`,
///    `not-bound`, …) — point at the supported `bound` function or the
///    `["not-exists", …]` pattern operator.
///
/// 2. Tokens starting with `!` (including a bare `!`) — point at the
///    s-expression spelling of logical negation, `not`. Bare `!` is *not*
///    treated as an unbound-test hint because the most common user attempt
///    is plain negation like `(! (= ?age 18))`, not `(! (bound ?p))`.
fn unknown_function_hint(name: &str) -> &'static str {
    let lower = name.to_lowercase();
    match lower.as_str() {
        "!bound" | "nil?" | "not-bound" | "notbound" | "unbound" | "missing?" => {
            " — to test for an unbound variable use `(not (bound ?v))` or the \
             `[\"not-exists\", {...}]` pattern operator"
        }
        _ if lower.starts_with('!') => " — logical negation is spelled `not`, e.g. `(not (...))`",
        _ => "",
    }
}

/// Lower an unresolved term to a resolved Term
fn lower_term<E: IriEncoder>(
    term: &UnresolvedTerm,
    _encoder: &E,
    vars: &mut VarRegistry,
) -> Result<Term> {
    match term {
        UnresolvedTerm::Var(name) => {
            let var_id = vars.get_or_insert(name);
            Ok(Term::Var(var_id))
        }
        UnresolvedTerm::Iri(iri) => {
            // Emit Term::Iri to defer SID encoding to scan time.
            // This enables correct cross-ledger joins where each ledger's namespace
            // table may encode the same IRI differently. The scan operator will
            // encode the IRI per-db using build_range_match_for_db().
            Ok(Term::Iri(iri.clone()))
        }
        UnresolvedTerm::Literal(lit) => {
            let value = lower_literal(lit);
            Ok(Term::Value(value))
        }
    }
}

/// Lower an unresolved term to a Ref (subject/predicate position).
///
/// Like `lower_term`, but rejects literal values since they are not valid
/// in subject or predicate positions.
fn lower_ref_term<E: IriEncoder>(
    term: &UnresolvedTerm,
    encoder: &E,
    vars: &mut VarRegistry,
) -> Result<Ref> {
    match term {
        UnresolvedTerm::Var(name) => {
            let var_id = vars.get_or_insert(name);
            Ok(Ref::Var(var_id))
        }
        // Leaving every constant as `Ref::Iri` for "deferred encoding" kept
        // JSON-LD joins off the batched probe lanes, which SPARQL reached
        // through the same rule. Cross-ledger execution re-encodes pattern
        // SIDs per graph (`reencode_sid`) for every surface alike.
        UnresolvedTerm::Iri(iri) => Ok(encoder.encode_ref(iri)),
        UnresolvedTerm::Literal(_) => Err(ParseError::InvalidWhere(
            "Literal values are not valid in subject or predicate position".to_string(),
        )),
    }
}

/// Convert a LiteralValue to a FlakeValue
fn lower_literal(lit: &LiteralValue) -> FlakeValue {
    match lit {
        LiteralValue::String(s) => FlakeValue::String(s.to_string()),
        LiteralValue::Long(l) => FlakeValue::Long(*l),
        LiteralValue::Double(d) => FlakeValue::double(*d),
        LiteralValue::Decimal(d) => FlakeValue::decimal((**d).clone()),
        LiteralValue::BigInt(n) => FlakeValue::BigInt(n.clone()),
        LiteralValue::Boolean(b) => FlakeValue::Boolean(*b),
        LiteralValue::Vector(v) => FlakeValue::Vector(v.as_slice().into()),
    }
}

// ============================================================================
// Query modifier lowering
// ============================================================================

/// Lower an unresolved sort direction to a resolved SortDirection
fn lower_sort_direction(dir: UnresolvedSortDirection) -> SortDirection {
    match dir {
        UnresolvedSortDirection::Asc => SortDirection::Ascending,
        UnresolvedSortDirection::Desc => SortDirection::Descending,
    }
}

/// Lower an unresolved sort spec to a resolved SortSpec
fn lower_sort_spec(spec: &UnresolvedSortSpec, vars: &mut VarRegistry) -> SortSpec {
    let var = vars.get_or_insert(&spec.var);
    let direction = lower_sort_direction(spec.direction);
    SortSpec { var, direction }
}

/// Lower an unresolved aggregate spec to a resolved [`AggregateSpec`].
///
/// `spec.input_var == "*"` is the COUNT(*) form and maps to
/// [`AggregateFn::CountAll`]. Every other form binds the input variable
/// inside the matching `AggregateFn` variant. JSON-LD has no surface
/// `DISTINCT` modifier today, so every variant that carries
/// [`InputSemantics`] is built with [`InputSemantics::List`];
/// `UnresolvedAggregateFn::CountDistinct` targets the dedicated
/// [`AggregateFn::CountDistinct`] variant instead.
fn lower_aggregate_spec(spec: &UnresolvedAggregateSpec, vars: &mut VarRegistry) -> AggregateSpec {
    let output_var = vars.get_or_insert(&spec.output_var);

    // COUNT(*) — input="*" means count rows regardless of values.
    if spec.input_var.as_ref() == "*" {
        return AggregateSpec {
            function: AggregateFn::CountAll,
            output_var,
        };
    }

    let input = vars.get_or_insert(&spec.input_var);
    let list = InputSemantics::List;
    let function = match &spec.function {
        UnresolvedAggregateFn::Count => AggregateFn::Count(input),
        UnresolvedAggregateFn::CountDistinct => AggregateFn::CountDistinct(input),
        UnresolvedAggregateFn::Sum => AggregateFn::Sum(input, list),
        UnresolvedAggregateFn::Avg => AggregateFn::Avg(input, list),
        UnresolvedAggregateFn::Min => AggregateFn::Min(input),
        UnresolvedAggregateFn::Max => AggregateFn::Max(input),
        UnresolvedAggregateFn::Median => AggregateFn::Median(input, list),
        UnresolvedAggregateFn::Variance => AggregateFn::Variance(input, list),
        UnresolvedAggregateFn::Stddev => AggregateFn::Stddev(input, list),
        UnresolvedAggregateFn::GroupConcat { separator } => AggregateFn::GroupConcat {
            input,
            semantics: list,
            separator: separator.clone(),
        },
        UnresolvedAggregateFn::Sample => AggregateFn::Sample(input),
        UnresolvedAggregateFn::Collect => AggregateFn::Collect(input, list),
        UnresolvedAggregateFn::CollectDistinct => AggregateFn::Collect(input, InputSemantics::Set),
    };

    AggregateSpec {
        function,
        output_var,
    }
}

/// Lower the unresolved reasoning configuration to resolved `ReasoningConfig`.
fn lower_options(opts: &UnresolvedOptions) -> ReasoningConfig {
    ReasoningConfig {
        modes: opts.reasoning.clone().unwrap_or_default(),
        schema_bundle: None,
        rules_source_g_id: None,
    }
}

/// Lower the unresolved ORDER BY specs into the resolved `Vec<SortSpec>`
/// that rides on `Query.ordering`.
fn lower_ordering(opts: &UnresolvedOptions, vars: &mut VarRegistry) -> Vec<SortSpec> {
    opts.order_by
        .iter()
        .map(|s| lower_sort_spec(s, vars))
        .collect()
}

/// Lower the unresolved aggregation surface (GROUP BY / aggregates / HAVING)
/// into the structural `Grouping` IR. Returns `None` when there is no
/// aggregation phase at all (no GROUP BY, no aggregates, no HAVING, no
/// post-aggregation binds).
///
/// `post_binds` are derived bindings that fire after every aggregate has
/// been computed and HAVING has filtered the groups; they ride in the
/// resulting `Grouping`'s `binds`. Both top-level
/// and subquery callers populate them from post-aggregation SELECT expressions.
///
/// The spec edges get SPARQL 1.1 semantics, as on the SPARQL surface (both
/// share the IR helpers):
/// - in a grouping query, a `having` / `orderBy` read of a non-key variable
///   means `SAMPLE(?v)` (§18.2.4.1), so `ordering` may be rewritten;
/// - a `having` on a query that does not group is a filter over its solutions
///   (§18.2.4.2), appended to `patterns`; it cannot see the query's SELECT
///   expressions (`select_aliases`).
fn lower_grouping(
    opts: &UnresolvedOptions,
    vars: &mut VarRegistry,
    post_binds: Vec<(VarId, Expression)>,
    patterns: &mut Vec<Pattern>,
    ordering: &mut [SortSpec],
    select_aliases: &std::collections::HashSet<VarId>,
) -> Result<Option<Grouping>> {
    let group_by: Vec<VarId> = opts
        .group_by
        .iter()
        .map(|v| vars.get_or_insert(v))
        .collect();
    let mut aggregates: Vec<AggregateSpec> = opts
        .aggregates
        .iter()
        .map(|a| lower_aggregate_spec(a, vars))
        .collect();
    let mut having = opts
        .having
        .as_ref()
        .map(|e| lower_filter_expr(e, vars))
        .transpose()?;

    if group_by.is_empty() && aggregates.is_empty() {
        if let Some(having) = having.take() {
            patterns.push(crate::ir::having_as_filter(
                having,
                select_aliases,
                &mut |_| vars.get_or_insert(&format!("?__having_unbound_{}", vars.len())),
            ));
        }
    } else {
        crate::ir::sample_ungrouped_reads(
            &group_by,
            &mut aggregates,
            having.as_mut(),
            &mut [],
            ordering,
            || crate::ir::pattern::produced_vars_of(patterns),
            &mut |_| vars.get_or_insert(&format!("?__sample_{}", vars.len())),
        );
    }

    Grouping::assemble(group_by, aggregates, post_binds, having)
        .map_err(|e| ParseError::InvalidOption(format!("grouping: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::encode::MemoryEncoder;
    use fluree_vocab::xsd;

    fn test_encoder() -> MemoryEncoder {
        let mut encoder = MemoryEncoder::with_common_namespaces();
        encoder.add_namespace("http://schema.org/", 100);
        encoder.add_namespace("http://example.org/", 101);
        encoder
    }

    #[test]
    fn test_lower_variable_term() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        let term = UnresolvedTerm::var("?name");
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();

        assert!(matches!(lowered, Term::Var(VarId(0))));
        assert_eq!(vars.name(VarId(0)), "?name");
    }

    #[test]
    fn test_lower_iri_term() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        let term = UnresolvedTerm::iri("http://schema.org/name");
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();

        // IRI terms are now lowered to Term::Iri (not Term::Sid) to defer encoding
        // to scan time, enabling correct cross-ledger joins.
        if let Term::Iri(iri) = lowered {
            assert_eq!(iri.as_ref(), "http://schema.org/name");
        } else {
            panic!("Expected Term::Iri, got {lowered:?}");
        }
    }

    #[test]
    fn test_lower_literal_terms() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        // String
        let term = UnresolvedTerm::string("hello");
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();
        assert!(matches!(lowered, Term::Value(FlakeValue::String(s)) if s == "hello"));

        // Long
        let term = UnresolvedTerm::long(42);
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();
        assert!(matches!(lowered, Term::Value(FlakeValue::Long(42))));

        // Double
        let term = UnresolvedTerm::double(3.13);
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();
        assert!(
            matches!(lowered, Term::Value(FlakeValue::Double(d)) if (d - 3.13).abs() < f64::EPSILON)
        );

        // Boolean
        let term = UnresolvedTerm::boolean(true);
        let lowered = lower_term(&term, &encoder, &mut vars).unwrap();
        assert!(matches!(lowered, Term::Value(FlakeValue::Boolean(true))));
    }

    #[test]
    fn test_lower_pattern() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        let pattern = UnresolvedTriplePattern::new(
            UnresolvedTerm::var("?s"),
            UnresolvedTerm::iri("http://schema.org/name"),
            UnresolvedTerm::var("?name"),
        );

        let lowered = lower_triple_pattern(&pattern, &encoder, &mut vars).unwrap();

        assert_eq!(lowered.s.as_var(), Some(VarId(0)));
        // A registered prefix encodes at lowering, as SPARQL does; operators
        // that need a statically known predicate test for the SID form.
        assert_eq!(
            lowered.p.as_sid().map(|s| (s.namespace_code, &*s.name)),
            Some((100, "name"))
        );
        assert!(matches!(lowered.o, Term::Var(VarId(1))));
        assert!(lowered.dtc.is_none());

        // An unregistered prefix stays an IRI for the scan to encode per graph.
        let foreign = UnresolvedTriplePattern::new(
            UnresolvedTerm::var("?s"),
            UnresolvedTerm::iri("http://elsewhere.example/name"),
            UnresolvedTerm::var("?name"),
        );
        let lowered = lower_triple_pattern(&foreign, &encoder, &mut vars).unwrap();
        assert_eq!(lowered.p.as_iri(), Some("http://elsewhere.example/name"));
    }

    #[test]
    fn test_lower_pattern_with_dt() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        let pattern = UnresolvedTriplePattern::with_dt(
            UnresolvedTerm::var("?s"),
            UnresolvedTerm::iri("http://schema.org/age"),
            UnresolvedTerm::var("?age"),
            xsd::INTEGER,
        );

        let lowered = lower_triple_pattern(&pattern, &encoder, &mut vars).unwrap();

        let DatatypeConstraint::Explicit(sid) = lowered.dtc.expect("should have dtc") else {
            panic!("should be Explicit");
        };
        assert_eq!(sid.namespace_code, 2);
        assert_eq!(sid.name.as_ref(), "integer");
    }

    #[test]
    fn test_lower_query() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        let mut ast = UnresolvedQuery::new(ParsedContext::new());
        ast.add_select("?s");
        ast.add_select("?name");
        ast.add_pattern(UnresolvedTriplePattern::new(
            UnresolvedTerm::var("?s"),
            UnresolvedTerm::iri("http://schema.org/name"),
            UnresolvedTerm::var("?name"),
        ));

        let query = lower_query(ast, &encoder, &mut vars, SelectMode::Many).unwrap();

        assert_eq!(query.output.projected_vars().unwrap().len(), 2);
        assert_eq!(query.patterns.len(), 1);
        assert_eq!(vars.len(), 2);
        assert!(matches!(query.output, QueryOutput::Select { .. }));
    }

    #[test]
    fn test_unknown_namespace_becomes_term_iri() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        // Unknown namespace IRIs are now lowered to Term::Iri (not an error).
        // Whether the IRI can be encoded is deferred to scan time, where
        // unknown IRIs simply produce no matches in that ledger.
        let term = UnresolvedTerm::iri("http://unknown.org/thing");
        let result = lower_term(&term, &encoder, &mut vars);

        assert!(result.is_ok());
        let lowered = result.unwrap();
        assert!(
            matches!(lowered, Term::Iri(ref iri) if iri.as_ref() == "http://unknown.org/thing")
        );
    }

    #[test]
    fn test_variable_deduplication() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();

        // Same variable used twice should get same VarId
        let term1 = UnresolvedTerm::var("?s");
        let term2 = UnresolvedTerm::var("?s");

        let lowered1 = lower_term(&term1, &encoder, &mut vars).unwrap();
        let lowered2 = lower_term(&term2, &encoder, &mut vars).unwrap();

        assert_eq!(lowered1, lowered2);
        assert_eq!(vars.len(), 1);
    }

    // ==========================================================================
    // Typed literal coercion tests
    // ==========================================================================

    #[test]
    fn test_coerce_string_to_integer() {
        let result = coerce_value_by_datatype(FlakeValue::String("42".to_string()), xsd::INTEGER);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), FlakeValue::Long(42));
    }

    #[test]
    fn test_coerce_string_to_bigint() {
        // String too large for i64
        let big_num = "99999999999999999999999999999";
        let result =
            coerce_value_by_datatype(FlakeValue::String(big_num.to_string()), xsd::INTEGER);
        assert!(result.is_ok());
        match result.unwrap() {
            FlakeValue::BigInt(bi) => {
                assert_eq!(bi.to_string(), big_num);
            }
            other => panic!("Expected BigInt, got {other:?}"),
        }
    }

    #[test]
    fn test_coerce_string_to_decimal_becomes_bigdecimal() {
        let result = coerce_value_by_datatype(
            FlakeValue::String("3.14159265358979323846".to_string()),
            xsd::DECIMAL,
        );
        assert!(result.is_ok());
        match result.unwrap() {
            FlakeValue::Decimal(bd) => {
                // Verify precision is preserved
                assert!(bd.to_string().starts_with("3.14159265358979"));
            }
            other => panic!("Expected Decimal, got {other:?}"),
        }
    }

    #[test]
    fn test_coerce_json_long_to_decimal_becomes_double() {
        // JSON numbers with xsd:decimal → Double (per policy)
        let result = coerce_value_by_datatype(FlakeValue::Long(42), xsd::DECIMAL);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), FlakeValue::Double(42.0));
    }

    #[test]
    fn test_coerce_string_to_double() {
        let result = coerce_value_by_datatype(FlakeValue::String("3.13".to_string()), xsd::DOUBLE);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), FlakeValue::Double(3.13));
    }

    #[test]
    fn test_coerce_string_to_boolean() {
        let result_true =
            coerce_value_by_datatype(FlakeValue::String("true".to_string()), xsd::BOOLEAN);
        assert_eq!(result_true.unwrap(), FlakeValue::Boolean(true));

        let result_false =
            coerce_value_by_datatype(FlakeValue::String("false".to_string()), xsd::BOOLEAN);
        assert_eq!(result_false.unwrap(), FlakeValue::Boolean(false));

        let result_one =
            coerce_value_by_datatype(FlakeValue::String("1".to_string()), xsd::BOOLEAN);
        assert_eq!(result_one.unwrap(), FlakeValue::Boolean(true));

        let result_zero =
            coerce_value_by_datatype(FlakeValue::String("0".to_string()), xsd::BOOLEAN);
        assert_eq!(result_zero.unwrap(), FlakeValue::Boolean(false));
    }

    // ==========================================================================
    // Incompatible type coercion errors
    // ==========================================================================

    #[test]
    fn test_coerce_number_to_string_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Long(42), xsd::STRING);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_double_to_string_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Double(3.13), xsd::STRING);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_boolean_to_string_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Boolean(true), xsd::STRING);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_number_to_boolean_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Long(1), xsd::BOOLEAN);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_double_to_boolean_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Double(1.0), xsd::BOOLEAN);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_non_integral_double_to_integer_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Double(3.13), xsd::INTEGER);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, ParseError::TypeCoercion(_)));
        assert!(err.to_string().contains("non-integer"));
    }

    #[test]
    fn test_coerce_integral_double_to_integer_succeeds() {
        let result = coerce_value_by_datatype(FlakeValue::Double(42.0), xsd::INTEGER);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), FlakeValue::Long(42));
    }

    #[test]
    fn test_coerce_boolean_to_numeric_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Boolean(true), xsd::INTEGER);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_number_to_temporal_errors() {
        let result = coerce_value_by_datatype(FlakeValue::Long(12345), xsd::DATE_TIME);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_invalid_string_to_integer_errors() {
        let result =
            coerce_value_by_datatype(FlakeValue::String("not-a-number".to_string()), xsd::INTEGER);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_invalid_string_to_decimal_errors() {
        let result =
            coerce_value_by_datatype(FlakeValue::String("not-a-number".to_string()), xsd::DECIMAL);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_invalid_string_to_boolean_errors() {
        let result =
            coerce_value_by_datatype(FlakeValue::String("maybe".to_string()), xsd::BOOLEAN);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), ParseError::TypeCoercion(_)));
    }

    #[test]
    fn test_coerce_passthrough_same_type() {
        // Already correct type - should pass through unchanged
        let result = coerce_value_by_datatype(FlakeValue::Long(42), xsd::INTEGER);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), FlakeValue::Long(42));

        let result2 =
            coerce_value_by_datatype(FlakeValue::String("hello".to_string()), xsd::STRING);
        assert!(result2.is_ok());
        assert_eq!(result2.unwrap(), FlakeValue::String("hello".to_string()));
    }

    // ==========================================================================
    // Inverse-transitive (^p+ / ^p*) property path lowering tests
    // ==========================================================================

    #[test]
    fn test_inverse_one_or_more() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ^ex:knows+ — inverse of one-or-more
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::OneOrMore(Box::new(
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/knows")),
        ))));
        let pattern = UnresolvedPattern::Path {
            subject: UnresolvedTerm::var("?s"),
            path,
            object: UnresolvedTerm::var("?o"),
        };

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::PropertyPath(pp) = &results[0] {
            assert!(matches!(pp.modifier, PathModifier::OneOrMore));
            // Subject/object are swapped: pp.subject = ?o, pp.object = ?s
            assert_eq!(pp.subject.as_var().map(|v| vars.name(v)), Some("?o"));
            assert_eq!(pp.object.as_var().map(|v| vars.name(v)), Some("?s"));
        } else {
            panic!("Expected PropertyPath, got {:?}", results[0]);
        }
    }

    #[test]
    fn test_inverse_zero_or_more() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ^ex:knows* — inverse of zero-or-more
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::ZeroOrMore(Box::new(
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/knows")),
        ))));
        let pattern = UnresolvedPattern::Path {
            subject: UnresolvedTerm::var("?s"),
            path,
            object: UnresolvedTerm::var("?o"),
        };

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::PropertyPath(pp) = &results[0] {
            assert!(matches!(pp.modifier, PathModifier::ZeroOrMore));
            // Subject/object swapped
            assert_eq!(pp.subject.as_var().map(|v| vars.name(v)), Some("?o"));
            assert_eq!(pp.object.as_var().map(|v| vars.name(v)), Some("?s"));
        } else {
            panic!("Expected PropertyPath, got {:?}", results[0]);
        }
    }

    // ==========================================================================
    // Sequence (/) property path lowering tests
    // ==========================================================================

    fn make_sequence_path(iris: &[&str]) -> UnresolvedPathExpr {
        UnresolvedPathExpr::Sequence(
            iris.iter()
                .map(|iri| UnresolvedPathExpr::Iri(Arc::from(*iri)))
                .collect(),
        )
    }

    fn make_path_pattern(
        subject: &str,
        path: UnresolvedPathExpr,
        object: &str,
    ) -> UnresolvedPattern {
        UnresolvedPattern::Path {
            subject: UnresolvedTerm::var(subject),
            path,
            object: UnresolvedTerm::var(object),
        }
    }

    fn extract_triple(pattern: &Pattern) -> &TriplePattern {
        match pattern {
            Pattern::Triple(tp) => tp,
            other => panic!("Expected Pattern::Triple, got {other:?}"),
        }
    }

    #[test]
    fn test_sequence_two_step() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        let path = make_sequence_path(&["http://example.org/friend", "http://example.org/name"]);
        let pattern = make_path_pattern("?s", path, "?name");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 2);

        // First triple: ?s --ex:friend--> ?__pp0
        let t0 = extract_triple(&results[0]);
        assert!(t0.s.is_var());
        assert_eq!(t0.p.as_iri(), Some("http://example.org/friend"));
        assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?__pp0"));

        // Second triple: ?__pp0 --ex:name--> ?name
        let t1 = extract_triple(&results[1]);
        assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert_eq!(t1.p.as_iri(), Some("http://example.org/name"));
        assert!(matches!(&t1.o, Term::Var(vid) if vars.name(*vid) == "?name"));

        assert_eq!(pp_counter, 1);
    }

    #[test]
    fn test_sequence_three_step() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        let path = make_sequence_path(&[
            "http://example.org/a",
            "http://example.org/b",
            "http://example.org/c",
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 3);

        // First: ?s --a--> ?__pp0
        let t0 = extract_triple(&results[0]);
        assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?__pp0"));

        // Second: ?__pp0 --b--> ?__pp1
        let t1 = extract_triple(&results[1]);
        assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert!(matches!(&t1.o, Term::Var(vid) if vars.name(*vid) == "?__pp1"));

        // Third: ?__pp1 --c--> ?o
        let t2 = extract_triple(&results[2]);
        assert_eq!(t2.s.as_var().map(|v| vars.name(v)), Some("?__pp1"));
        assert!(matches!(&t2.o, Term::Var(vid) if vars.name(*vid) == "?o"));

        assert_eq!(pp_counter, 2);
    }

    #[test]
    fn test_sequence_inverse_step() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ^ex:parent / ex:name
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/parent",
            )))),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
        ]);
        let pattern = make_path_pattern("?s", path, "?name");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 2);

        // First triple is inverse: ?__pp0 --ex:parent--> ?s (swapped)
        let t0 = extract_triple(&results[0]);
        assert_eq!(t0.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert_eq!(t0.p.as_iri(), Some("http://example.org/parent"));
        assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?s"));

        // Second triple is forward: ?__pp0 --ex:name--> ?name
        let t1 = extract_triple(&results[1]);
        assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert_eq!(t1.p.as_iri(), Some("http://example.org/name"));
    }

    #[test]
    fn test_sequence_all_inverse() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ^ex:a / ^ex:b
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/a",
            )))),
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/b",
            )))),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 2);

        // First: ?__pp0 --a--> ?s (swapped)
        let t0 = extract_triple(&results[0]);
        assert_eq!(t0.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?s"));

        // Second: ?o --b--> ?__pp0 (swapped)
        let t1 = extract_triple(&results[1]);
        assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?o"));
        assert!(matches!(&t1.o, Term::Var(vid) if vars.name(*vid) == "?__pp0"));
    }

    #[test]
    fn test_sequence_transitive_step_allowed() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ex:a+ / ex:b — transitive modifier inside sequence is allowed
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::OneOrMore(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/a",
            )))),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 2);

        // Step 0: PropertyPath(?s, a, +, ?__pp0)
        match &results[0] {
            Pattern::PropertyPath(pp) => {
                assert!(matches!(pp.modifier, PathModifier::OneOrMore));
                assert_eq!(pp.subject.as_var().map(|v| vars.name(v)), Some("?s"));
                assert_eq!(pp.single_predicate().unwrap().name_str(), "a");
                assert_eq!(pp.object.as_var().map(|v| vars.name(v)), Some("?__pp0"));
            }
            other => panic!("Expected PropertyPath, got {other:?}"),
        }

        // Step 1: Triple(?__pp0, b, ?o)
        let t1 = extract_triple(&results[1]);
        assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
        assert_eq!(t1.p.as_iri(), Some("http://example.org/b"));
        assert!(matches!(&t1.o, Term::Var(vid) if vars.name(*vid) == "?o"));
    }

    #[test]
    fn test_sequence_with_alternative_step_distributes() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // (ex:a|ex:b) / ex:c → Union([ a/c, b/c ])
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
            ]),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        // Should produce a single Union with 2 branches
        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);

            // Branch 0: a/c → Triple(?s, a, ?__pp0), Triple(?__pp0, c, ?o)
            assert_eq!(branches[0].len(), 2);
            let t0 = extract_triple(&branches[0][0]);
            assert_eq!(t0.s.as_var().map(|v| vars.name(v)), Some("?s"));
            assert_eq!(t0.p.as_iri(), Some("http://example.org/a"));
            assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?__pp0"));

            let t1 = extract_triple(&branches[0][1]);
            assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
            assert_eq!(t1.p.as_iri(), Some("http://example.org/c"));
            assert!(matches!(&t1.o, Term::Var(vid) if vars.name(*vid) == "?o"));

            // Branch 1: b/c → Triple(?s, b, ?__pp1), Triple(?__pp1, c, ?o)
            assert_eq!(branches[1].len(), 2);
            let t2 = extract_triple(&branches[1][0]);
            assert_eq!(t2.s.as_var().map(|v| vars.name(v)), Some("?s"));
            assert_eq!(t2.p.as_iri(), Some("http://example.org/b"));
            assert!(matches!(&t2.o, Term::Var(vid) if vars.name(*vid) == "?__pp1"));

            let t3 = extract_triple(&branches[1][1]);
            assert_eq!(t3.s.as_var().map(|v| vars.name(v)), Some("?__pp1"));
            assert_eq!(t3.p.as_iri(), Some("http://example.org/c"));
            assert!(matches!(&t3.o, Term::Var(vid) if vars.name(*vid) == "?o"));
        } else {
            panic!("Expected Pattern::Union, got {:?}", results[0]);
        }
    }

    // ==========================================================================
    // Sequence-in-Alternative property path lowering tests
    // ==========================================================================

    #[test]
    fn test_alternative_with_sequence_branches() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ex:friend/ex:name | ex:colleague/ex:name
        let path = UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Sequence(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/friend")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            ]),
            UnresolvedPathExpr::Sequence(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/colleague")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            ]),
        ]);
        let pattern = make_path_pattern("?s", path, "?name");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        // Should produce a single Union with 2 branches
        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);

            // Each branch should have 2 triple patterns (two-step chain)
            for (i, branch) in branches.iter().enumerate() {
                assert_eq!(
                    branch.len(),
                    2,
                    "Branch {} should have 2 triples, got {}",
                    i,
                    branch.len()
                );
                assert!(matches!(branch[0], Pattern::Triple(_)));
                assert!(matches!(branch[1], Pattern::Triple(_)));
            }

            // First branch: ?s --friend--> ?__pp0 --name--> ?name
            let t0 = extract_triple(&branches[0][0]);
            assert_eq!(t0.p.as_iri(), Some("http://example.org/friend"));
            assert!(matches!(&t0.o, Term::Var(vid) if vars.name(*vid) == "?__pp0"));
            let t1 = extract_triple(&branches[0][1]);
            assert_eq!(t1.s.as_var().map(|v| vars.name(v)), Some("?__pp0"));
            assert_eq!(t1.p.as_iri(), Some("http://example.org/name"));

            // Second branch: ?s --colleague--> ?__pp1 --name--> ?name
            let t2 = extract_triple(&branches[1][0]);
            assert_eq!(t2.p.as_iri(), Some("http://example.org/colleague"));
            assert!(matches!(&t2.o, Term::Var(vid) if vars.name(*vid) == "?__pp1"));
            let t3 = extract_triple(&branches[1][1]);
            assert_eq!(t3.s.as_var().map(|v| vars.name(v)), Some("?__pp1"));
            assert_eq!(t3.p.as_iri(), Some("http://example.org/name"));
        } else {
            panic!("Expected Union, got {:?}", results[0]);
        }

        assert_eq!(pp_counter, 2);
    }

    #[test]
    fn test_alternative_mixed_simple_and_sequence() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ex:name | ex:friend/ex:name — one simple IRI, one sequence
        let path = UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            UnresolvedPathExpr::Sequence(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/friend")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            ]),
        ]);
        let pattern = make_path_pattern("?s", path, "?val");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);
            // First: simple IRI → 1 triple
            assert_eq!(branches[0].len(), 1);
            assert!(matches!(branches[0][0], Pattern::Triple(_)));
            // Second: sequence → 2 triples
            assert_eq!(branches[1].len(), 2);
            assert!(matches!(branches[1][0], Pattern::Triple(_)));
            assert!(matches!(branches[1][1], Pattern::Triple(_)));
        } else {
            panic!("Expected Union, got {:?}", results[0]);
        }

        assert_eq!(pp_counter, 1);
    }

    #[test]
    fn test_alternative_with_three_way_sequence() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // ex:name | ex:friend/ex:name | ^ex:colleague
        let path = UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            UnresolvedPathExpr::Sequence(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/friend")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/name")),
            ]),
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/colleague",
            )))),
        ]);
        let pattern = make_path_pattern("?s", path, "?val");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 3);
            // Branch 0: simple IRI → 1 triple
            assert_eq!(branches[0].len(), 1);
            // Branch 1: sequence → 2 triples
            assert_eq!(branches[1].len(), 2);
            // Branch 2: inverse → 1 triple
            assert_eq!(branches[2].len(), 1);
        } else {
            panic!("Expected Union, got {:?}", results[0]);
        }
    }

    // ==========================================================================
    // Alternative-in-Sequence distribution tests
    // ==========================================================================

    #[test]
    fn test_sequence_with_middle_alternative() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // a / (b|c) / d → Union([ a/b/d, a/c/d ])
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
            ]),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/d")),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);

            // Each branch should be a 3-step chain (3 triples, 2 join vars)
            for (i, branch) in branches.iter().enumerate() {
                assert_eq!(branch.len(), 3, "Branch {i} should have 3 triple patterns");
                for (j, pat) in branch.iter().enumerate() {
                    assert!(
                        matches!(pat, Pattern::Triple(_)),
                        "Branch {i} pattern {j} should be Triple"
                    );
                }
            }

            // Branch 0 middle step should use predicate b
            let t0_mid = extract_triple(&branches[0][1]);
            assert_eq!(t0_mid.p.as_iri(), Some("http://example.org/b"));

            // Branch 1 middle step should use predicate c
            let t1_mid = extract_triple(&branches[1][1]);
            assert_eq!(t1_mid.p.as_iri(), Some("http://example.org/c"));
        } else {
            panic!("Expected Pattern::Union, got {:?}", results[0]);
        }
    }

    #[test]
    fn test_sequence_with_multiple_alternatives() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // (a|b) / (c|d) → Union([ a/c, a/d, b/c, b/d ])
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
            ]),
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/d")),
            ]),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 4);

            // Each branch should be a 2-step chain
            for (i, branch) in branches.iter().enumerate() {
                assert_eq!(branch.len(), 2, "Branch {i} should have 2 triples");
            }

            // Verify the 4 combinations: a/c, a/d, b/c, b/d
            let combos: Vec<(String, String)> = branches
                .iter()
                .map(|branch| {
                    let t0 = extract_triple(&branch[0]);
                    let t1 = extract_triple(&branch[1]);
                    let p0 = match &t0.p {
                        Ref::Iri(iri) => iri.to_string(),
                        _ => panic!("Expected IRI"),
                    };
                    let p1 = match &t1.p {
                        Ref::Iri(iri) => iri.to_string(),
                        _ => panic!("Expected IRI"),
                    };
                    (p0, p1)
                })
                .collect();

            assert_eq!(
                combos[0],
                ("http://example.org/a".into(), "http://example.org/c".into())
            );
            assert_eq!(
                combos[1],
                ("http://example.org/a".into(), "http://example.org/d".into())
            );
            assert_eq!(
                combos[2],
                ("http://example.org/b".into(), "http://example.org/c".into())
            );
            assert_eq!(
                combos[3],
                ("http://example.org/b".into(), "http://example.org/d".into())
            );
        } else {
            panic!("Expected Pattern::Union, got {:?}", results[0]);
        }

        // 4 branches × 1 join var each = 4 join vars total
        assert_eq!(pp_counter, 4);
    }

    #[test]
    fn test_sequence_alternative_with_inverse() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // (a|^b) / c → Union([ a/c, ^b/c ])
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
                UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                    "http://example.org/b",
                )))),
            ]),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);

            // Branch 0: a/c → Triple(?s, a, ?__pp0), Triple(?__pp0, c, ?o)
            let t0 = extract_triple(&branches[0][0]);
            assert_eq!(t0.s.as_var().map(|v| vars.name(v)), Some("?s"));
            assert_eq!(t0.p.as_iri(), Some("http://example.org/a"));

            // Branch 1: ^b/c → Triple(?__pp1, b, ?s), Triple(?__pp1, c, ?o)
            // Inverse swaps: subject=next(?__pp1), object=prev(?s)
            let t2 = extract_triple(&branches[1][0]);
            assert_eq!(t2.s.as_var().map(|v| vars.name(v)), Some("?__pp1"));
            assert_eq!(t2.p.as_iri(), Some("http://example.org/b"));
            assert!(matches!(&t2.o, Term::Var(vid) if vars.name(*vid) == "?s"));
        } else {
            panic!("Expected Pattern::Union, got {:?}", results[0]);
        }
    }

    #[test]
    fn test_sequence_expansion_limit() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // Build a sequence with 7 alternative steps, each with 2 choices:
        // 2^7 = 128 > 64 limit
        let steps: Vec<UnresolvedPathExpr> = (0..7)
            .map(|i| {
                UnresolvedPathExpr::Alternative(vec![
                    UnresolvedPathExpr::Iri(Arc::from(format!("http://example.org/a{i}").as_str())),
                    UnresolvedPathExpr::Iri(Arc::from(format!("http://example.org/b{i}").as_str())),
                ])
            })
            .collect();
        let path = UnresolvedPathExpr::Sequence(steps);
        let pattern = make_path_pattern("?s", path, "?o");

        let result = lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter);

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("expands to 128") && err.contains("limit 64"),
            "Unexpected error: {err}",
        );
    }

    #[test]
    fn test_sequence_distributed_bag_semantics() {
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        // (a|a) / c — both alternatives are the same IRI
        // Distribution is syntactic, so we still get 2 branches
        let path = UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            ]),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
        ]);
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            // Syntactic distribution: 2 branches even though both use same predicate
            assert_eq!(branches.len(), 2);
            for branch in branches {
                assert_eq!(branch.len(), 2);
            }
        } else {
            panic!("Expected Pattern::Union, got {:?}", results[0]);
        }
    }

    // ==========================================================================
    // Inverse of complex paths — rewrite tests
    // ==========================================================================

    #[test]
    fn test_rewrite_inverse_of_sequence() {
        // ^(a/b) → Sequence([^b, ^a])
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Sequence(steps) => {
                assert_eq!(steps.len(), 2);
                // First step: ^b (reversed order)
                match &steps[0] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/b");
                        }
                        other => panic!("Expected Iri inside Inverse, got {other:?}"),
                    },
                    other => panic!("Expected Inverse, got {other:?}"),
                }
                // Second step: ^a
                match &steps[1] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/a");
                        }
                        other => panic!("Expected Iri inside Inverse, got {other:?}"),
                    },
                    other => panic!("Expected Inverse, got {other:?}"),
                }
            }
            other => panic!("Expected Sequence, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_inverse_of_alternative() {
        // ^(a|b) → Alternative([^a, ^b])
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Alternative(branches) => {
                assert_eq!(branches.len(), 2);
                // Order preserved: ^a, ^b
                match &branches[0] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/a");
                        }
                        other => panic!("Expected Iri, got {other:?}"),
                    },
                    other => panic!("Expected Inverse, got {other:?}"),
                }
                match &branches[1] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/b");
                        }
                        other => panic!("Expected Iri, got {other:?}"),
                    },
                    other => panic!("Expected Inverse, got {other:?}"),
                }
            }
            other => panic!("Expected Alternative, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_inverse_of_three_step_sequence() {
        // ^(a/b/c) → Sequence([^c, ^b, ^a])
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Sequence(steps) => {
                assert_eq!(steps.len(), 3);
                // Reversed: c, b, a
                let expected = [
                    "http://example.org/c",
                    "http://example.org/b",
                    "http://example.org/a",
                ];
                for (i, exp_iri) in expected.iter().enumerate() {
                    match &steps[i] {
                        UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                            UnresolvedPathExpr::Iri(iri) => assert_eq!(iri.as_ref(), *exp_iri),
                            other => panic!("Step {i}: expected Iri, got {other:?}"),
                        },
                        other => panic!("Step {i}: expected Inverse, got {other:?}"),
                    }
                }
            }
            other => panic!("Expected Sequence, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_inverse_nested_sequence_with_alternative() {
        // ^(a/(b|c)) → Sequence([Alternative([^b, ^c]), ^a])
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Alternative(vec![
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
                UnresolvedPathExpr::Iri(Arc::from("http://example.org/c")),
            ]),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Sequence(steps) => {
                assert_eq!(steps.len(), 2);
                // First step: Alternative([^b, ^c]) — recursive rewrite of ^(b|c)
                match &steps[0] {
                    UnresolvedPathExpr::Alternative(branches) => {
                        assert_eq!(branches.len(), 2);
                        assert!(matches!(&branches[0], UnresolvedPathExpr::Inverse(inner)
                            if matches!(inner.as_ref(), UnresolvedPathExpr::Iri(iri)
                                if iri.as_ref() == "http://example.org/b")));
                        assert!(matches!(&branches[1], UnresolvedPathExpr::Inverse(inner)
                            if matches!(inner.as_ref(), UnresolvedPathExpr::Iri(iri)
                                if iri.as_ref() == "http://example.org/c")));
                    }
                    other => panic!("Expected Alternative, got {other:?}"),
                }
                // Second step: ^a
                assert!(matches!(&steps[1], UnresolvedPathExpr::Inverse(inner)
                    if matches!(inner.as_ref(), UnresolvedPathExpr::Iri(iri)
                        if iri.as_ref() == "http://example.org/a")));
            }
            other => panic!("Expected Sequence, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_double_inverse_cancels() {
        // ^(^a) → Iri(a)
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Inverse(Box::new(
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
        ))));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Iri(iri) => {
                assert_eq!(iri.as_ref(), "http://example.org/a");
            }
            other => panic!("Expected Iri (double-inverse cancelled), got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_double_inverse_in_sequence() {
        // ^(^a/b) → Sequence([^b, a])
        // The step ^a becomes Inverse(Inverse(a)) which cancels to a
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/a",
            )))),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Sequence(steps) => {
                assert_eq!(steps.len(), 2);
                // First step: ^b (b was second, reversed to first, then inverted)
                match &steps[0] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/b");
                        }
                        other => panic!("Expected Iri inside Inverse, got {other:?}"),
                    },
                    other => panic!("Expected Inverse for step 0, got {other:?}"),
                }
                // Second step: a (^a was first, reversed to second, ^(^a) cancels to a)
                match &steps[1] {
                    UnresolvedPathExpr::Iri(iri) => {
                        assert_eq!(iri.as_ref(), "http://example.org/a");
                    }
                    other => {
                        panic!("Expected Iri (double-inverse cancelled) for step 1, got {other:?}")
                    }
                }
            }
            other => panic!("Expected Sequence, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_double_inverse_in_alternative() {
        // ^(a|^b) → Alternative([^a, b])
        // The branch ^b becomes Inverse(Inverse(b)) which cancels to b
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
                "http://example.org/b",
            )))),
        ])));
        let rewritten = rewrite_inverse_of_complex(&path).expect("should rewrite");
        match rewritten {
            UnresolvedPathExpr::Alternative(branches) => {
                assert_eq!(branches.len(), 2);
                // First branch: ^a
                match &branches[0] {
                    UnresolvedPathExpr::Inverse(inner) => match inner.as_ref() {
                        UnresolvedPathExpr::Iri(iri) => {
                            assert_eq!(iri.as_ref(), "http://example.org/a");
                        }
                        other => panic!("Expected Iri inside Inverse, got {other:?}"),
                    },
                    other => panic!("Expected Inverse for branch 0, got {other:?}"),
                }
                // Second branch: b (double-inverse cancelled)
                match &branches[1] {
                    UnresolvedPathExpr::Iri(iri) => {
                        assert_eq!(iri.as_ref(), "http://example.org/b");
                    }
                    other => panic!(
                        "Expected Iri (double-inverse cancelled) for branch 1, got {other:?}"
                    ),
                }
            }
            other => panic!("Expected Alternative, got {other:?}"),
        }
    }

    #[test]
    fn test_rewrite_no_change_for_simple_inverse() {
        // ^a → None (handled by existing code)
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Iri(Arc::from(
            "http://example.org/a",
        ))));
        assert!(rewrite_inverse_of_complex(&path).is_none());
    }

    #[test]
    fn test_rewrite_no_change_for_inverse_transitive() {
        // ^(a+) → None (handled by existing code)
        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::OneOrMore(Box::new(
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
        ))));
        assert!(rewrite_inverse_of_complex(&path).is_none());
    }

    // ==========================================================================
    // Inverse of complex paths — end-to-end lowering tests
    // ==========================================================================

    #[test]
    fn test_inverse_of_sequence_lowered() {
        // ^(a/b) with s=?s, o=?o:
        // Rewrite: Sequence([^b, ^a])
        // Step 0: ^b → Triple(?pp0, b, ?s) (inverse swaps prev/next)
        // Step 1: ^a → Triple(?o, a, ?pp0) (inverse swaps prev/next)
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Sequence(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ])));
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 2);

        // Step 0: ^b — Triple(?pp0, b, ?s) [inverse swaps]
        let tp0 = extract_triple(&results[0]);
        assert_eq!(tp0.p.as_iri(), Some("http://example.org/b"));
        // Inverse: subject = next (?pp0), object = prev (?s)
        assert!(matches!(&tp0.o, Term::Var(vid) if vars.name(*vid) == "?s"));

        // Step 1: ^a — Triple(?o, a, ?pp0) [inverse swaps]
        let tp1 = extract_triple(&results[1]);
        assert_eq!(tp1.p.as_iri(), Some("http://example.org/a"));
        assert_eq!(tp1.s.as_var().map(|v| vars.name(v)), Some("?o"));
    }

    #[test]
    fn test_inverse_of_alternative_lowered() {
        // ^(a|b) with s=?s, o=?o:
        // Rewrite: Alternative([^a, ^b])
        // → Union([[Triple(?o, a, ?s)], [Triple(?o, b, ?s)]])
        let encoder = test_encoder();
        let mut vars = VarRegistry::new();
        let mut pp_counter: u32 = 0;

        let path = UnresolvedPathExpr::Inverse(Box::new(UnresolvedPathExpr::Alternative(vec![
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/a")),
            UnresolvedPathExpr::Iri(Arc::from("http://example.org/b")),
        ])));
        let pattern = make_path_pattern("?s", path, "?o");

        let results =
            lower_unresolved_pattern(&pattern, &encoder, &mut vars, &mut pp_counter).unwrap();

        assert_eq!(results.len(), 1);
        if let Pattern::Union(branches) = &results[0] {
            assert_eq!(branches.len(), 2);
            // Each branch: single triple with s/o swapped (inverse)
            for branch in branches {
                assert_eq!(branch.len(), 1);
                let tp = extract_triple(&branch[0]);
                // Inverse: subject = ?o, object = ?s
                assert_eq!(tp.s.as_var().map(|v| vars.name(v)), Some("?o"));
                assert!(matches!(&tp.o, Term::Var(vid) if vars.name(*vid) == "?s"));
            }
            // Branch 0 predicate: a
            let tp0 = extract_triple(&branches[0][0]);
            assert_eq!(tp0.p.as_iri(), Some("http://example.org/a"));
            // Branch 1 predicate: b
            let tp1 = extract_triple(&branches[1][0]);
            assert_eq!(tp1.p.as_iri(), Some("http://example.org/b"));
        } else {
            panic!("Expected Union, got {:?}", results[0]);
        }
    }

    #[test]
    fn unknown_function_hints_point_at_bound() {
        for name in [
            "!bound",
            "nil?",
            "not-bound",
            "notbound",
            "unbound",
            "missing?",
        ] {
            let hint = unknown_function_hint(name);
            assert!(
                hint.contains("bound") && hint.contains("not-exists"),
                "expected hint for {name:?} to mention `bound` and `not-exists`, got: {hint:?}"
            );
        }
    }

    #[test]
    fn unknown_function_hint_for_bang_prefix_points_at_not() {
        // Bare `!` and arbitrary `!something` both fall through to the
        // generic logical-negation hint — `!` is the natural typo for
        // SPARQL `!`-style negation like `(! (= ?age 18))`, NOT a typo for
        // `(! (bound ?p))`, so we don't push users toward an unbound-test
        // they didn't ask for.
        for name in ["!", "!foo", "!(= ?x 1)"] {
            let hint = unknown_function_hint(name);
            assert!(
                hint.contains("not") && !hint.contains("bound"),
                "expected {name:?} hint to mention `not` (no `bound`), got: {hint:?}"
            );
        }
    }

    #[test]
    fn unknown_function_hint_for_explicit_bound_attempts() {
        // Tokens that *imply* an unbound test should get the bound/not-exists
        // hint, not the generic negation hint.
        let hint = unknown_function_hint("!bound");
        assert!(
            hint.contains("bound") && hint.contains("not-exists"),
            "expected !bound hint to mention bound + not-exists, got: {hint:?}"
        );
    }

    #[test]
    fn unknown_function_hint_empty_for_unrelated_names() {
        assert_eq!(unknown_function_hint("frobnicate"), "");
        assert_eq!(unknown_function_hint("strlen2"), "");
    }
}
