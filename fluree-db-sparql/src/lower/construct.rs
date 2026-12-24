//! CONSTRUCT query lowering.
//!
//! Converts SPARQL CONSTRUCT queries to `Query` with template patterns,
//! supporting both explicit templates and the `CONSTRUCT WHERE { ... }` shorthand.

use std::sync::Arc;

use crate::ast::annotation::{AnnotationVerb, ReifierId};
use crate::ast::query::{ConstructQuery, ConstructTemplate, SelectClause, SelectVariables};
use crate::ast::term::QuotedTriple;
use crate::ast::{GraphName, SubjectTerm, Term, TripleTerm};

use fluree_db_query::ir::triple::{Ref, Term as IrTerm, TriplePattern};
use fluree_db_query::ir::{
    ConstructTemplate as QueryConstructTemplate, Pattern, Query, QueryOutput,
};
use fluree_db_query::parse::encode::IriEncoder;

use super::select::BaseModifiers;
use super::{post_values_then, LowerError, LoweringContext, Result};

impl<E: IriEncoder> LoweringContext<'_, E> {
    /// Lower a CONSTRUCT query to a Query.
    pub(super) fn lower_construct(&mut self, construct: &ConstructQuery) -> Result<Query> {
        // Lower WHERE clause patterns
        let mut patterns = self.lower_graph_pattern(&construct.where_clause.pattern)?;

        // Lower the template. For the "CONSTRUCT WHERE { ... }" shorthand the
        // WHERE clause's triples (and their edge annotations) are the template.
        let mut construct_template = match &construct.template {
            Some(template) => self.lower_construct_template(template)?,
            None => self.extract_template_from_patterns(&patterns),
        };

        // Template blank nodes (`[ ]`, `_:a`, and the desugared cells of an RDF
        // collection `( ... )`) lower to variables whose registry name keeps the
        // `_:` prefix the term lowerer assigns. Ordinary query variables are
        // `?`-prefixed and stable Fluree blank ids (`_:fdb-...`) lower to
        // constants, so this prefix uniquely marks template blank nodes. The
        // WHERE clause never binds them, so the output path mints a fresh blank
        // node per solution for each (see `ConstructTemplate::bnode_vars`).
        //
        // The shorthand's template is its WHERE clause, where an anonymous
        // reifier (`{| |}`, a bare `~`) is a blank node too.
        construct_template.bnode_vars = construct_template
            .var_iter()
            .filter(|&v| {
                self.vars.try_name(v).is_some_and(|name| {
                    name.starts_with("_:") || super::annotation::is_anonymous_reifier(name)
                })
            })
            .collect();

        // Solution modifiers. GROUP BY, HAVING and an aggregate ORDER BY group
        // the level (§18.2.4.1): the template is then instantiated once per
        // group that passes HAVING. The level lowers like a SELECT level that
        // projects nothing.
        let select = SelectClause {
            modifier: None,
            variables: SelectVariables::Explicit(Vec::new()),
            span: construct.span,
        };
        let values = self.lower_trailing_values(construct.values.as_deref(), &mut patterns)?;
        let level = self.lower_select_level(
            &select,
            &construct.modifiers,
            &mut patterns,
            values.as_ref(),
        )?;
        let post_values = post_values_then(values, level.binds, &mut patterns);
        let BaseModifiers {
            limit,
            offset,
            ordering,
            order_binds,
            // Lowered into `order_binds` with the level; always empty here.
            deferred_order_exprs: _,
        } = level.base;

        if let Some(grouping) = &level.grouping {
            construct_template.unbind_outside_group_row(grouping, self.vars);
        }
        construct_template.mark_list_entries(&patterns, self.vars);

        let ctx = self.build_jsonld_context()?;
        let ctx_val = self.build_jsonld_context_value();

        Ok(Query {
            context: ctx,
            orig_context: Some(ctx_val),
            output: QueryOutput::Construct(construct_template),
            patterns,
            reasoning: self.reasoning_config()?,
            grouping: level.grouping,
            ordering,
            order_binds,
            limit,
            offset,
            post_values,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        })
    }

    /// Lower a CONSTRUCT template: its triples, the `GRAPH` block each sits
    /// in, and RDF 1.2 annotations, written as an annotation tail
    /// (`?s ?p ?o ~ ?r {| ... |}`) or as `?r rdf:reifies <<( ?s ?p ?o )>>`.
    fn lower_construct_template(
        &mut self,
        template: &ConstructTemplate,
    ) -> Result<QueryConstructTemplate> {
        let mut out = QueryConstructTemplate::new(Vec::with_capacity(template.triples.len()));
        let reifies = self.encoder.encode_ref(fluree_vocab::rdf::REIFIES);
        for (i, tp) in template.triples.iter().enumerate() {
            let graph = match template.graph(i) {
                Some(GraphName::Iri(iri)) => Some(Ref::Iri(Arc::from(self.expand_iri(iri)?))),
                Some(GraphName::Var(v)) => Some(self.lower_var_ref(v)),
                None => None,
            };
            let s = match &tp.subject {
                SubjectTerm::QuotedTriple(qt) => {
                    self.construct_reified_triple(qt, &graph, &mut out)?
                }
                other => self.lower_subject(other)?,
            };
            let p = self.lower_predicate(&tp.predicate)?;

            // `?r rdf:reifies <<( s p o )>>`: the triple term is the reified
            // triple, not asserted, and `?r` its reifier.
            if let Term::TripleTerm(term) = &tp.object {
                if p == reifies && tp.annotation.is_none() {
                    let reified = self.construct_term_pattern(term, &mut out)?;
                    let triple = out.push_reified_pattern(reified, graph.clone());
                    out.push_reification(triple, s);
                    continue;
                }
            }

            // Carry the declared datatype into the template.
            // `lower_triple_pattern` ends at `TriplePattern::new(s, p, o)`,
            // which leaves `dtc: None` — fine for a WHERE pattern, where the
            // constraint would change what matches, but a CONSTRUCT template
            // is written, not matched. A datalog rule head reads this template
            // and falls back to a datatype guessed from the value when `dtc`
            // is absent, so `"2024-01-01"^^xsd:date` in a rule head stored
            // `xsd:string`: `DATATYPE()` said string and `YEAR()` was unbound,
            // while the identical head written in JSON-LD stored a real date.
            let (o, dtc) = self.construct_object(&tp.object, &graph, &mut out)?;
            let edge = out.push_pattern(TriplePattern { s, p, o, dtc }, graph.clone());
            let Some(annotation) = &tp.annotation else {
                continue;
            };
            for unit in &annotation.units {
                let reifier = match &unit.reifier {
                    Some(ReifierId::BlankNode(b)) => {
                        self.lower_subject(&SubjectTerm::BlankNode(b.clone()))?
                    }
                    // A bare `~` or anonymous `{| |}`: a fresh blank node per
                    // solution, like `[ ]`.
                    None => Ref::Var(self.fresh_blank_node_var()),
                    other => self.lower_reifier_id(other.as_ref())?,
                };
                out.push_reification(edge, reifier.clone());
                for entry in unit.block.iter().flat_map(|b| &b.entries) {
                    let AnnotationVerb::Simple(pred) = &entry.verb else {
                        return Err(LowerError::not_implemented(
                            "a property path in a CONSTRUCT template annotation",
                            entry.span,
                        ));
                    };
                    let p = self.lower_predicate(pred)?;
                    let (o, dtc) = self.construct_object(&entry.object, &graph, &mut out)?;
                    out.push_pattern(
                        TriplePattern {
                            s: reifier.clone(),
                            p,
                            o,
                            dtc,
                        },
                        graph.clone(),
                    );
                }
            }
        }
        Ok(out)
    }

    /// A template's reified triple `<< s p o ~ r? >>`: its reifier (a fresh
    /// blank node per solution when it names none), which reifies `s p o`
    /// without asserting it.
    fn construct_reified_triple(
        &mut self,
        qt: &QuotedTriple,
        graph: &Option<Ref>,
        out: &mut QueryConstructTemplate,
    ) -> Result<Ref> {
        let reifier = match qt.reifier.as_ref().and_then(|r| r.id.as_ref()) {
            Some(ReifierId::BlankNode(b)) => {
                self.lower_subject(&SubjectTerm::BlankNode(b.clone()))?
            }
            None => Ref::Var(self.fresh_blank_node_var()),
            other => self.lower_reifier_id(other)?,
        };
        let s = match &*qt.subject {
            SubjectTerm::QuotedTriple(inner) => self.construct_reified_triple(inner, graph, out)?,
            other => self.lower_subject(other)?,
        };
        let p = self.lower_predicate(&qt.predicate)?;
        let (o, dtc) = self.construct_object(&qt.object, graph, out)?;
        let triple = out.push_reified_pattern(TriplePattern { s, p, o, dtc }, graph.clone());
        out.push_reification(triple, reifier.clone());
        Ok(reifier)
    }

    /// A template object, with a reified triple standing for its reifier.
    fn construct_object(
        &mut self,
        object: &Term,
        graph: &Option<Ref>,
        out: &mut QueryConstructTemplate,
    ) -> Result<(IrTerm, Option<fluree_db_core::DatatypeConstraint>)> {
        match object {
            Term::QuotedTriple(qt) => Ok((
                IrTerm::from(self.construct_reified_triple(qt, graph, out)?),
                None,
            )),
            Term::TripleTerm(tt) => {
                let pattern = self.construct_term_pattern(tt, out)?;
                let var = self
                    .vars
                    .get_or_insert(&format!("?#__tt_{}", self.vars.len()));
                out.push_term_template(var, pattern);
                Ok((IrTerm::Var(var), None))
            }
            other => self.lower_object_with_constraint(other),
        }
    }

    /// A template triple term's triple; a nested term becomes a term
    /// template first.
    fn construct_term_pattern(
        &mut self,
        term: &TripleTerm,
        out: &mut QueryConstructTemplate,
    ) -> Result<TriplePattern> {
        let s = self.lower_subject(&term.subject)?;
        let p = self.lower_predicate(&term.predicate)?;
        let (o, dtc) = self.construct_object(&term.object, &None, out)?;
        Ok(TriplePattern { s, p, o, dtc })
    }

    /// Extract the CONSTRUCT WHERE shorthand's template from the lowered WHERE
    /// patterns: every triple, and each edge annotation's link and body.
    fn extract_template_from_patterns(&self, patterns: &[Pattern]) -> QueryConstructTemplate {
        let mut out = QueryConstructTemplate::new(Vec::new());
        self.collect_triples(patterns, &mut out);
        out
    }

    /// Recursively collect triple patterns from nested pattern structures.
    fn collect_triples(&self, patterns: &[Pattern], out: &mut QueryConstructTemplate) {
        for pattern in patterns {
            match pattern {
                Pattern::Triple(tp) => {
                    out.push_pattern(tp.clone(), None);
                }
                Pattern::Optional(inner)
                | Pattern::Minus(inner)
                | Pattern::Exists(inner)
                | Pattern::NotExists(inner) => self.collect_triples(inner, out),
                Pattern::Union(branches) => {
                    for branch in branches {
                        self.collect_triples(branch, out);
                    }
                }
                Pattern::EdgeAnnotation {
                    edge,
                    annotation,
                    body,
                    ..
                } => {
                    let triple = out.push_pattern(edge.clone(), None);
                    out.push_reification(triple, annotation.clone());
                    self.collect_triples(body, out);
                }
                // Filters, Binds, Values, PropertyPaths, Subqueries, IndexSearch, Service, and R2rml don't contribute template triples
                Pattern::Filter(_)
                | Pattern::ListView(_)
                | Pattern::Bind { .. }
                | Pattern::Unwind { .. }
                | Pattern::Values { .. }
                | Pattern::PropertyPath(_)
                | Pattern::TermComponents(_)
                | Pattern::ShortestPath(_)
                | Pattern::Subquery(_)
                | Pattern::Lookup(_)
                | Pattern::IndexSearch(_)
                | Pattern::VectorSearch(_)
                | Pattern::Graph { .. }
                | Pattern::Service(_)
                | Pattern::R2rml(_)
                | Pattern::GeoSearch(_)
                | Pattern::S2Search(_)
                | Pattern::DefaultGraphSource { .. } => {}
            }
        }
    }
}
