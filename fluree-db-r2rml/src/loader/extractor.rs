//! R2RML mapping extractor
//!
//! Extracts TriplesMap definitions from a Graph IR.

use std::collections::{HashMap, HashSet};

use fluree_graph_ir::{Graph, Term, Triple};

use crate::error::{R2rmlError, R2rmlResult};
use crate::mapping::{
    ConstantValue, GraphMap, IriEscape, JoinCondition, LogicalTable, ObjectMap, PredicateMap,
    PredicateObjectMap, RefObjectMap, SubjectMap, TableKeys, TermType, TriplesMap,
};
use crate::vocab::R2RML;

/// `f:key`, as the property an error names.
const F_KEY: &str = "f:key";

/// Extracts R2RML mappings from a Graph IR
pub struct MappingExtractor<'a> {
    /// The source graph
    graph: &'a Graph,
    /// Index: subject → triples with that subject
    by_subject: HashMap<&'a str, Vec<&'a Triple>>,
}

impl<'a> MappingExtractor<'a> {
    /// Create a new extractor for the given graph
    pub fn new(graph: &'a Graph) -> Self {
        // Build subject index
        let mut by_subject: HashMap<&str, Vec<&Triple>> = HashMap::new();
        for triple in graph.iter() {
            if let Some(subj) = triple.s.as_iri() {
                by_subject.entry(subj).or_default().push(triple);
            } else if let Some(blank) = triple.s.as_blank() {
                // Use blank node's ntriples form as key
                by_subject.entry(blank.as_str()).or_default().push(triple);
            }
        }

        Self { graph, by_subject }
    }

    /// Extract all TriplesMap definitions from the graph
    pub fn extract_all(&self) -> R2rmlResult<Vec<TriplesMap>> {
        let mut triples_maps = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();

        // Find all subjects that are rdf:type rr:TriplesMap
        for triple in self.graph.iter() {
            if triple.p.as_iri() == Some(R2RML::RDF_TYPE)
                && triple.o.as_iri() == Some(R2RML::TRIPLES_MAP)
            {
                if let Some(subj_iri) = triple.s.as_iri() {
                    // Each TriplesMap IRI is extracted exactly once. A repeated
                    // `a rr:TriplesMap` triple for an already-extracted subject is
                    // harmless redundancy and is skipped here.
                    if !seen.insert(subj_iri) {
                        continue;
                    }

                    // Hardening: a single TriplesMap IRI must carry exactly one
                    // logical table and one subject map. More than one means two
                    // or more `rr:TriplesMap` definitions collapsed onto the same
                    // IRI (classically: idiomatic relative `<#fragment>` subjects
                    // resolved against `@base` to the same IRI) and silently
                    // merged into first-wins table/subject + union-of-POMs data.
                    // Reject the collision loudly instead of returning
                    // plausible-but-wrong triples.
                    self.ensure_no_collision(subj_iri)?;

                    let tm = self.extract_triples_map(subj_iri)?;
                    triples_maps.push(tm);
                }
            }
        }

        self.ensure_keys_on_logical_tables(&triples_maps)?;

        Ok(triples_maps)
    }

    /// Refuse an `f:key` anywhere but on a triples map's logical table: it
    /// says nothing there, and a key the author meant for a table but wrote
    /// on its subject map (say) would otherwise be dropped without a word.
    fn ensure_keys_on_logical_tables(&self, triples_maps: &[TriplesMap]) -> R2rmlResult<()> {
        let logical_tables: HashSet<&str> = triples_maps
            .iter()
            .flat_map(|tm| self.get_triples_for_subject(&tm.iri))
            .filter(|t| t.p.as_iri() == Some(R2RML::LOGICAL_TABLE))
            .filter_map(|t| node_key(&t.o))
            .collect();
        for triple in self.graph.iter() {
            if triple.p.as_iri() != Some(fluree_vocab::fluree::KEY) {
                continue;
            }
            if !node_key(&triple.s).is_some_and(|k| logical_tables.contains(k)) {
                return Err(R2rmlError::InvalidValue {
                    property: F_KEY.to_string(),
                    message: format!(
                        "f:key on {}, which is not the logical table of any triples map. \
                         Declare a key on the rr:logicalTable node: \
                         rr:logicalTable [ rr:tableName \"...\" ; f:key ( \"column\" ) ].",
                        describe_term(&triple.s)
                    ),
                });
            }
        }
        Ok(())
    }

    /// Reject a TriplesMap IRI that carries more than one logical table or
    /// subject map — the signature of two `rr:TriplesMap` subjects colliding to
    /// the same IRI and being merged.
    fn ensure_no_collision(&self, tm_iri: &str) -> R2rmlResult<()> {
        let triples = self.get_triples_for_subject(tm_iri);

        let table_count = triples
            .iter()
            .filter(|t| t.p.as_iri() == Some(R2RML::LOGICAL_TABLE))
            .count();
        let subject_count = triples
            .iter()
            .filter(|t| t.p.as_iri() == Some(R2RML::SUBJECT_MAP))
            .count();

        if table_count > 1 || subject_count > 1 {
            return Err(R2rmlError::DuplicateTriplesMap(format!(
                "{tm_iri} (found {table_count} rr:logicalTable and {subject_count} rr:subjectMap \
                 definitions). Two or more rr:TriplesMap subjects resolve to this IRI and would be \
                 silently merged (first-wins table/subject, union of predicate-object maps). Give \
                 each TriplesMap a distinct subject IRI — a common cause is relative <#fragment> \
                 references collapsing against @base."
            )));
        }

        Ok(())
    }

    /// Extract a single TriplesMap by its IRI
    fn extract_triples_map(&self, tm_iri: &str) -> R2rmlResult<TriplesMap> {
        let triples = self.get_triples_for_subject(tm_iri);

        // Extract logical table
        let logical_table = self.extract_logical_table(&triples)?;

        // Extract subject map
        let subject_map = self.extract_subject_map(&triples)?;

        // Extract predicate-object maps
        let poms = self.extract_predicate_object_maps(&triples)?;

        let declared_keys = self.extract_declared_keys(&triples, &logical_table)?;

        Ok(TriplesMap {
            iri: tm_iri.to_string(),
            logical_table,
            subject_map,
            predicate_object_maps: poms,
            declared_keys,
        })
    }

    /// The keys declared on a triples map's logical table: each `f:key` an
    /// `rdf:List` of one or more column-name strings, one list per key.
    ///
    /// Refused, rather than read as no key: an `f:key` that is not a list, an
    /// empty list, an item that is not a plain string, a column named twice
    /// in one key, and any other predicate in the `f:` namespace on the
    /// logical table (a misspelled `f:key` would otherwise be ignored, and
    /// the table read as keyless without a word). Other predicates on the
    /// logical table are ignored, as always.
    fn extract_declared_keys(
        &self,
        triples: &[&Triple],
        logical_table: &LogicalTable,
    ) -> R2rmlResult<TableKeys> {
        let Some(table_node) = self.find_object_optional(triples, R2RML::LOGICAL_TABLE) else {
            return Ok(TableKeys::none());
        };
        let table = describe_logical_table(logical_table);
        let invalid = |message: String| R2rmlError::InvalidValue {
            property: F_KEY.to_string(),
            message: format!("on the logical table {table}: {message}"),
        };

        let mut lists: Vec<Vec<Term>> = Vec::new();
        // The list being read from indexed list items (the parser's default
        // shape for a collection): its items arrive in order, index 0 first.
        let mut open: Option<Vec<Term>> = None;
        for triple in self.get_triples_for_term(&table_node) {
            let Some(p) = triple.p.as_iri() else { continue };
            if p != fluree_vocab::fluree::KEY {
                if p.starts_with(fluree_vocab::fluree::DB) {
                    return Err(R2rmlError::InvalidValue {
                        property: p.to_string(),
                        message: format!(
                            "unknown Fluree term on the logical table {table}; the only one a \
                             logical table takes is f:key ({})",
                            fluree_vocab::fluree::KEY
                        ),
                    });
                }
                continue;
            }
            match triple.list_index {
                Some(0) => {
                    lists.extend(open.take());
                    open = Some(vec![triple.o.clone()]);
                }
                Some(i) => {
                    match open.as_mut() {
                        Some(items) if usize::try_from(i).ok() == Some(items.len()) => {
                            items.push(triple.o.clone());
                        }
                        _ => return Err(invalid(
                            "its list items are out of order, so the lists cannot be told apart"
                                .to_string(),
                        )),
                    }
                }
                None => {
                    lists.extend(open.take());
                    lists.push(self.rdf_list_items(&triple.o).map_err(invalid)?);
                }
            }
        }
        lists.extend(open);

        let mut keys = Vec::with_capacity(lists.len());
        for items in lists {
            if items.is_empty() {
                return Err(invalid(
                    "the list is empty; a key names one or more columns".to_string(),
                ));
            }
            let mut columns: Vec<String> = Vec::with_capacity(items.len());
            for item in &items {
                let column = match item {
                    Term::Literal {
                        value: fluree_graph_ir::LiteralValue::String(s),
                        datatype,
                        language: None,
                    } if datatype.is_xsd_string() && !s.is_empty() => s.to_string(),
                    other => {
                        return Err(invalid(format!(
                            "a key's items are column names as plain strings, got {}",
                            describe_term(other)
                        )))
                    }
                };
                if columns.contains(&column) {
                    return Err(invalid(format!(
                        "column \"{column}\" appears twice in one key"
                    )));
                }
                columns.push(column);
            }
            keys.push(columns);
        }
        Ok(TableKeys::new(keys))
    }

    /// The items of the `rdf:List` whose head is `head`, read off its
    /// `rdf:first` / `rdf:rest` spine. An error says why `head` is not one.
    fn rdf_list_items(&self, head: &Term) -> Result<Vec<Term>, String> {
        let mut items = Vec::new();
        let mut node = head.clone();
        let mut visited: HashSet<String> = HashSet::new();
        loop {
            if node.as_iri() == Some(fluree_vocab::rdf::NIL) {
                return Ok(items);
            }
            let Term::BlankNode(id) = &node else {
                return Err(format!(
                    "expected a list of column names, as in f:key ( \"column\" ), got {}",
                    describe_term(head)
                ));
            };
            if !visited.insert(id.as_str().to_string()) {
                return Err("the list does not end (its rdf:rest loops)".to_string());
            }
            let spine = self.get_triples_for_term(&node);
            let firsts = self.find_objects(&spine, fluree_vocab::rdf::FIRST);
            let rests = self.find_objects(&spine, fluree_vocab::rdf::REST);
            match (firsts.as_slice(), rests.as_slice()) {
                ([first], [rest]) => {
                    items.push(first.clone());
                    node = rest.clone();
                }
                _ if items.is_empty() && firsts.is_empty() && rests.is_empty() => {
                    return Err(format!(
                        "expected a list of column names, as in f:key ( \"column\" ), got {}",
                        describe_term(head)
                    ));
                }
                _ => {
                    return Err(
                        "the list is malformed (a node without exactly one rdf:first and one \
                         rdf:rest)"
                            .to_string(),
                    )
                }
            }
        }
    }

    /// Extract the logical table from a TriplesMap
    fn extract_logical_table(&self, triples: &[&Triple]) -> R2rmlResult<LogicalTable> {
        // Find rr:logicalTable property
        let logical_table_obj = self.find_object(triples, R2RML::LOGICAL_TABLE)?;

        // The object should be a blank node or IRI that has rr:tableName
        let table_triples = self.get_triples_for_term(&logical_table_obj);

        // Find rr:tableName
        if let Some(table_name) = self.find_object_optional(&table_triples, R2RML::TABLE_NAME) {
            if let Some(name) = self.term_to_string(&table_name) {
                let normalized = LogicalTable::normalize_table_name(&name);
                // An `rr:sqlQuery` map stands in for its table by an alias with
                // this prefix, and every reader tells the two apart by it, so a
                // table named that way would be read as a query's alias.
                if LogicalTable::is_sql_query_alias(&normalized) {
                    return Err(R2rmlError::InvalidValue {
                        property: "rr:tableName".to_string(),
                        message: format!(
                            "\"{name}\" begins with \"{}\", which is reserved for the \
                             aliases of rr:sqlQuery logical tables",
                            crate::mapping::SQL_QUERY_ALIAS_PREFIX
                        ),
                    });
                }
                return Ok(LogicalTable::TableName(normalized));
            }
        }

        // rr:sqlQuery — scanned as a derived table by SQL graph sources, and
        // evaluated in a restricted form by Iceberg sources; Delta sources
        // refuse it.
        if let Some(query) = self.find_object_optional(&table_triples, R2RML::SQL_QUERY) {
            if let Some(sql) = self.term_to_string(&query) {
                if sql.trim().is_empty() {
                    return Err(R2rmlError::InvalidValue {
                        property: "rr:sqlQuery".to_string(),
                        message: "query text is empty".to_string(),
                    });
                }
                return Ok(LogicalTable::sql_query(sql));
            }
        }

        Err(R2rmlError::MissingProperty(
            "rr:tableName in logical table".to_string(),
        ))
    }

    /// Extract the subject map from a TriplesMap
    fn extract_subject_map(&self, triples: &[&Triple]) -> R2rmlResult<SubjectMap> {
        // A triples map has exactly one subject map, written as either rr:subject
        // or rr:subjectMap. With both (or two shortcuts) only the first would be
        // read, and everything on the other — rr:class, rr:graph — dropped
        // without a word. (Two rr:subjectMap on one IRI are caught earlier by
        // `ensure_no_collision`.)
        let subject_shortcuts = self.find_objects(triples, R2RML::SUBJECT);
        let subject_maps = self.find_objects(triples, R2RML::SUBJECT_MAP);
        if subject_shortcuts.len() + subject_maps.len() > 1 {
            return Err(R2rmlError::InvalidValue {
                property: "rr:subject / rr:subjectMap".to_string(),
                message: format!(
                    "a triples map must have exactly one subject map, found {} rr:subject and \
                     {} rr:subjectMap. Only the first would be read and the rest silently \
                     dropped.",
                    subject_shortcuts.len(),
                    subject_maps.len()
                ),
            });
        }

        // Check for shorthand rr:subject first
        if let Some(subject_obj) = subject_shortcuts.into_iter().next() {
            let iri = self
                .term_to_iri(&subject_obj)
                .ok_or_else(|| R2rmlError::InvalidValue {
                    property: "rr:subject".to_string(),
                    message: "expected IRI".to_string(),
                })?;
            return Ok(SubjectMap::constant(iri));
        }

        // Find rr:subjectMap property
        let subject_map_obj = self.find_object(triples, R2RML::SUBJECT_MAP)?;
        let sm_triples = self.get_triples_for_term(&subject_map_obj);

        let mut subject_map = SubjectMap::default();

        // Extract rr:template
        if let Some(template_obj) = self.find_object_optional(&sm_triples, R2RML::TEMPLATE) {
            if let Some(template) = self.term_to_string(&template_obj) {
                let template = valid_template(template)?;
                subject_map.template_columns = crate::mapping::extract_template_columns(&template);
                subject_map.template = Some(template);
            }
        }

        // Extract rr:column
        if let Some(column_obj) = self.find_object_optional(&sm_triples, R2RML::COLUMN) {
            if let Some(col) = self.term_to_string(&column_obj) {
                subject_map.column = Some(col);
            }
        }

        // Extract rr:constant
        if let Some(constant_obj) = self.find_object_optional(&sm_triples, R2RML::CONSTANT) {
            if let Some(iri) = self.term_to_iri(&constant_obj) {
                subject_map.constant = Some(iri);
            }
        }

        // A term map must have exactly one of rr:template, rr:column, or rr:constant (R2RML §7).
        let sources = [
            subject_map.template.is_some(),
            subject_map.column.is_some(),
            subject_map.constant.is_some(),
        ]
        .into_iter()
        .filter(|present| *present)
        .count();
        if sources == 0 {
            return Err(R2rmlError::InvalidValue {
                property: "rr:subjectMap".to_string(),
                message: "subject map must have exactly one of rr:template, rr:column, or \
                          rr:constant"
                    .to_string(),
            });
        }
        if sources > 1 {
            return Err(R2rmlError::InvalidValue {
                property: "rr:subjectMap".to_string(),
                message: format!(
                    "exactly one of rr:template, rr:column, or rr:constant is allowed, found \
                     {sources}"
                ),
            });
        }

        // Extract rr:class(es)
        for class_obj in self.find_objects(&sm_triples, R2RML::CLASS) {
            if let Some(class_iri) = self.term_to_iri(&class_obj) {
                subject_map.classes.push(class_iri);
            }
        }

        // Extract rr:termType
        if let Some(term_type_obj) = self.find_object_optional(&sm_triples, R2RML::TERM_TYPE) {
            if let Some(term_type_iri) = self.term_to_iri(&term_type_obj) {
                if let Some(tt) = TermType::from_iri(&term_type_iri) {
                    subject_map.term_type = tt;
                }
            }
        }

        // Extract rr:graph / rr:graphMap (subject-map-level named-graph routing).
        subject_map.graph_map = self.extract_graph_map(&sm_triples)?;

        Ok(subject_map)
    }

    /// Extract a graph map from a term's triples: `rr:graph <iri>` (constant
    /// shortcut) or `rr:graphMap [ rr:template | rr:column | rr:constant ]`.
    /// `Ok(None)` means the triples land in the default graph: either no graph
    /// map is present, or the constant is `rr:defaultGraph`, which R2RML defines
    /// as naming the default graph.
    ///
    /// **Support here is deliberately a subset of R2RML, and the constructs
    /// outside it are refused rather than ignored.** Silently dropping a graph
    /// map is the failure mode with data consequences: `materialize_graph_from_batch`
    /// keys the accumulator on the resolved graph, so a dropped map leaves every
    /// row in the default graph, and two partitions holding the same subject IRI
    /// then collapse onto one key and overwrite each other per predicate. A
    /// mapping that asks for routing and silently gets none is worse than one
    /// told it cannot have it, so each case below returns an error naming the
    /// construct it refused: valid-but-unimplemented R2RML is `Unsupported`, a
    /// malformed graph map is `InvalidValue`.
    fn extract_graph_map(&self, triples: &[&Triple]) -> R2rmlResult<Option<GraphMap>> {
        let graph_shortcuts = self.find_objects(triples, R2RML::GRAPH);
        let graph_maps = self.find_objects(triples, R2RML::GRAPH_MAP);

        // R2RML treats rr:graph and rr:graphMap as cumulative and repeatable — a
        // term map may name several graphs and the triple goes into all of them.
        // Exactly one is implemented, so anything asking for more has to fail
        // rather than have all but the first silently discarded.
        if graph_shortcuts.len() + graph_maps.len() > 1 {
            return Err(R2rmlError::Unsupported(format!(
                "multiple graph maps on one term map ({} rr:graph + {} rr:graphMap): \
                 R2RML treats these as cumulative, but only a single graph per term \
                 map is supported. Use one rr:graph or one rr:graphMap.",
                graph_shortcuts.len(),
                graph_maps.len()
            )));
        }

        // rr:graph <iri> — constant shortcut. Its value MUST be an IRI; a literal
        // or blank node here used to fall through as "no graph map".
        if let Some(graph_obj) = graph_shortcuts.first() {
            let iri = self
                .term_to_iri(graph_obj)
                .ok_or_else(|| R2rmlError::InvalidValue {
                    property: "rr:graph".to_string(),
                    message: format!("expected IRI, got {}", describe_term(graph_obj)),
                })?;
            return Ok(constant_graph(iri));
        }

        // rr:graphMap [ ... ] — a term map producing the graph IRI.
        let Some(graph_map_obj) = graph_maps.into_iter().next() else {
            return Ok(None);
        };
        let gm_triples = self.get_triples_for_term(&graph_map_obj);

        // A graph map's term type MUST be rr:IRI. Anything else would be read and
        // ignored, minting IRIs the author asked not to have.
        if let Some(term_type_obj) = self.find_object_optional(&gm_triples, R2RML::TERM_TYPE) {
            if self.term_to_iri(&term_type_obj).as_deref() != Some(R2RML::IRI) {
                return Err(R2rmlError::InvalidValue {
                    property: "rr:termType in rr:graphMap".to_string(),
                    message: format!(
                        "a graph map's term type must be rr:IRI, got {}",
                        describe_term(&term_type_obj)
                    ),
                });
            }
        }

        let template = self
            .find_object_optional(&gm_triples, R2RML::TEMPLATE)
            .and_then(|t| self.term_to_string(&t));
        let column = self
            .find_object_optional(&gm_triples, R2RML::COLUMN)
            .and_then(|t| self.term_to_string(&t));
        let constant = self.find_object_optional(&gm_triples, R2RML::CONSTANT);

        // A term map is exactly one of template-, column- or constant-valued.
        // None of them is a malformed mapping, not an absent one: treating it as
        // absent is exactly how routing silently degrades to the default graph.
        // More than one would have the materializer pick the constant and drop
        // the rest.
        let sources = [template.is_some(), column.is_some(), constant.is_some()]
            .into_iter()
            .filter(|present| *present)
            .count();
        if sources == 0 {
            return Err(R2rmlError::InvalidValue {
                property: "rr:graphMap".to_string(),
                message: "no rr:template, rr:column or rr:constant, so it names no graph. \
                          Omit the graph map to target the default graph."
                    .to_string(),
            });
        }
        if sources > 1 {
            return Err(R2rmlError::InvalidValue {
                property: "rr:graphMap".to_string(),
                message: format!(
                    "exactly one of rr:template, rr:column or rr:constant is allowed, found \
                     {sources}. Only one value source would be read and the others ignored."
                ),
            });
        }

        if let Some(constant_obj) = constant {
            // A graph map's constant MUST be an IRI (R2RML forbids literal and
            // blank-node graphs).
            let iri = self
                .term_to_iri(&constant_obj)
                .ok_or_else(|| R2rmlError::InvalidValue {
                    property: "rr:constant in rr:graphMap".to_string(),
                    message: format!(
                        "a graph map's constant must be an IRI, got {}",
                        describe_term(&constant_obj)
                    ),
                })?;
            return Ok(constant_graph(iri));
        }
        if let Some(template) = template {
            return Ok(Some(GraphMap::template(valid_template(template)?)));
        }
        Ok(column.map(GraphMap::column))
    }

    /// Extract all predicate-object maps from a TriplesMap
    fn extract_predicate_object_maps(
        &self,
        triples: &[&Triple],
    ) -> R2rmlResult<Vec<PredicateObjectMap>> {
        let mut poms = Vec::new();

        for pom_obj in self.find_objects(triples, R2RML::PREDICATE_OBJECT_MAP) {
            let pom = self.extract_predicate_object_map(&pom_obj)?;
            poms.push(pom);
        }

        Ok(poms)
    }

    /// Extract a single predicate-object map
    fn extract_predicate_object_map(&self, pom_term: &Term) -> R2rmlResult<PredicateObjectMap> {
        let pom_triples = self.get_triples_for_term(pom_term);

        // R2RML also allows a graph map on a predicate-object map, scoping just
        // that map's triples. `PredicateObjectMap` has no field for one and the
        // materializer resolves the graph once per row from the SUBJECT map, so a
        // POM-level graph map would be read and then ignored — the silent
        // cross-partition collapse described on `extract_graph_map`. Refuse it by
        // name; implementing it later can relax this without changing what the
        // error means today.
        if !self.find_objects(&pom_triples, R2RML::GRAPH).is_empty()
            || !self.find_objects(&pom_triples, R2RML::GRAPH_MAP).is_empty()
        {
            return Err(R2rmlError::Unsupported(
                "rr:graph / rr:graphMap on a predicate-object map is not supported. Only \
                 subject-map-level graph maps are honored; a POM-level graph map would be \
                 ignored and its triples would land in the subject's graph. Move the graph \
                 map to the subject map."
                    .to_string(),
            ));
        }

        // Extract predicate map
        let predicate_map = self.extract_predicate_map(&pom_triples)?;

        // Extract object map
        let object_map = self.extract_object_map(&pom_triples)?;

        Ok(PredicateObjectMap {
            predicate_map,
            object_map,
        })
    }

    /// Extract predicate map from a predicate-object map
    fn extract_predicate_map(&self, triples: &[&Triple]) -> R2rmlResult<PredicateMap> {
        // Check for shorthand rr:predicate first
        if let Some(pred_obj) = self.find_object_optional(triples, R2RML::PREDICATE) {
            let iri = self
                .term_to_iri(&pred_obj)
                .ok_or_else(|| R2rmlError::InvalidValue {
                    property: "rr:predicate".to_string(),
                    message: "expected IRI".to_string(),
                })?;
            return Ok(PredicateMap::Constant(iri));
        }

        // Find rr:predicateMap
        if let Some(pm_obj) = self.find_object_optional(triples, R2RML::PREDICATE_MAP) {
            let pm_triples = self.get_triples_for_term(&pm_obj);

            // Check for rr:constant
            if let Some(const_obj) = self.find_object_optional(&pm_triples, R2RML::CONSTANT) {
                if let Some(iri) = self.term_to_iri(&const_obj) {
                    return Ok(PredicateMap::Constant(iri));
                }
            }

            // Check for rr:template
            if let Some(template_obj) = self.find_object_optional(&pm_triples, R2RML::TEMPLATE) {
                if let Some(template) = self.term_to_string(&template_obj) {
                    let template = valid_template(template)?;
                    let columns = crate::mapping::extract_template_columns(&template);
                    return Ok(PredicateMap::Template { template, columns });
                }
            }

            // Check for rr:column
            if let Some(col_obj) = self.find_object_optional(&pm_triples, R2RML::COLUMN) {
                if let Some(col) = self.term_to_string(&col_obj) {
                    return Ok(PredicateMap::Column(col));
                }
            }
        }

        Err(R2rmlError::MissingProperty(
            "rr:predicate or rr:predicateMap".to_string(),
        ))
    }

    /// Extract object map from a predicate-object map
    fn extract_object_map(&self, triples: &[&Triple]) -> R2rmlResult<ObjectMap> {
        // Check for shorthand rr:object first
        if let Some(obj) = self.find_object_optional(triples, R2RML::OBJECT) {
            return Ok(self.constant_from_term(&obj));
        }

        // Find rr:objectMap
        let om_obj = self.find_object(triples, R2RML::OBJECT_MAP)?;
        let om_triples = self.get_triples_for_term(&om_obj);

        // Check for rr:parentTriplesMap (RefObjectMap)
        if let Some(parent_obj) = self.find_object_optional(&om_triples, R2RML::PARENT_TRIPLES_MAP)
        {
            let parent_iri =
                self.term_to_iri(&parent_obj)
                    .ok_or_else(|| R2rmlError::InvalidValue {
                        property: "rr:parentTriplesMap".to_string(),
                        message: "expected IRI".to_string(),
                    })?;

            let mut join_conditions = self.extract_join_conditions(&om_triples)?;

            // Iceberg subset: RefObjectMap without join conditions is invalid
            // (would cause cross-join explosion at runtime)
            if join_conditions.is_empty() {
                return Err(R2rmlError::InvalidValue {
                    property: "rr:parentTriplesMap".to_string(),
                    message: "RefObjectMap requires at least one rr:joinCondition for Iceberg graph sources".to_string(),
                });
            }

            // Sort for stable ordering (graph iteration order is not guaranteed)
            join_conditions.sort_by(|a, b| {
                (&a.child_column, &a.parent_column).cmp(&(&b.child_column, &b.parent_column))
            });

            return Ok(ObjectMap::RefObjectMap(RefObjectMap::with_conditions(
                parent_iri,
                join_conditions,
            )));
        }

        // Extract common properties
        let datatype = self
            .find_object_optional(&om_triples, R2RML::DATATYPE)
            .and_then(|t| self.term_to_iri(&t));
        let language = self
            .find_object_optional(&om_triples, R2RML::LANGUAGE)
            .and_then(|t| self.term_to_string(&t));
        let term_type = self
            .find_object_optional(&om_triples, R2RML::TERM_TYPE)
            .and_then(|t| self.term_to_iri(&t))
            .and_then(|iri| TermType::from_iri(&iri))
            .unwrap_or(TermType::Literal);

        // Check for rr:column
        if let Some(col_obj) = self.find_object_optional(&om_triples, R2RML::COLUMN) {
            if let Some(col) = self.term_to_string(&col_obj) {
                return Ok(ObjectMap::Column {
                    column: col,
                    datatype,
                    language,
                    term_type,
                });
            }
        }

        // Check for rr:constant
        if let Some(const_obj) = self.find_object_optional(&om_triples, R2RML::CONSTANT) {
            return Ok(self.constant_from_term(&const_obj));
        }

        // Check for rr:template
        if let Some(template_obj) = self.find_object_optional(&om_triples, R2RML::TEMPLATE) {
            if let Some(template) = self.term_to_string(&template_obj) {
                let template = valid_template(template)?;
                let columns = crate::mapping::extract_template_columns(&template);
                return Ok(ObjectMap::Template {
                    template,
                    columns,
                    term_type,
                    datatype,
                    language,
                    iri_escape: IriEscape::default(),
                });
            }
        }

        Err(R2rmlError::MissingProperty(
            "rr:column, rr:constant, rr:template, or rr:parentTriplesMap".to_string(),
        ))
    }

    /// Extract join conditions from a RefObjectMap
    fn extract_join_conditions(&self, triples: &[&Triple]) -> R2rmlResult<Vec<JoinCondition>> {
        let mut conditions = Vec::new();

        for jc_obj in self.find_objects(triples, R2RML::JOIN_CONDITION) {
            let jc_triples = self.get_triples_for_term(&jc_obj);

            let child = self
                .find_object_optional(&jc_triples, R2RML::CHILD)
                .and_then(|t| self.term_to_string(&t))
                .ok_or_else(|| {
                    R2rmlError::MissingProperty("rr:child in join condition".to_string())
                })?;

            let parent = self
                .find_object_optional(&jc_triples, R2RML::PARENT)
                .and_then(|t| self.term_to_string(&t))
                .ok_or_else(|| {
                    R2rmlError::MissingProperty("rr:parent in join condition".to_string())
                })?;

            conditions.push(JoinCondition::new(child, parent));
        }

        Ok(conditions)
    }

    // =========================================================================
    // Helper methods
    // =========================================================================

    /// Get all triples with a given subject (IRI or blank node)
    fn get_triples_for_subject(&self, subject: &str) -> Vec<&Triple> {
        self.by_subject.get(subject).cloned().unwrap_or_default()
    }

    /// Get triples for a term (handling both IRIs and blank nodes)
    fn get_triples_for_term(&self, term: &Term) -> Vec<&Triple> {
        match term {
            Term::Iri(iri) => self.get_triples_for_subject(iri),
            Term::BlankNode(blank) => self.get_triples_for_subject(blank.as_str()),
            _ => Vec::new(),
        }
    }

    /// Find the object of a required property
    fn find_object(&self, triples: &[&Triple], predicate: &str) -> R2rmlResult<Term> {
        self.find_object_optional(triples, predicate)
            .ok_or_else(|| R2rmlError::MissingProperty(predicate.to_string()))
    }

    /// Find the object of an optional property
    fn find_object_optional(&self, triples: &[&Triple], predicate: &str) -> Option<Term> {
        triples
            .iter()
            .find(|t| t.p.as_iri() == Some(predicate))
            .map(|t| t.o.clone())
    }

    /// Find all objects of a property (for multi-valued properties like rr:class)
    fn find_objects(&self, triples: &[&Triple], predicate: &str) -> Vec<Term> {
        triples
            .iter()
            .filter(|t| t.p.as_iri() == Some(predicate))
            .map(|t| t.o.clone())
            .collect()
    }

    /// Convert a term to a string (for literals)
    fn term_to_string(&self, term: &Term) -> Option<String> {
        match term {
            Term::Literal { value, .. } => Some(value.lexical()),
            Term::Iri(iri) => Some(iri.to_string()), // Sometimes table names are IRIs
            _ => None,
        }
    }

    /// Convert a term to an IRI string
    fn term_to_iri(&self, term: &Term) -> Option<String> {
        term.as_iri().map(std::string::ToString::to_string)
    }

    /// Create a constant ObjectMap from a term
    fn constant_from_term(&self, term: &Term) -> ObjectMap {
        match term {
            Term::Iri(iri) => ObjectMap::Constant {
                value: ConstantValue::Iri(iri.to_string()),
            },
            Term::Literal {
                value, language, ..
            } => ObjectMap::Constant {
                value: ConstantValue::Literal {
                    value: value.lexical(),
                    datatype: None, // TODO: extract datatype
                    language: language.as_ref().map(std::string::ToString::to_string),
                },
            },
            _ => ObjectMap::Constant {
                value: ConstantValue::Literal {
                    value: String::new(),
                    datatype: None,
                    language: None,
                },
            },
        }
    }
}

/// `template`, refused unless it is valid R2RML template syntax: a template
/// read any other way would mint terms the mapping does not describe.
fn valid_template(template: String) -> R2rmlResult<String> {
    match crate::mapping::validate_template(&template) {
        Ok(()) => Ok(template),
        Err(e) => Err(R2rmlError::InvalidTemplate(format!("{template:?}: {e}"))),
    }
}

/// A graph IRI named by a constant graph map. R2RML defines `rr:defaultGraph`
/// as the default graph, which is what `None` already means downstream, so
/// naming it is not an error: it is the long way of writing no graph map.
fn constant_graph(iri: String) -> Option<GraphMap> {
    if iri == R2RML::DEFAULT_GRAPH {
        None
    } else {
        Some(GraphMap::constant(iri))
    }
}

/// The key the subject index files a node under (an IRI, or a blank node's
/// label), or `None` for a literal or a triple term, which a mapping never
/// describes.
fn node_key(term: &Term) -> Option<&str> {
    match term {
        Term::Iri(iri) => Some(iri),
        Term::BlankNode(blank) => Some(blank.as_str()),
        Term::Literal { .. } | Term::TripleTerm(_) => None,
    }
}

/// A logical table, for an error message.
fn describe_logical_table(table: &LogicalTable) -> String {
    match table {
        LogicalTable::TableName(name) => format!("\"{name}\""),
        LogicalTable::SqlQuery { sql, .. } => format!("rr:sqlQuery \"{}\"", sql.trim()),
    }
}

/// Describe a term for an error message: what kind it is, and its value.
fn describe_term(term: &Term) -> String {
    match term {
        Term::Iri(iri) => format!("IRI <{iri}>"),
        Term::BlankNode(_) => "a blank node".to_string(),
        Term::Literal { value, .. } => format!("literal \"{}\"", value.lexical()),
        Term::TripleTerm(_) => format!("triple term {term}"),
    }
}

#[cfg(all(test, feature = "turtle"))]
mod tests {
    use super::*;
    use fluree_graph_ir::GraphCollectorSink;
    use fluree_graph_turtle::parse as parse_turtle;

    fn parse_r2rml(turtle: &str) -> Graph {
        let mut sink = GraphCollectorSink::new();
        parse_turtle(turtle, &mut sink).unwrap();
        sink.into_graph()
    }

    #[test]
    fn test_extract_simple_mapping() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#AirlineMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "airlines" ] ;
                rr:subjectMap [
                    rr:template "http://example.org/airline/{id}" ;
                    rr:class ex:Airline
                ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:name ;
                    rr:objectMap [ rr:column "name" ]
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        assert_eq!(triples_maps.len(), 1);

        let tm = &triples_maps[0];
        assert_eq!(tm.iri, "http://example.org/mapping#AirlineMapping");
        assert_eq!(tm.table_name(), Some("airlines"));
        assert_eq!(
            tm.subject_map.template,
            Some("http://example.org/airline/{id}".to_string())
        );
        assert_eq!(tm.subject_map.classes, vec!["http://example.org/Airline"]);
        assert_eq!(tm.predicate_object_maps.len(), 1);

        let pom = &tm.predicate_object_maps[0];
        assert_eq!(
            pom.predicate_map.as_constant(),
            Some("http://example.org/name")
        );
        if let ObjectMap::Column { column, .. } = &pom.object_map {
            assert_eq!(column, "name");
        } else {
            panic!("Expected column object map");
        }
        // No graph map -> triples land in the default graph.
        assert!(tm.subject_map.graph_map.is_none());
    }

    #[test]
    fn test_extract_subject_graph_map_template() {
        // rr:graphMap [ rr:template ... ] on the subject map routes every row's
        // triples into a per-row named graph (e.g. one graph per tenant/user).
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#ActorMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "actor" ] ;
                rr:subjectMap [
                    rr:template "http://example.org/{id}" ;
                    rr:class ex:Profile ;
                    rr:graphMap [ rr:template "http://example.org/graph/tenant/{tenant_id}/user/{user_id}" ]
                ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:name ;
                    rr:objectMap [ rr:column "as_name" ]
                ] .
        "#,
        );
        let extractor = MappingExtractor::new(&graph);
        let tms = extractor.extract_all().unwrap();
        let gm = tms[0]
            .subject_map
            .graph_map
            .as_ref()
            .expect("graph map parsed");
        assert_eq!(
            gm.template.as_deref(),
            Some("http://example.org/graph/tenant/{tenant_id}/user/{user_id}")
        );
        assert_eq!(gm.template_columns, vec!["tenant_id", "user_id"]);
        assert!(gm.constant.is_none() && gm.column.is_none());
    }

    #[test]
    fn test_extract_subject_graph_constant_shortcut() {
        // rr:graph <iri> is the constant-graph shortcut for rr:graphMap [ rr:constant <iri> ].
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "t" ] ;
                rr:subjectMap [
                    rr:template "http://example.org/{id}" ;
                    rr:graph ex:g1
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:column "c" ] ] .
        "#,
        );
        let extractor = MappingExtractor::new(&graph);
        let tms = extractor.extract_all().unwrap();
        let gm = tms[0]
            .subject_map
            .graph_map
            .as_ref()
            .expect("graph map parsed");
        assert_eq!(gm.constant.as_deref(), Some("http://example.org/g1"));
        assert!(gm.template.is_none() && gm.column.is_none());
    }

    // ------------------------------------------------------------------
    // Named-graph routing: what is refused, and why refusing beats ignoring.
    //
    // Before these guards every shape below loaded without a word. Most yielded
    // `None`, so routing degraded to the default graph unannounced; the rest
    // kept the first of several maps, or minted a graph named after
    // rr:defaultGraph. Every assertion names the construct in the message so
    // the mapping author can find it, and asserts the message rather than
    // `is_err()` so one refusal cannot stand in for another.
    // ------------------------------------------------------------------

    fn extract(r2rml: &str) -> R2rmlResult<Vec<TriplesMap>> {
        let graph = parse_r2rml(r2rml);
        MappingExtractor::new(&graph).extract_all()
    }

    /// A one-table mapping whose subject map carries `subject_extra` beside its
    /// template.
    fn mapping_with_subject_map(subject_extra: &str) -> String {
        format!(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "t" ] ;
                rr:subjectMap [
                    rr:template "http://example.org/{{id}}" ;
                    {subject_extra}
                ] ;
                rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:column "c" ] ] .
        "#
        )
    }

    /// The message of an `Unsupported` error, or panic saying what came back.
    fn unsupported_message(r2rml: &str) -> String {
        match extract(r2rml) {
            Err(R2rmlError::Unsupported(msg)) => msg,
            Err(other) => panic!("expected Unsupported, got {other:?}"),
            Ok(_) => panic!("this mapping must be refused, not silently accepted"),
        }
    }

    /// The `(property, message)` of an `InvalidValue` error, or panic saying
    /// what came back.
    fn invalid_value(r2rml: &str) -> (String, String) {
        match extract(r2rml) {
            Err(R2rmlError::InvalidValue { property, message }) => (property, message),
            Err(other) => panic!("expected InvalidValue, got {other:?}"),
            Ok(_) => panic!("this mapping must be refused, not silently accepted"),
        }
    }

    /// The graph map of the one triples map in an accepted mapping.
    fn accepted_graph_map(r2rml: &str) -> Option<GraphMap> {
        let tms = extract(r2rml).expect("this mapping is within the supported subset");
        tms[0].subject_map.graph_map.clone()
    }

    #[test]
    fn refuses_multiple_cumulative_graph_maps() {
        // R2RML would put the triples in BOTH graphs. One graph is implemented,
        // so accepting this would discard the second without saying so.
        let msg = unsupported_message(&mapping_with_subject_map("rr:graph ex:g1 ; rr:graph ex:g2"));
        assert!(
            msg.contains("multiple graph maps"),
            "message must name the construct: {msg}"
        );
    }

    #[test]
    fn rr_graph_default_graph_is_the_default_graph() {
        // R2RML: a graph map producing rr:defaultGraph targets the default
        // graph. Read as an ordinary constant it would mint a named graph called
        // 'http://www.w3.org/ns/r2rml#defaultGraph' instead.
        let gm = accepted_graph_map(&mapping_with_subject_map("rr:graph rr:defaultGraph"));
        assert!(gm.is_none(), "rr:defaultGraph is no graph map, got {gm:?}");
    }

    #[test]
    fn graph_map_constant_default_graph_is_the_default_graph() {
        // The long form of the same spelling.
        let gm = accepted_graph_map(&mapping_with_subject_map(
            "rr:graphMap [ rr:constant rr:defaultGraph ]",
        ));
        assert!(gm.is_none(), "rr:defaultGraph is no graph map, got {gm:?}");
    }

    #[test]
    fn refuses_rr_graph_with_a_literal_object() {
        // The shortcut's value must be an IRI. A literal used to fall out of the
        // parse as "no graph map" — the silent degradation in the function that
        // exists to prevent it.
        let (property, msg) = invalid_value(&mapping_with_subject_map(
            r#"rr:graph "http://example.org/g1""#,
        ));
        assert_eq!(property, "rr:graph");
        assert!(
            msg.contains(r#"literal "http://example.org/g1""#),
            "message must show the offending term: {msg}"
        );
    }

    #[test]
    fn refuses_rr_graph_with_a_blank_node_object() {
        let (property, msg) = invalid_value(&mapping_with_subject_map("rr:graph [ ]"));
        assert_eq!(property, "rr:graph");
        assert!(
            msg.contains("blank node"),
            "message must show the offending term: {msg}"
        );
    }

    #[test]
    fn refuses_a_graph_map_constant_that_is_not_an_iri() {
        // It has a constant; the constant is just not an IRI. The message must
        // say that, not "no rr:template, rr:column or rr:constant".
        let (property, msg) = invalid_value(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:constant "http://example.org/g" ]"#,
        ));
        assert_eq!(property, "rr:constant in rr:graphMap");
        assert!(
            msg.contains("must be an IRI") && msg.contains(r#"literal "http://example.org/g""#),
            "message must say what to fix: {msg}"
        );
    }

    #[test]
    fn refuses_a_graph_map_that_names_no_graph() {
        // No template, column or constant: malformed, not absent. Treating it as
        // absent is precisely how routing degrades to the default graph unseen.
        let (property, msg) = invalid_value(&mapping_with_subject_map(
            "rr:graphMap [ rr:termType rr:IRI ]",
        ));
        assert_eq!(property, "rr:graphMap");
        assert!(
            msg.contains("no rr:template, rr:column or rr:constant"),
            "message must say which value sources were missing: {msg}"
        );
    }

    #[test]
    fn refuses_a_graph_map_with_more_than_one_value_source() {
        // A term map is exactly one of the three. With all three present the
        // materializer would read the constant and ignore the rest.
        let (property, msg) = invalid_value(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:template "http://example.org/g/{a}" ; rr:column "g" ; rr:constant ex:gc ]"#,
        ));
        assert_eq!(property, "rr:graphMap");
        assert!(
            msg.contains("exactly one of") && msg.contains("found 3"),
            "message must count the value sources: {msg}"
        );
    }

    #[test]
    fn refuses_a_graph_map_term_type_other_than_iri() {
        // A graph map's term type must be rr:IRI. Anything else would be read
        // and ignored, minting IRIs the author said not to.
        let (property, msg) = invalid_value(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:template "http://example.org/g/{a}" ; rr:termType rr:Literal ]"#,
        ));
        assert_eq!(property, "rr:termType in rr:graphMap");
        assert!(
            msg.contains("must be rr:IRI") && msg.contains("r2rml#Literal"),
            "message must name the term type given: {msg}"
        );
    }

    #[test]
    fn refuses_a_predicate_object_map_graph_map() {
        // Valid R2RML that scopes just this map's triples. `PredicateObjectMap`
        // has no field for it and the graph is resolved once per row from the
        // subject map, so it would be read and ignored.
        let msg = unsupported_message(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "t" ] ;
                rr:subjectMap [ rr:template "http://example.org/{id}" ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:p ;
                    rr:objectMap [ rr:column "c" ] ;
                    rr:graph ex:g1
                ] .
        "#,
        );
        assert!(
            msg.contains("predicate-object map"),
            "message must name the construct: {msg}"
        );
    }

    #[test]
    fn refuses_rr_subject_beside_rr_subject_map() {
        // The shortcut used to win and return early, so the subject map — and
        // the graph map on it — was never read.
        let (property, msg) = invalid_value(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "t" ] ;
                rr:subject ex:s1 ;
                rr:subjectMap [ rr:template "http://example.org/{id}" ; rr:graph ex:g1 ] ;
                rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:column "c" ] ] .
        "#,
        );
        assert_eq!(property, "rr:subject / rr:subjectMap");
        assert!(
            msg.contains("exactly one subject map")
                && msg.contains("1 rr:subject and 1 rr:subjectMap"),
            "message must count both forms: {msg}"
        );
    }

    #[test]
    fn refuses_two_rr_subject_shortcuts() {
        let (property, msg) = invalid_value(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "t" ] ;
                rr:subject ex:s1 ;
                rr:subject ex:s2 ;
                rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:column "c" ] ] .
        "#,
        );
        assert_eq!(property, "rr:subject / rr:subjectMap");
        assert!(
            msg.contains("2 rr:subject and 0 rr:subjectMap"),
            "message must count both forms: {msg}"
        );
    }

    #[test]
    fn a_single_subject_graph_map_is_still_accepted() {
        // The refusals must not fire on the supported shape — this is the guard
        // against over-rejecting, and it is the case the feature exists for.
        let gm = accepted_graph_map(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:template "http://example.org/g/{tenant_id}" ]"#,
        ))
        .expect("graph map parsed");
        assert_eq!(
            gm.template.as_deref(),
            Some("http://example.org/g/{tenant_id}")
        );
        assert_eq!(gm.template_columns, vec!["tenant_id"]);
        assert!(gm.column.is_none() && gm.constant.is_none());
    }

    #[test]
    fn a_graph_map_term_type_iri_is_accepted() {
        // rr:IRI is the one term type a graph map may state.
        let gm = accepted_graph_map(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:template "http://example.org/g/{tenant_id}" ; rr:termType rr:IRI ]"#,
        ))
        .expect("graph map parsed");
        assert_eq!(
            gm.template.as_deref(),
            Some("http://example.org/g/{tenant_id}")
        );
    }

    #[test]
    fn a_graph_map_column_is_accepted() {
        let gm = accepted_graph_map(&mapping_with_subject_map(
            r#"rr:graphMap [ rr:column "graph_iri" ]"#,
        ))
        .expect("graph map parsed");
        assert_eq!(gm.column.as_deref(), Some("graph_iri"));
        assert!(gm.template.is_none() && gm.constant.is_none());
    }

    #[test]
    fn test_extract_ref_object_map() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#RouteMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "routes" ] ;
                rr:subjectMap [ rr:template "http://example.org/route/{id}" ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:airline ;
                    rr:objectMap [
                        rr:parentTriplesMap <http://example.org/mapping#AirlineMapping> ;
                        rr:joinCondition [
                            rr:child "airline_id" ;
                            rr:parent "id"
                        ]
                    ]
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        assert_eq!(triples_maps.len(), 1);

        let tm = &triples_maps[0];
        let pom = &tm.predicate_object_maps[0];

        if let ObjectMap::RefObjectMap(ref_map) = &pom.object_map {
            assert_eq!(
                ref_map.parent_triples_map,
                "http://example.org/mapping#AirlineMapping"
            );
            assert_eq!(ref_map.join_conditions.len(), 1);
            assert_eq!(ref_map.join_conditions[0].child_column, "airline_id");
            assert_eq!(ref_map.join_conditions[0].parent_column, "id");
        } else {
            panic!("Expected RefObjectMap");
        }
    }

    #[test]
    fn test_ref_object_map_requires_join_condition() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#RouteMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "routes" ] ;
                rr:subjectMap [ rr:template "http://example.org/route/{id}" ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:airline ;
                    rr:objectMap [
                        rr:parentTriplesMap <http://example.org/mapping#AirlineMapping>
                    ]
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let result = extractor.extract_all();

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("requires at least one rr:joinCondition"),
            "Expected error about missing join condition, got: {err}"
        );
    }

    #[test]
    fn test_composite_join_conditions_sorted() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#FlightMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "flights" ] ;
                rr:subjectMap [ rr:template "http://example.org/flight/{id}" ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:route ;
                    rr:objectMap [
                        rr:parentTriplesMap <http://example.org/mapping#RouteMapping> ;
                        rr:joinCondition [
                            rr:child "dest_airport" ;
                            rr:parent "dest"
                        ] ;
                        rr:joinCondition [
                            rr:child "airline_code" ;
                            rr:parent "airline"
                        ]
                    ]
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        let tm = &triples_maps[0];
        let pom = &tm.predicate_object_maps[0];

        if let ObjectMap::RefObjectMap(ref_map) = &pom.object_map {
            assert_eq!(ref_map.join_conditions.len(), 2);
            // Should be sorted by (child, parent)
            assert_eq!(ref_map.join_conditions[0].child_column, "airline_code");
            assert_eq!(ref_map.join_conditions[0].parent_column, "airline");
            assert_eq!(ref_map.join_conditions[1].child_column, "dest_airport");
            assert_eq!(ref_map.join_conditions[1].parent_column, "dest");
        } else {
            panic!("Expected RefObjectMap");
        }
    }

    #[test]
    fn test_extract_multiple_classes() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#PersonMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "people" ] ;
                rr:subjectMap [
                    rr:template "http://example.org/person/{id}" ;
                    rr:class ex:Person ;
                    rr:class ex:Agent
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        let tm = &triples_maps[0];
        assert_eq!(tm.subject_map.classes.len(), 2);
        assert!(tm
            .subject_map
            .classes
            .contains(&"http://example.org/Person".to_string()));
        assert!(tm
            .subject_map
            .classes
            .contains(&"http://example.org/Agent".to_string()));
    }

    #[test]
    fn test_extract_typed_literal() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            <http://example.org/mapping#PersonMapping> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "people" ] ;
                rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
                rr:predicateObjectMap [
                    rr:predicate ex:age ;
                    rr:objectMap [
                        rr:column "age" ;
                        rr:datatype xsd:integer
                    ]
                ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        let tm = &triples_maps[0];
        let pom = &tm.predicate_object_maps[0];

        if let ObjectMap::Column { datatype, .. } = &pom.object_map {
            assert_eq!(
                datatype.as_deref(),
                Some("http://www.w3.org/2001/XMLSchema#integer")
            );
        } else {
            panic!("Expected column object map");
        }
    }

    #[test]
    fn test_normalize_table_name() {
        let graph = parse_r2rml(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .

            <http://example.org/mapping#Test> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "namespace/table" ] ;
                rr:subjectMap [ rr:template "http://example.org/{id}" ] .
        "#,
        );

        let extractor = MappingExtractor::new(&graph);
        let triples_maps = extractor.extract_all().unwrap();

        assert_eq!(triples_maps[0].table_name(), Some("namespace.table"));
    }

    // ------------------------------------------------------------------
    // f:key: declared keys of a logical table.
    // ------------------------------------------------------------------

    /// A one-map mapping whose logical table carries `table_extra` after its
    /// table name, and whose subject map carries `subject_extra`.
    fn keyed_mapping(table_extra: &str, subject_extra: &str) -> String {
        format!(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix ex: <http://example.org/> .

            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "sets.customers_current" {table_extra} ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{{customer_id}}" {subject_extra} ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
        "#
        )
    }

    fn declared(tm: &TriplesMap) -> Vec<Vec<String>> {
        tm.declared_keys.iter().map(<[String]>::to_vec).collect()
    }

    fn strings(keys: &[&[&str]]) -> Vec<Vec<String>> {
        keys.iter()
            .map(|k| k.iter().map(ToString::to_string).collect())
            .collect()
    }

    #[test]
    fn f_key_declares_a_key_of_the_logical_table() {
        let tms = extract(&keyed_mapping(r#"; f:key ( "customer_id" )"#, "")).unwrap();
        assert_eq!(declared(&tms[0]), strings(&[&["customer_id"]]));
    }

    #[test]
    fn no_f_key_declares_no_key_and_serializes_as_before() {
        let tms = extract(&keyed_mapping("", "")).unwrap();
        assert!(tms[0].declared_keys.is_empty());
        // The field is skipped when empty: a keyless map serializes (and so
        // hashes for its twin) exactly as before keys could be declared.
        let json = serde_json::to_value(&tms[0]).unwrap();
        assert!(json.get("declared_keys").is_none(), "{json}");
        // ... and a serialized keyed map reads back with its keys.
        let keyed = extract(&keyed_mapping(r#"; f:key ( "customer_id" )"#, "")).unwrap();
        let json = serde_json::to_string(&keyed[0]).unwrap();
        let back: TriplesMap = serde_json::from_str(&json).unwrap();
        assert_eq!(back.declared_keys, keyed[0].declared_keys);
    }

    #[test]
    fn f_key_lists_are_composite_and_repeatable() {
        // A composite key is one list; each list is an alternative key.
        let tms = extract(&keyed_mapping(
            r#"; f:key ( "valid_from" "customer_id" ), ( "row_id" ) ; f:key ( "email" )"#,
            "",
        ))
        .unwrap();
        assert_eq!(
            declared(&tms[0]),
            strings(&[&["customer_id", "valid_from"], &["email"], &["row_id"]])
        );
    }

    #[test]
    fn f_key_reads_the_same_from_an_rdf_list_spine() {
        // A graph parsed with collections as rdf:first/rdf:rest spines (what
        // a conformant parser or another producer hands `from_graph`) holds
        // the same keys as the indexed list items `from_turtle` reads.
        let ttl = keyed_mapping(
            r#"; f:key ( "valid_from" "customer_id" ), ( "row_id" ) ; f:key ( "email" )"#,
            "",
        );
        let mut sink = GraphCollectorSink::new();
        fluree_graph_turtle::parse_with_options(
            &ttl,
            &mut sink,
            fluree_graph_turtle::ParserOptions::new()
                .with_collections(fluree_graph_turtle::CollectionStyle::Spine),
        )
        .unwrap();
        let graph = sink.into_graph();
        let spine = MappingExtractor::new(&graph).extract_all().unwrap();
        let indexed = extract(&ttl).unwrap();
        assert_eq!(declared(&spine[0]), declared(&indexed[0]));
        assert_eq!(declared(&spine[0]).len(), 3);
    }

    #[test]
    fn f_key_on_a_query_backed_logical_table_is_accepted() {
        let tms = extract(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix f: <https://ns.flur.ee/db#> .
            <http://example.org/mapping#M> a rr:TriplesMap ;
                rr:logicalTable [
                    rr:sqlQuery "SELECT * FROM sets.customers_history WHERE is_current = 1" ;
                    f:key ( "customer_id" )
                ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{customer_id}" ] .
        "#,
        )
        .unwrap();
        assert_eq!(declared(&tms[0]), strings(&[&["customer_id"]]));
        assert!(tms[0].sql_query().is_some());
    }

    #[test]
    fn f_key_on_a_shared_logical_table_node_applies_to_every_map_reading_it() {
        let tms = extract(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix f: <https://ns.flur.ee/db#> .
            @prefix ex: <http://example.org/> .
            <http://example.org/mapping#Customers> rr:tableName "sets.customers_current" ;
                f:key ( "customer_id" ) .
            <http://example.org/mapping#A> a rr:TriplesMap ;
                rr:logicalTable <http://example.org/mapping#Customers> ;
                rr:subjectMap [ rr:template "http://example.org/customer/{customer_id}" ] .
            <http://example.org/mapping#B> a rr:TriplesMap ;
                rr:logicalTable <http://example.org/mapping#Customers> ;
                rr:subjectMap [ rr:template "http://example.org/account/{customer_id}" ] .
        "#,
        )
        .unwrap();
        assert_eq!(tms.len(), 2);
        for tm in &tms {
            assert_eq!(declared(tm), strings(&[&["customer_id"]]), "{}", tm.iri);
        }
    }

    /// The message of an `f:key` refusal, or panic saying what came back.
    fn f_key_refusal(r2rml: &str) -> String {
        let (property, message) = invalid_value(r2rml);
        assert_eq!(property, "f:key", "{message}");
        message
    }

    #[test]
    fn refuses_an_f_key_that_is_not_a_list() {
        for (value, shows) in [
            (r#""customer_id""#, r#"literal "customer_id""#),
            ("ex:customer_id", "IRI <http://example.org/customer_id>"),
            ("[ ]", "a blank node"),
        ] {
            let msg = f_key_refusal(&keyed_mapping(&format!("; f:key {value}"), ""));
            assert!(
                msg.contains("expected a list of column names") && msg.contains(shows),
                "{value}: {msg}"
            );
            assert!(
                msg.contains("\"sets.customers_current\""),
                "names the table: {msg}"
            );
        }
    }

    #[test]
    fn refuses_an_empty_f_key() {
        let msg = f_key_refusal(&keyed_mapping("; f:key ( )", ""));
        assert!(msg.contains("the list is empty"), "{msg}");
    }

    #[test]
    fn refuses_an_f_key_item_that_is_not_a_plain_string() {
        for (item, shows) in [
            ("1", "literal \"1\""),
            ("ex:customer_id", "IRI <http://example.org/customer_id>"),
            (r#""customer_id"@en"#, r#"literal "customer_id""#),
            (r#""""#, r#"literal """#),
            (r#"( "customer_id" )"#, "a blank node"),
        ] {
            let msg = f_key_refusal(&keyed_mapping(&format!("; f:key ( {item} )"), ""));
            assert!(
                msg.contains("column names as plain strings") && msg.contains(shows),
                "{item}: {msg}"
            );
        }
    }

    #[test]
    fn refuses_a_column_named_twice_in_one_key() {
        let msg = f_key_refusal(&keyed_mapping(
            r#"; f:key ( "customer_id" "customer_id" )"#,
            "",
        ));
        assert!(msg.contains("\"customer_id\" appears twice"), "{msg}");
    }

    #[test]
    fn refuses_an_unknown_fluree_term_on_a_logical_table() {
        // A misspelled f:key would otherwise read as a keyless table.
        let (property, msg) = invalid_value(&keyed_mapping(r#"; f:keys ( "customer_id" )"#, ""));
        assert_eq!(property, "https://ns.flur.ee/db#keys");
        assert!(msg.contains("unknown Fluree term"), "{msg}");
        // Terms from other namespaces are ignored, as always.
        let tms = extract(&keyed_mapping(r#"; <http://example.org/note> "x""#, "")).unwrap();
        assert!(tms[0].declared_keys.is_empty());
    }

    #[test]
    fn refuses_f_key_off_a_logical_table() {
        // On the subject map ...
        let msg = f_key_refusal(&keyed_mapping("", r#"; f:key ( "customer_id" )"#));
        assert!(
            msg.contains("not the logical table of any triples map"),
            "{msg}"
        );
        // ... and on the triples map itself.
        let msg = f_key_refusal(
            r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix f: <https://ns.flur.ee/db#> .
            <http://example.org/mapping#M> a rr:TriplesMap ;
                f:key ( "customer_id" ) ;
                rr:logicalTable [ rr:tableName "sets.customers_current" ] ;
                rr:subjectMap [ rr:template "http://example.org/customer/{customer_id}" ] .
        "#,
        );
        assert!(
            msg.contains("IRI <http://example.org/mapping#M>")
                && msg.contains("not the logical table"),
            "{msg}"
        );
    }

    /// Every term map that takes an `rr:template` refuses one that is not
    /// valid template syntax, naming it; an escaped brace loads as text.
    #[test]
    fn an_invalid_template_is_refused_wherever_a_term_map_takes_one() {
        let mapping = |subject: &str, graph: &str, predicate: &str, object: &str| {
            format!(
                r#"
                @prefix rr: <http://www.w3.org/ns/r2rml#> .
                <http://example.org/mapping#M> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "t" ] ;
                    rr:subjectMap [
                        rr:template "{subject}" ;
                        rr:graphMap [ rr:template "{graph}" ]
                    ] ;
                    rr:predicateObjectMap [
                        rr:predicateMap [ rr:template "{predicate}" ] ;
                        rr:objectMap [ rr:template "{object}" ]
                    ] .
                "#
            )
        };
        // Turtle writes the template's backslashes doubled.
        let escaped = r"http://example.org/\\{v\\}/{id}";
        let maps = extract(&mapping(escaped, escaped, escaped, escaped)).unwrap();
        assert_eq!(
            maps[0].subject_map.template.as_deref(),
            Some(r"http://example.org/\{v\}/{id}")
        );
        assert_eq!(maps[0].subject_map.template_columns, vec!["id"]);

        let bad = "http://example.org/{id";
        for slot in 0..4 {
            let mut templates = [escaped; 4];
            templates[slot] = bad;
            let [s, g, p, o] = templates;
            match extract(&mapping(s, g, p, o)) {
                Err(R2rmlError::InvalidTemplate(msg)) => {
                    assert!(
                        msg.contains(bad) && msg.contains("never closed at `{id`"),
                        "{msg}"
                    );
                }
                other => panic!("slot {slot}: expected InvalidTemplate, got {other:?}"),
            }
        }
    }
}
