//! Shape compilation from SHACL flakes
//!
//! This module compiles SHACL shape definitions from database flakes into
//! efficient `CompiledShape` structures that can be used for validation.

use crate::constraints::{Constraint, NestedShape, NodeConstraint};
use crate::error::{Result, ShaclError};
use crate::path::{resolve_sh_path, PropertyPath};
use crate::predicates;
use fluree_db_core::{
    list_index, Flake, FlakeMeta, FlakeValue, GraphDbRef, IndexType, RangeMatch, RangeTest, Sid,
};
use fluree_vocab::namespaces::{RDF, SHACL};
use fluree_vocab::rdf_names;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Unique identifier for a shape
pub type ShapeId = Sid;

/// How a shape selects its target focus nodes
#[derive(Debug, Clone, PartialEq)]
pub enum TargetType {
    /// sh:targetClass - all instances of the class
    Class(Sid),
    /// sh:targetNode - specific node(s)
    Node(Vec<Sid>),
    /// sh:targetNode with literal targets — the focus "node" is a literal
    /// value, validated directly against the shape's value constraints.
    LiteralNode(Vec<LiteralTarget>),
    /// sh:targetSubjectsOf - subjects of triples with this predicate
    SubjectsOf(Sid),
    /// sh:targetObjectsOf - objects of triples with this predicate
    ObjectsOf(Sid),
    /// Implicit class targeting (shape is also a class)
    ImplicitClass(Sid),
}

/// A literal `sh:targetNode` target: the value plus the datatype / language
/// needed to validate and report it faithfully.
#[derive(Debug, Clone, PartialEq)]
pub struct LiteralTarget {
    pub value: FlakeValue,
    pub datatype: Sid,
    pub lang: Option<String>,
}

/// Severity level for constraint violations
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Severity {
    #[default]
    Violation,
    Warning,
    Info,
}

/// A compiled property shape
#[derive(Debug, Clone)]
pub struct PropertyShape {
    /// The shape ID (blank node or IRI)
    pub id: ShapeId,
    /// The compiled `sh:path` expression (a single predicate or a path AST).
    pub path: PropertyPath,
    /// Constraints on this property
    pub constraints: Vec<Constraint>,
    /// Per-value structural constraints (sh:or/sh:and/sh:xone/sh:not on a property shape).
    /// Unlike `CompiledShape::structural_constraints` which apply to the focus node,
    /// these are evaluated against each value of the property individually.
    pub value_structural_constraints: Vec<NodeConstraint>,
    /// Severity level for violations
    pub severity: Severity,
    /// Human-readable name
    pub name: Option<String>,
    /// `sh:description` — human-readable documentation for this property.
    /// Annotation only: validation never reads it.
    pub description: Option<String>,
    /// `sh:order` — the position a consumer should render this property in,
    /// ascending. Annotation only.
    pub order: Option<f64>,
    /// `sh:defaultValue` — advisory only. Fluree never materializes it: a
    /// default is a statement about presentation, not about what the graph
    /// holds, and inventing the triple would make validation self-fulfilling.
    pub default_value: Option<FlakeValue>,
    /// Human-readable message for violations
    pub message: Option<String>,
    /// `sh:sparql` constraints declared on this property shape
    pub sparql_constraints: Vec<Arc<crate::sparql::SparqlConstraint>>,
}

/// A compiled node shape
#[derive(Debug, Clone)]
pub struct CompiledShape {
    /// The shape ID
    pub id: ShapeId,
    /// How this shape targets focus nodes
    pub targets: Vec<TargetType>,
    /// Property shapes (constraints on specific properties)
    pub property_shapes: Vec<PropertyShape>,
    /// Constraints directly on the node (not property-specific)
    pub node_constraints: Vec<Constraint>,
    /// Node-level structural constraints (sh:closed, logical constraints)
    pub structural_constraints: Vec<NodeConstraint>,
    /// Severity level for violations
    pub severity: Severity,
    /// Human-readable name
    pub name: Option<String>,
    /// `sh:description` — human-readable documentation for this shape.
    /// Annotation only: validation never reads it.
    pub description: Option<String>,
    /// Human-readable message for violations
    pub message: Option<String>,
    /// Whether this shape is deactivated (sh:deactivated true)
    pub deactivated: bool,
    /// `sh:sparql` constraints declared on this node shape
    pub sparql_constraints: Vec<Arc<crate::sparql::SparqlConstraint>>,
}

impl CompiledShape {
    /// Check if this shape has any targets
    pub fn has_targets(&self) -> bool {
        !self.targets.is_empty()
    }

    /// Check if this shape targets a specific class
    pub fn targets_class(&self, class: &Sid) -> bool {
        self.targets.iter().any(|t| match t {
            TargetType::Class(c) | TargetType::ImplicitClass(c) => c == class,
            _ => false,
        })
    }
}

/// Builder for compiling shapes from database flakes
pub struct ShapeCompiler {
    /// Collected shape data by shape ID
    shapes: HashMap<ShapeId, ShapeData>,
    /// Collected property shape data by property shape ID
    property_shapes: HashMap<ShapeId, PropertyShapeData>,
    /// `sh:sparql` attachments: shape subject → constraint nodes
    sparql_attach: HashMap<Sid, Vec<Sid>>,
    /// `sh:select` texts by subject (constraint nodes)
    sparql_selects: HashMap<Sid, Vec<String>>,
    /// `sh:message` strings by subject — consulted for constraint nodes,
    /// which live outside the shape / property-shape maps
    messages_by_subject: HashMap<Sid, Vec<String>>,
    /// `sh:deactivated true` subjects (for constraint nodes)
    deactivated_subjects: HashSet<Sid>,
    /// `sh:prefixes` references by subject (constraint node → ontology nodes)
    prefixes_refs: HashMap<Sid, Vec<Sid>>,
    /// `sh:declare` references (ontology node → declaration nodes)
    declares: HashMap<Sid, Vec<Sid>>,
    /// `sh:prefix` strings by declaration node
    decl_prefix: HashMap<Sid, String>,
    /// `sh:namespace` values by declaration node
    decl_namespace: HashMap<Sid, String>,
    /// `owl:imports` edges (followed for `sh:prefixes` resolution)
    owl_imports: HashMap<Sid, Vec<Sid>>,
    /// Built `sh:sparql` constraints by attachment subject (filled by
    /// `build_sparql_constraints`, consumed by `finalize`)
    built_sparql: HashMap<Sid, Vec<Arc<crate::sparql::SparqlConstraint>>>,
    /// Shape metadata whose subject no shape map held when its flake was
    /// processed (see `claim_metadata`).
    unclaimed_metadata: HashMap<Sid, ShapeMetadata>,
}

/// `sh:severity`, `sh:message`, `sh:name` and `sh:description` of one subject.
#[derive(Default)]
struct ShapeMetadata {
    severity: Option<Severity>,
    message: Option<String>,
    name: Option<String>,
    description: Option<String>,
}

/// The values of `sh:and`, `sh:or` or `sh:xone` on a shape. Each value is a
/// list of shapes, and each list is a constraint of its own: two `sh:or`
/// lists are two disjunctions, not one. Shapes written as values with no list
/// (a JSON-LD array without `@list`) are read as one list together.
#[derive(Default)]
struct ShapeLists {
    /// The values read in the current graph, each with its list when it is a
    /// compact list member. Grouped once the graph is read.
    read: Vec<(Option<u32>, Sid)>,
    lists: Vec<Vec<Sid>>,
    /// The values read with no list: each heads an `rdf:first` / `rdf:rest`
    /// spine stored in one of the graphs, or is a shape. Which, is known only
    /// once every graph is read.
    unplaced: Vec<Sid>,
}

impl ShapeLists {
    /// Group the values read in one graph: a compact list's members are one
    /// list. List ids are the graph's own, so lists of two graphs never merge.
    /// A list holding a list is refused: each member must be a shape.
    fn group_read(&mut self, shape: &Sid, term: &str) -> Result<()> {
        let mut compact: BTreeMap<u32, Vec<Sid>> = BTreeMap::new();
        for (list, value) in self.read.drain(..) {
            match list {
                Some(list) if list_index::is_nested(list) => {
                    return Err(ShaclError::InvalidConstraint {
                        shape_id: shape.clone(),
                        message: format!(
                            "{term} holds a list of lists; each member must be a shape"
                        ),
                    });
                }
                Some(list) => compact.entry(list).or_default().push(value),
                None => self.unplaced.push(value),
            }
        }
        self.lists.extend(compact.into_values());
        Ok(())
    }
}

/// The list `flake`'s object is a compact member of, if it is one.
fn list_of(flake: &Flake) -> Option<u32> {
    flake
        .m
        .as_ref()
        .and_then(FlakeMeta::place)
        .map(|(list, _)| list)
}

/// Intermediate representation during compilation
#[derive(Default)]
struct ShapeData {
    targets: Vec<TargetType>,
    property_shape_ids: Vec<ShapeId>,
    node_constraints: Vec<Constraint>,
    /// sh:closed
    is_closed: Option<bool>,
    /// sh:ignoredProperties (list of property SIDs)
    ignored_properties: HashSet<Sid>,
    /// sh:node - references to shapes the node (or each property value, when
    /// this entry backs a property shape) must conform to
    node_shapes: Vec<Sid>,
    /// sh:not - reference to a shape that must NOT match
    not_shape: Option<Sid>,
    /// sh:and - lists of shape references
    and_shapes: ShapeLists,
    /// sh:or - lists of shape references, each a disjunction of its own
    or_shapes: ShapeLists,
    /// sh:xone - lists of shape references, each its own exactly-one
    xone_shapes: ShapeLists,
    severity: Severity,
    name: Option<String>,
    description: Option<String>,
    message: Option<String>,
    deactivated: bool,
}

/// Intermediate representation for property shapes
#[derive(Default)]
struct PropertyShapeData {
    /// Raw `sh:path` object (a predicate IRI or a path-expression blank node).
    path: Option<Sid>,
    /// `path` compiled into a [`PropertyPath`] AST (filled by `resolve_paths`).
    resolved_path: Option<PropertyPath>,
    constraints: Vec<Constraint>,
    severity: Severity,
    name: Option<String>,
    description: Option<String>,
    /// sh:order — the position a consumer should render this property in.
    order: Option<f64>,
    /// sh:defaultValue — advisory; validation never applies it.
    default_value: Option<FlakeValue>,
    message: Option<String>,
    /// sh:flags for pattern constraint (combined during finalize)
    pattern_flags: Option<String>,
    /// Temporary storage for pattern string (combined with flags in finalize)
    pattern_string: Option<String>,
    /// sh:in list values (accumulated from RDF list traversal)
    in_values: Vec<FlakeValue>,
    /// sh:languageIn values (String tags from JSON-LD @list flattening, or a
    /// single Ref to a Turtle RDF-list head expanded in expand_rdf_lists)
    language_in_values: Vec<FlakeValue>,
    /// sh:deactivated — a deactivated property shape is skipped entirely
    deactivated: bool,
    /// sh:qualifiedValueShape — reference to the shape conforming values are
    /// counted against (combined with the counts in finalize)
    qualified_shape: Option<Sid>,
    /// sh:qualifiedMinCount
    qualified_min: Option<usize>,
    /// sh:qualifiedMaxCount
    qualified_max: Option<usize>,
    /// sh:qualifiedValueShapesDisjoint
    qualified_disjoint: bool,
}

impl ShapeCompiler {
    /// Create a new shape compiler
    pub fn new() -> Self {
        Self {
            shapes: HashMap::new(),
            property_shapes: HashMap::new(),
            sparql_attach: HashMap::new(),
            sparql_selects: HashMap::new(),
            messages_by_subject: HashMap::new(),
            deactivated_subjects: HashSet::new(),
            prefixes_refs: HashMap::new(),
            declares: HashMap::new(),
            decl_prefix: HashMap::new(),
            decl_namespace: HashMap::new(),
            owl_imports: HashMap::new(),
            built_sparql: HashMap::new(),
            unclaimed_metadata: HashMap::new(),
        }
    }

    /// Compile shapes from a single graph (convenience over
    /// [`Self::compile_from_dbs`]).
    ///
    /// Queries both the indexed database and any novelty overlay attached to
    /// `db` — important because shapes may be defined in the same transaction
    /// as the data they validate.
    pub async fn compile_from_db(db: GraphDbRef<'_>) -> Result<Vec<CompiledShape>> {
        Self::compile_from_dbs(std::slice::from_ref(&db)).await
    }

    /// Compile shapes from multiple graphs into a single shape set.
    ///
    /// Used when `f:shapesSource` resolves to a non-default graph (or when
    /// the operator wants to split schema across multiple graphs and merge
    /// them at validation time). Each `GraphDbRef` is scanned for SHACL
    /// predicates; results are accumulated into one `ShapeCompiler` so that
    /// cross-graph shape references (e.g. `sh:and` of a shape defined in
    /// another graph) and RDF list expansion still resolve correctly.
    ///
    /// Each `GraphDbRef` carries its own snapshot + overlay, so novelty
    /// visibility is preserved per input graph.
    pub async fn compile_from_dbs(dbs: &[GraphDbRef<'_>]) -> Result<Vec<CompiledShape>> {
        let mut compiler = Self::new();

        // Query for all SHACL predicates to find shapes
        // We look for subjects that have SHACL predicates
        let shacl_predicates = [
            // Targeting
            predicates::TARGET_CLASS,
            predicates::TARGET_NODE,
            predicates::TARGET_SUBJECTS_OF,
            predicates::TARGET_OBJECTS_OF,
            // Property shape
            predicates::PROPERTY,
            predicates::PATH,
            // Cardinality
            predicates::MIN_COUNT,
            predicates::MAX_COUNT,
            // Value type
            predicates::DATATYPE,
            predicates::NODE_KIND,
            predicates::CLASS,
            // Value range
            predicates::MIN_INCLUSIVE,
            predicates::MAX_INCLUSIVE,
            predicates::MIN_EXCLUSIVE,
            predicates::MAX_EXCLUSIVE,
            // String
            predicates::PATTERN,
            predicates::FLAGS,
            predicates::MIN_LENGTH,
            predicates::MAX_LENGTH,
            // Value
            predicates::HAS_VALUE,
            predicates::IN,
            // Pair constraints
            predicates::EQUALS,
            predicates::DISJOINT,
            predicates::LESS_THAN,
            predicates::LESS_THAN_OR_EQUALS,
            // Closed shape
            predicates::CLOSED,
            predicates::IGNORED_PROPERTIES,
            // Language
            predicates::UNIQUE_LANG,
            predicates::LANGUAGE_IN,
            // Shape-based constraints
            predicates::NODE,
            predicates::QUALIFIED_VALUE_SHAPE,
            predicates::QUALIFIED_MIN_COUNT,
            predicates::QUALIFIED_MAX_COUNT,
            predicates::QUALIFIED_VALUE_SHAPES_DISJOINT,
            // Logical constraints
            predicates::NOT,
            predicates::AND,
            predicates::OR,
            predicates::XONE,
            // Metadata
            predicates::DEACTIVATED,
            predicates::SEVERITY,
            predicates::MESSAGE,
            predicates::NAME,
            predicates::DESCRIPTION,
            predicates::ORDER,
            predicates::DEFAULT_VALUE,
            // SPARQL-based constraints
            predicates::SPARQL,
            predicates::SELECT,
            predicates::PREFIXES,
            predicates::DECLARE,
            predicates::PREFIX,
            predicates::NAMESPACE,
        ];

        // Query each input graph for all SHACL predicates, accumulating into
        // one compiler so cross-graph sh:and/or/xone/sh:in references resolve.
        let mut class_typed: HashSet<Sid> = HashSet::new();
        for db in dbs {
            for pred_name in &shacl_predicates {
                let pred = Sid::new(SHACL, pred_name);
                let flakes = db
                    .range(IndexType::Psot, RangeTest::Eq, RangeMatch::predicate(pred))
                    .await?;

                for flake in flakes {
                    compiler.process_flake(&flake)?;
                }
            }

            // owl:imports edges — followed when resolving `sh:prefixes`
            // (per spec, prefix declarations are collected over the imports
            // closure of the referenced ontology).
            let owl_imports = Sid::new(fluree_vocab::namespaces::OWL, "imports");
            let flakes = db
                .range(
                    IndexType::Psot,
                    RangeTest::Eq,
                    RangeMatch::predicate(owl_imports),
                )
                .await?;
            for flake in &flakes {
                if let FlakeValue::Ref(target) = &flake.o {
                    compiler
                        .owl_imports
                        .entry(flake.s.clone())
                        .or_default()
                        .push(target.clone());
                }
            }

            let rdf_type = Sid::new(RDF, rdf_names::TYPE);

            // Register subjects explicitly typed sh:NodeShape. A shape whose
            // only markers are `rdf:type sh:NodeShape` plus value constraints
            // (e.g. an implicit-class-target shape carrying just sh:in) would
            // otherwise never be created — no target/property predicate ever
            // calls get_or_create_shape for it.
            let node_shape_type = Sid::new(SHACL, "NodeShape");
            let flakes = db
                .range(
                    IndexType::Opst,
                    RangeTest::Eq,
                    RangeMatch::predicate_object(
                        rdf_type.clone(),
                        FlakeValue::Ref(node_shape_type),
                    ),
                )
                .await?;
            for flake in &flakes {
                compiler.get_or_create_shape(&flake.s);
            }
            // Expand rdf:first/rdf:rest lists referenced by sh:in /
            // sh:languageIn / sh:ignoredProperties, and group the sh:and /
            // sh:or / sh:xone values this graph held. Run after each graph so
            // that lists whose head lives in this graph can resolve — a list
            // spanning multiple graphs will still resolve on a later pass
            // because `expand_rdf_lists` walks transitively via `db.range`.
            compiler.expand_rdf_lists(*db).await?;

            // Resolve each property shape's `sh:path` into a path AST. Runs per
            // graph so a path whose blank-node structure lives in this graph can
            // resolve; a plain-predicate path resolves trivially on any graph.
            compiler.resolve_paths(*db).await?;
        }

        // A sh:and / sh:or / sh:xone value with no list may head a spine
        // stored in any graph, so it resolves once all are read.
        compiler.resolve_logical_lists(dbs).await?;

        compiler.claim_metadata();

        // Implicit class targets: a subject targets its own instances only when
        // it is *both* a declared shape and typed as a class. When no shapes were
        // found there is nothing to match, so skip the class-discovery scans
        // entirely. Runs after all graphs are processed so a class declaration in
        // one graph resolves against a shape defined in another.
        if !compiler.shapes.is_empty() {
            let rdf_type = Sid::new(RDF, rdf_names::TYPE);
            for db in dbs {
                for class_class in [
                    Sid::new(fluree_vocab::namespaces::RDFS, "Class"),
                    Sid::new(fluree_vocab::namespaces::OWL, "Class"),
                ] {
                    let flakes = db
                        .range(
                            IndexType::Opst,
                            RangeTest::Eq,
                            RangeMatch::predicate_object(
                                rdf_type.clone(),
                                FlakeValue::Ref(class_class),
                            ),
                        )
                        .await?;
                    class_typed.extend(flakes.iter().map(|f| f.s.clone()));
                }
            }
        }

        compiler.apply_implicit_class_targets(&class_typed);
        compiler.build_sparql_constraints();
        compiler.finalize()
    }

    /// Assemble `sh:sparql` constraints from the raw predicate data collected
    /// during the flake scan: resolve `sh:prefixes` (over the `owl:imports`
    /// closure) into a PREFIX header and parse + pre-binding-check each
    /// `sh:select`. Parse or structure problems compile into the constraint
    /// and surface — as a validation failure — only when the owning shape
    /// fires.
    fn build_sparql_constraints(&mut self) {
        if self.sparql_attach.is_empty() {
            return;
        }

        let attach: Vec<(Sid, Vec<Sid>)> = self
            .sparql_attach
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        for (subject, constraint_nodes) in attach {
            for cnode in constraint_nodes {
                let messages = self
                    .messages_by_subject
                    .get(&cnode)
                    .cloned()
                    .unwrap_or_default();
                let deactivated = self.deactivated_subjects.contains(&cnode);
                let selects = self.sparql_selects.get(&cnode);
                let constraint = match selects.map(Vec::as_slice) {
                    Some([select]) => crate::sparql::build_constraint(
                        cnode.clone(),
                        select,
                        &self.prefix_header_for(&cnode),
                        messages,
                        deactivated,
                    ),
                    Some(_) => crate::sparql::invalid_constraint(
                        cnode.clone(),
                        messages,
                        deactivated,
                        "sh:sparql constraint node has multiple sh:select values".to_string(),
                    ),
                    None => crate::sparql::invalid_constraint(
                        cnode.clone(),
                        messages,
                        deactivated,
                        "sh:sparql constraint node has no sh:select query".to_string(),
                    ),
                };
                self.built_sparql
                    .entry(subject.clone())
                    .or_default()
                    .push(Arc::new(constraint));
            }
        }
    }

    /// PREFIX declarations for one constraint node: the union of `sh:declare`
    /// entries on every `sh:prefixes` ontology, followed through `owl:imports`
    /// (cycle-safe). First declaration of a prefix wins.
    fn prefix_header_for(&self, cnode: &Sid) -> String {
        use std::collections::VecDeque;
        use std::fmt::Write as _;

        let mut header = String::new();
        let Some(roots) = self.prefixes_refs.get(cnode) else {
            return header;
        };

        let mut queue: VecDeque<Sid> = roots.iter().cloned().collect();
        let mut visited: HashSet<Sid> = roots.iter().cloned().collect();
        let mut declared: HashSet<&str> = HashSet::new();

        while let Some(node) = queue.pop_front() {
            if let Some(decls) = self.declares.get(&node) {
                for decl in decls {
                    if let (Some(prefix), Some(ns)) =
                        (self.decl_prefix.get(decl), self.decl_namespace.get(decl))
                    {
                        if declared.insert(prefix.as_str()) {
                            let _ = writeln!(header, "PREFIX {prefix}: <{ns}>");
                        }
                    }
                }
            }
            if let Some(imports) = self.owl_imports.get(&node) {
                for imp in imports {
                    if visited.insert(imp.clone()) {
                        queue.push_back(imp.clone());
                    }
                }
            }
        }
        header
    }

    /// Add an implicit-class target to every compiled shape that is also
    /// declared a class (`rdfs:Class` / `owl:Class`): per SHACL, such a shape
    /// targets all instances of itself.
    fn apply_implicit_class_targets(&mut self, class_typed: &HashSet<Sid>) {
        for (id, data) in &mut self.shapes {
            if class_typed.contains(id)
                && !data
                    .targets
                    .iter()
                    .any(|t| matches!(t, TargetType::ImplicitClass(c) if c == id))
            {
                data.targets.push(TargetType::ImplicitClass(id.clone()));
            }
        }
    }

    /// Resolve raw `sh:path` objects into [`PropertyPath`] ASTs.
    ///
    /// A plain predicate IRI resolves to [`PropertyPath::Predicate`]; a blank-node
    /// path expression is walked into the full AST. A blank node that carries no
    /// recognizable path structure in the current graph is left unresolved so a
    /// later graph pass can complete it (and, failing that, `finalize` reports it
    /// rather than silently treating the blank node as a predicate).
    async fn resolve_paths(&mut self, db: GraphDbRef<'_>) -> Result<()> {
        let pending: Vec<Sid> = self
            .property_shapes
            .iter()
            .filter(|(_, ps)| ps.resolved_path.is_none() && ps.path.is_some())
            .map(|(id, _)| id.clone())
            .collect();

        for ps_id in pending {
            let resolved = match resolve_sh_path(db, &ps_id).await {
                Ok(Some(path)) => path,
                // No usable sh:path in this graph — leave for a later pass.
                Ok(None) => continue,
                // Unsupported form (e.g. inverse of a composite path). Record the
                // reason as an `Unresolvable` path — surfaced as a violation when
                // the shape fires, not as a ledger-wide compile failure. The error
                // only fires once the structure is present, so it's graph-correct.
                Err(err) => {
                    if let Some(ps) = self.property_shapes.get_mut(&ps_id) {
                        ps.resolved_path = Some(PropertyPath::Unresolvable(err.to_string()));
                    }
                    continue;
                }
            };
            // A path still referencing a blank node anywhere in its AST wasn't
            // fully resolved here (its structure lives in a graph not yet
            // scanned) — leave it for a later pass.
            if !resolved.references_blank_node() {
                if let Some(ps) = self.property_shapes.get_mut(&ps_id) {
                    ps.resolved_path = Some(resolved);
                }
            }
        }
        Ok(())
    }

    /// Expand RDF lists that were referenced by sh:in, sh:and, sh:or, sh:xone
    async fn expand_rdf_lists(&mut self, db: GraphDbRef<'_>) -> Result<()> {
        let rdf_first = Sid::new(RDF, rdf_names::FIRST);
        let rdf_rest = Sid::new(RDF, rdf_names::REST);
        let rdf_nil = Sid::new(RDF, rdf_names::NIL);

        // Expand sh:in list references in in_values
        // If in_values contains a single Ref, it might be an RDF list head that needs expansion
        let mut in_list_expansions: Vec<(Sid, Sid)> = Vec::new(); // (property_shape_id, list_head)

        let mut lang_list_expansions: Vec<(Sid, Sid)> = Vec::new();
        for (ps_id, ps_data) in &self.property_shapes {
            // Check if in_values has a single Ref value (potential RDF list head)
            if ps_data.in_values.len() == 1 {
                if let FlakeValue::Ref(list_head) = &ps_data.in_values[0] {
                    in_list_expansions.push((ps_id.clone(), list_head.clone()));
                }
            }
            // Same Turtle encoding for sh:languageIn.
            if ps_data.language_in_values.len() == 1 {
                if let FlakeValue::Ref(list_head) = &ps_data.language_in_values[0] {
                    lang_list_expansions.push((ps_id.clone(), list_head.clone()));
                }
            }
        }

        // Expand RDF list references
        for (ps_id, list_head) in in_list_expansions {
            let values = traverse_rdf_list(db, &list_head, &rdf_first, &rdf_rest, &rdf_nil).await?;
            if !values.is_empty() {
                if let Some(ps_data) = self.property_shapes.get_mut(&ps_id) {
                    // Replace the single Ref with the expanded values
                    ps_data.in_values = values;
                }
            }
        }
        for (ps_id, list_head) in lang_list_expansions {
            let values = traverse_rdf_list(db, &list_head, &rdf_first, &rdf_rest, &rdf_nil).await?;
            if !values.is_empty() {
                if let Some(ps_data) = self.property_shapes.get_mut(&ps_id) {
                    ps_data.language_in_values = values;
                }
            }
        }

        // Expand sh:ignoredProperties RDF-list heads (Turtle encoding). JSON-LD
        // @list flattens to one flake per member, so members arrive directly;
        // a Turtle list arrives as a single blank-node head that must be
        // walked, otherwise the head itself would be treated as the ignored
        // property and the real members would be rejected by sh:closed.
        let ignored_candidates: Vec<(Sid, Sid)> = self
            .shapes
            .iter()
            .flat_map(|(shape_id, sd)| {
                sd.ignored_properties
                    .iter()
                    .map(|p| (shape_id.clone(), p.clone()))
            })
            .collect();
        for (shape_id, head) in ignored_candidates {
            let values = traverse_rdf_list(db, &head, &rdf_first, &rdf_rest, &rdf_nil).await?;
            if values.is_empty() {
                // Not a list head in this graph — a plain property IRI.
                continue;
            }
            if let Some(sd) = self.shapes.get_mut(&shape_id) {
                sd.ignored_properties.remove(&head);
                for v in values {
                    if let FlakeValue::Ref(p) = v {
                        sd.ignored_properties.insert(p);
                    }
                }
            }
        }

        // sh:and / sh:or / sh:xone values. A JSON-LD @list or a Turtle
        // collection arrives as one flake per member, placed in its list; an
        // RDF collection stored as an rdf:first / rdf:rest spine, cell by
        // cell, arrives as one flake whose object is the spine's head,
        // resolved once every graph is read (`resolve_logical_lists`).
        for (id, sd) in &mut self.shapes {
            sd.and_shapes.group_read(id, "sh:and")?;
            sd.or_shapes.group_read(id, "sh:or")?;
            sd.xone_shapes.group_read(id, "sh:xone")?;
        }

        Ok(())
    }

    /// Resolve the `sh:and` / `sh:or` / `sh:xone` values read with no list,
    /// once every graph is read: a value heading an `rdf:first` / `rdf:rest`
    /// spine stored in any of `dbs` is a list of its own, and the values
    /// heading none are shapes, one list together.
    async fn resolve_logical_lists(&mut self, dbs: &[GraphDbRef<'_>]) -> Result<()> {
        let rdf_first = Sid::new(RDF, rdf_names::FIRST);
        let rdf_rest = Sid::new(RDF, rdf_names::REST);
        let rdf_nil = Sid::new(RDF, rdf_names::NIL);
        for sd in self.shapes.values_mut() {
            for term in [&mut sd.and_shapes, &mut sd.or_shapes, &mut sd.xone_shapes] {
                let mut plain = Vec::new();
                for value in std::mem::take(&mut term.unplaced) {
                    let mut spine = None;
                    for db in dbs {
                        spine = spine_members(*db, &value, &rdf_first, &rdf_rest, &rdf_nil).await?;
                        if spine.is_some() {
                            break;
                        }
                    }
                    match spine {
                        Some(spine) => term.lists.push(spine),
                        None => plain.push(value),
                    }
                }
                if !plain.is_empty() {
                    term.lists.push(plain);
                }
            }
        }
        Ok(())
    }

    /// Process a single SHACL flake
    fn process_flake(&mut self, flake: &Flake) -> Result<()> {
        let pred_name = flake.p.name.as_ref();

        // Determine if this is a shape or property shape based on what predicates it has
        match pred_name {
            // Target predicates indicate a node shape
            name if name == predicates::TARGET_CLASS => {
                if let FlakeValue::Ref(class) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .targets
                        .push(TargetType::Class(class.clone()));
                }
            }
            name if name == predicates::TARGET_NODE => {
                if let FlakeValue::Ref(node) = &flake.o {
                    let shape = self.get_or_create_shape(&flake.s);
                    // Find or create Node target
                    let mut found = false;
                    for target in &mut shape.targets {
                        if let TargetType::Node(nodes) = target {
                            nodes.push(node.clone());
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        shape.targets.push(TargetType::Node(vec![node.clone()]));
                    }
                } else {
                    // Literal target node: the focus is the literal itself.
                    let lit = LiteralTarget {
                        value: flake.o.clone(),
                        datatype: flake.dt.clone(),
                        lang: flake.m.as_ref().and_then(|m| m.lang.clone()),
                    };
                    let shape = self.get_or_create_shape(&flake.s);
                    let mut found = false;
                    for target in &mut shape.targets {
                        if let TargetType::LiteralNode(lits) = target {
                            lits.push(lit.clone());
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        shape.targets.push(TargetType::LiteralNode(vec![lit]));
                    }
                }
            }
            name if name == predicates::TARGET_SUBJECTS_OF => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .targets
                        .push(TargetType::SubjectsOf(prop.clone()));
                }
            }
            name if name == predicates::TARGET_OBJECTS_OF => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .targets
                        .push(TargetType::ObjectsOf(prop.clone()));
                }
            }

            // Property reference from node shape to property shape
            name if name == predicates::PROPERTY => {
                if let FlakeValue::Ref(prop_shape_id) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .property_shape_ids
                        .push(prop_shape_id.clone());
                    // Ensure property shape exists
                    self.get_or_create_property_shape(prop_shape_id);
                }
            }

            // Path predicate indicates a property shape
            name if name == predicates::PATH => {
                if let FlakeValue::Ref(path) = &flake.o {
                    self.get_or_create_property_shape(&flake.s).path = Some(path.clone());
                }
            }

            // Cardinality constraints
            name if name == predicates::MIN_COUNT => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::MinCount(*n as usize));
                }
            }
            name if name == predicates::MAX_COUNT => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::MaxCount(*n as usize));
                }
            }

            // Value type constraints
            name if name == predicates::DATATYPE => {
                if let FlakeValue::Ref(dt) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::Datatype(dt.clone()));
                }
            }
            name if name == predicates::NODE_KIND => {
                if let FlakeValue::Ref(kind) = &flake.o {
                    if let Some(node_kind) = parse_node_kind(kind) {
                        self.add_property_constraint(&flake.s, Constraint::NodeKind(node_kind));
                    }
                }
            }
            name if name == predicates::CLASS => {
                if let FlakeValue::Ref(class) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::Class(class.clone()));
                }
            }

            // Value range constraints
            name if name == predicates::MIN_INCLUSIVE => {
                self.add_property_constraint(&flake.s, Constraint::MinInclusive(flake.o.clone()));
            }
            name if name == predicates::MAX_INCLUSIVE => {
                self.add_property_constraint(&flake.s, Constraint::MaxInclusive(flake.o.clone()));
            }
            name if name == predicates::MIN_EXCLUSIVE => {
                self.add_property_constraint(&flake.s, Constraint::MinExclusive(flake.o.clone()));
            }
            name if name == predicates::MAX_EXCLUSIVE => {
                self.add_property_constraint(&flake.s, Constraint::MaxExclusive(flake.o.clone()));
            }

            // String constraints
            name if name == predicates::PATTERN => {
                if let FlakeValue::String(pattern) = &flake.o {
                    // Store pattern, will be combined with flags in finalize
                    self.get_or_create_property_shape(&flake.s).pattern_string =
                        Some(pattern.clone());
                }
            }
            name if name == predicates::FLAGS => {
                if let FlakeValue::String(flags) = &flake.o {
                    self.get_or_create_property_shape(&flake.s).pattern_flags = Some(flags.clone());
                }
            }
            name if name == predicates::MIN_LENGTH => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::MinLength(*n as usize));
                }
            }
            name if name == predicates::MAX_LENGTH => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::MaxLength(*n as usize));
                }
            }

            // Value constraints
            name if name == predicates::HAS_VALUE => {
                self.add_property_constraint(&flake.s, Constraint::HasValue(flake.o.clone()));
            }
            // sh:in - accumulate values directly into in_values
            // Values can come from expanded @list or individual flakes
            name if name == predicates::IN => {
                self.get_or_create_property_shape(&flake.s)
                    .in_values
                    .push(flake.o.clone());
            }

            // Pair constraints
            name if name == predicates::EQUALS => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::Equals(prop.clone()));
                }
            }
            name if name == predicates::DISJOINT => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::Disjoint(prop.clone()));
                }
            }
            name if name == predicates::LESS_THAN => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::LessThan(prop.clone()));
                }
            }
            name if name == predicates::LESS_THAN_OR_EQUALS => {
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.add_property_constraint(
                        &flake.s,
                        Constraint::LessThanOrEquals(prop.clone()),
                    );
                }
            }

            // Closed shape constraints (node-level)
            name if name == predicates::CLOSED => {
                if let FlakeValue::Boolean(closed) = &flake.o {
                    self.get_or_create_shape(&flake.s).is_closed = Some(*closed);
                }
            }
            name if name == predicates::IGNORED_PROPERTIES => {
                // This points to an RDF list - will be expanded similarly to sh:in
                if let FlakeValue::Ref(prop) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .ignored_properties
                        .insert(prop.clone());
                }
            }

            // Language constraints
            name if name == predicates::UNIQUE_LANG => {
                if let FlakeValue::Boolean(v) = &flake.o {
                    self.add_property_constraint(&flake.s, Constraint::UniqueLang(*v));
                }
            }
            name if name == predicates::LANGUAGE_IN => {
                self.get_or_create_property_shape(&flake.s)
                    .language_in_values
                    .push(flake.o.clone());
            }

            // Shape-based constraints
            name if name == predicates::NODE => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .node_shapes
                        .push(shape_ref.clone());
                }
            }
            name if name == predicates::QUALIFIED_VALUE_SHAPE => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_property_shape(&flake.s).qualified_shape =
                        Some(shape_ref.clone());
                }
            }
            name if name == predicates::QUALIFIED_MIN_COUNT => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.get_or_create_property_shape(&flake.s).qualified_min = Some(*n as usize);
                }
            }
            name if name == predicates::QUALIFIED_MAX_COUNT => {
                if let FlakeValue::Long(n) = &flake.o {
                    self.get_or_create_property_shape(&flake.s).qualified_max = Some(*n as usize);
                }
            }
            name if name == predicates::QUALIFIED_VALUE_SHAPES_DISJOINT => {
                if let FlakeValue::Boolean(v) = &flake.o {
                    self.get_or_create_property_shape(&flake.s)
                        .qualified_disjoint = *v;
                }
            }

            // Logical constraints (node-level)
            name if name == predicates::NOT => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_shape(&flake.s).not_shape = Some(shape_ref.clone());
                }
            }
            name if name == predicates::AND => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .and_shapes
                        .read
                        .push((list_of(flake), shape_ref.clone()));
                }
            }
            name if name == predicates::OR => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .or_shapes
                        .read
                        .push((list_of(flake), shape_ref.clone()));
                }
            }
            name if name == predicates::XONE => {
                if let FlakeValue::Ref(shape_ref) = &flake.o {
                    self.get_or_create_shape(&flake.s)
                        .xone_shapes
                        .read
                        .push((list_of(flake), shape_ref.clone()));
                }
            }

            // Metadata
            name if name == predicates::DEACTIVATED => {
                if let FlakeValue::Boolean(v) = &flake.o {
                    // The subject may be a node shape, a property shape, or
                    // both maps may hold an entry for it — deactivate wherever
                    // it appears so the shape is ignored entirely.
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.deactivated = *v;
                    }
                    self.get_or_create_shape(&flake.s).deactivated = *v;
                    // Also tracked by subject for sh:sparql constraint nodes,
                    // which live outside the shape maps.
                    if *v {
                        self.deactivated_subjects.insert(flake.s.clone());
                    } else {
                        self.deactivated_subjects.remove(&flake.s);
                    }
                }
            }
            name if name == predicates::SEVERITY => {
                if let FlakeValue::Ref(sev) = &flake.o {
                    let severity = parse_severity(sev);
                    // Try as property shape first, then node shape
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.severity = severity;
                    } else if let Some(ns) = self.shapes.get_mut(&flake.s) {
                        ns.severity = severity;
                    } else {
                        self.unclaimed(&flake.s).severity = Some(severity);
                    }
                }
            }
            name if name == predicates::MESSAGE => {
                if let FlakeValue::String(msg) = &flake.o {
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.message = Some(msg.clone());
                    } else if let Some(ns) = self.shapes.get_mut(&flake.s) {
                        ns.message = Some(msg.clone());
                    } else {
                        self.unclaimed(&flake.s).message = Some(msg.clone());
                    }
                    // Also tracked by subject for sh:sparql constraint nodes,
                    // which live outside the shape maps.
                    self.messages_by_subject
                        .entry(flake.s.clone())
                        .or_default()
                        .push(msg.clone());
                }
            }
            name if name == predicates::NAME => {
                if let FlakeValue::String(n) = &flake.o {
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.name = Some(n.clone());
                    } else if let Some(ns) = self.shapes.get_mut(&flake.s) {
                        ns.name = Some(n.clone());
                    } else {
                        self.unclaimed(&flake.s).name = Some(n.clone());
                    }
                }
            }
            // Annotation properties. They constrain nothing — validation never
            // reads them — but they are what a schema generator has to work
            // with, so they are compiled rather than dropped.
            name if name == predicates::DESCRIPTION => {
                if let FlakeValue::String(d) = &flake.o {
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.description = Some(d.clone());
                    } else if let Some(ns) = self.shapes.get_mut(&flake.s) {
                        ns.description = Some(d.clone());
                    } else {
                        self.unclaimed(&flake.s).description = Some(d.clone());
                    }
                }
            }
            name if name == predicates::ORDER => {
                // `sh:order` is a decimal in the spec; accept any numeric form
                // and keep it as f64 so mixed integer/decimal orders compare.
                let order = match &flake.o {
                    FlakeValue::Long(n) => Some(*n as f64),
                    FlakeValue::Double(n) => Some(*n),
                    FlakeValue::Decimal(d) => d.to_string().parse::<f64>().ok(),
                    _ => None,
                };
                if let Some(order) = order {
                    if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                        ps.order = Some(order);
                    }
                }
            }
            name if name == predicates::DEFAULT_VALUE => {
                if let Some(ps) = self.property_shapes.get_mut(&flake.s) {
                    ps.default_value = Some(flake.o.clone());
                }
            }

            // SPARQL-based constraints (sh:sparql → sh:SPARQLConstraint node).
            // Raw data is collected by subject here; whether a subject is a
            // node shape, property shape, or constraint node is resolved in
            // `build_sparql_constraints` once all flakes are seen.
            name if name == predicates::SPARQL => {
                if let FlakeValue::Ref(constraint_node) = &flake.o {
                    self.sparql_attach
                        .entry(flake.s.clone())
                        .or_default()
                        .push(constraint_node.clone());
                }
            }
            name if name == predicates::SELECT => {
                if let FlakeValue::String(text) = &flake.o {
                    self.sparql_selects
                        .entry(flake.s.clone())
                        .or_default()
                        .push(text.clone());
                }
            }
            name if name == predicates::PREFIXES => {
                if let FlakeValue::Ref(ontology) = &flake.o {
                    self.prefixes_refs
                        .entry(flake.s.clone())
                        .or_default()
                        .push(ontology.clone());
                }
            }
            name if name == predicates::DECLARE => {
                if let FlakeValue::Ref(decl) = &flake.o {
                    self.declares
                        .entry(flake.s.clone())
                        .or_default()
                        .push(decl.clone());
                }
            }
            name if name == predicates::PREFIX => {
                if let FlakeValue::String(p) = &flake.o {
                    self.decl_prefix.insert(flake.s.clone(), p.clone());
                }
            }
            name if name == predicates::NAMESPACE => {
                // sh:namespace is an xsd:anyURI literal, which arrives as a
                // string value.
                if let FlakeValue::String(ns) = &flake.o {
                    self.decl_namespace.insert(flake.s.clone(), ns.clone());
                }
            }

            _ => {}
        }

        Ok(())
    }

    fn get_or_create_shape(&mut self, id: &Sid) -> &mut ShapeData {
        self.shapes.entry(id.clone()).or_default()
    }

    fn unclaimed(&mut self, id: &Sid) -> &mut ShapeMetadata {
        self.unclaimed_metadata.entry(id.clone()).or_default()
    }

    /// Give each shape the metadata recorded before it was registered.
    ///
    /// Predicates are scanned in a fixed order, and the metadata arms only
    /// write to a subject a shape map already holds. A node shape registered
    /// later (by its `rdf:type sh:NodeShape`, after the scan, typically one
    /// whose only constraint is `sh:sparql`, or by a predicate in a later
    /// graph) would otherwise lose them and compile as a Violation shape with
    /// no message. Routed as the arms route (property shape first); a value
    /// the subject already has, written once it was registered, stays.
    fn claim_metadata(&mut self) {
        for (id, meta) in std::mem::take(&mut self.unclaimed_metadata) {
            let (severity, message, name, description) =
                if let Some(ps) = self.property_shapes.get_mut(&id) {
                    (
                        &mut ps.severity,
                        &mut ps.message,
                        &mut ps.name,
                        &mut ps.description,
                    )
                } else if let Some(ns) = self.shapes.get_mut(&id) {
                    (
                        &mut ns.severity,
                        &mut ns.message,
                        &mut ns.name,
                        &mut ns.description,
                    )
                } else {
                    continue;
                };
            if *severity == Severity::Violation {
                *severity = meta.severity.unwrap_or(Severity::Violation);
            }
            *message = message.take().or(meta.message);
            *name = name.take().or(meta.name);
            *description = description.take().or(meta.description);
        }
    }

    fn get_or_create_property_shape(&mut self, id: &Sid) -> &mut PropertyShapeData {
        self.property_shapes.entry(id.clone()).or_default()
    }

    fn add_property_constraint(&mut self, id: &Sid, constraint: Constraint) {
        self.get_or_create_property_shape(id)
            .constraints
            .push(constraint);
    }

    /// Finalize compilation and produce CompiledShape instances
    fn finalize(self) -> Result<Vec<CompiledShape>> {
        // Destructure so both maps remain accessible throughout finalization.
        let Self {
            shapes,
            property_shapes: ps_map,
            built_sparql,
            ..
        } = self;

        let mut compiled = Vec::new();

        for (id, data) in &shapes {
            // Resolve property shapes
            let mut prop_shapes = Vec::new();
            // A property shape can carry its own targets (`ex:S a
            // sh:PropertyShape ; sh:path ... ; sh:targetNode ...`) with no
            // wrapping node shape — the shape then validates its own focus
            // nodes: attach its own path-bearing entry alongside any
            // sh:property references.
            let mut ps_ids: Vec<&Sid> = data.property_shape_ids.iter().collect();
            if ps_map.get(id).is_some_and(|own| own.path.is_some())
                && !data.property_shape_ids.contains(id)
            {
                ps_ids.push(id);
            }
            for ps_id in ps_ids {
                if let Some(ps_data) = ps_map.get(ps_id) {
                    if ps_data.deactivated {
                        continue;
                    }
                    if ps_data.path.is_some() {
                        // `sh:path` present. If it never resolved to an AST it
                        // becomes an `Unresolvable` path, surfaced as a violation
                        // only when this shape fires — not a compile error that
                        // would wedge every transaction on the ledger.
                        let path = resolved_path_of(ps_data);
                        let mut constraints = build_constraints_from_ps_data(ps_data);

                        // sh:qualifiedValueShape needs the shape map to inline
                        // the qualified shape, so it's attached here rather
                        // than in build_constraints_from_ps_data.
                        if let Some(q) = qualified_constraint(ps_data, &ps_map, &mut HashSet::new())
                        {
                            constraints.push(q);
                        }

                        // Check if this property shape's subject also has structural
                        // constraints (e.g. sh:or on a property shape). If so, build
                        // per-value structural constraints from its ShapeData entry.
                        let value_structural_constraints = shapes
                            .get(ps_id)
                            .map(|sd| build_logical_constraints(sd, &ps_map))
                            .unwrap_or_default();

                        prop_shapes.push(PropertyShape {
                            id: ps_id.clone(),
                            path,
                            constraints,
                            value_structural_constraints,
                            severity: ps_data.severity,
                            name: ps_data.name.clone(),
                            description: ps_data.description.clone(),
                            order: ps_data.order,
                            default_value: ps_data.default_value.clone(),
                            message: ps_data.message.clone(),
                            sparql_constraints: built_sparql
                                .get(ps_id)
                                .cloned()
                                .unwrap_or_default(),
                        });
                    }
                }
            }

            // Sibling disjointness: a disjoint qualified constraint consults
            // the qualified shapes declared by the OTHER property shapes of
            // this node shape.
            let all_qualified: Vec<(usize, Arc<NestedShape>)> = prop_shapes
                .iter()
                .enumerate()
                .flat_map(|(i, ps)| {
                    ps.constraints
                        .iter()
                        .filter_map(move |constraint| match constraint {
                            Constraint::QualifiedValueShape { shape, .. } => {
                                Some((i, Arc::clone(shape)))
                            }
                            _ => None,
                        })
                })
                .collect();
            if all_qualified.len() > 1 {
                for (i, ps) in prop_shapes.iter_mut().enumerate() {
                    for constraint in &mut ps.constraints {
                        if let Constraint::QualifiedValueShape {
                            shape,
                            disjoint: true,
                            sibling_shapes,
                            ..
                        } = constraint
                        {
                            // Per spec the sibling set excludes the
                            // constraint's own qualified shape by value, not
                            // just by position.
                            let own_id = shape.id.clone();
                            *sibling_shapes = all_qualified
                                .iter()
                                .filter(|(j, s)| *j != i && s.id != own_id)
                                .map(|(_, s)| Arc::clone(s))
                                .collect();
                        }
                    }
                }
            }

            // Build structural constraints (closed + logical)
            let mut structural_constraints = Vec::new();

            // Add closed constraint if sh:closed is true
            if data.is_closed == Some(true) {
                structural_constraints.push(NodeConstraint::Closed {
                    is_closed: true,
                    ignored_properties: data.ignored_properties.clone(),
                });
            }

            // Add logical constraints (sh:not, sh:and, sh:or, sh:xone)
            structural_constraints.extend(build_logical_constraints(data, &ps_map));

            // Value constraints declared directly on the node shape (no
            // sh:path) accumulate in a path-less PropertyShapeData entry keyed
            // by the shape's own Sid; per spec they apply to the focus node
            // itself. Metadata (sh:message / sh:name) that landed on that entry
            // also belongs to the node shape.
            let mut node_constraints = data.node_constraints.clone();
            let mut message = data.message.clone();
            let mut name = data.name.clone();
            let mut description = data.description.clone();
            let mut severity = data.severity;
            if let Some(own_ps) = ps_map.get(id) {
                if own_ps.path.is_none() {
                    node_constraints.extend(build_constraints_from_ps_data(own_ps));
                    message = message.or_else(|| own_ps.message.clone());
                    name = name.or_else(|| own_ps.name.clone());
                    description = description.or_else(|| own_ps.description.clone());
                    // sh:severity routes to the path-less entry too (the
                    // metadata arms prefer the property-shape map).
                    if severity == Severity::Violation {
                        severity = own_ps.severity;
                    }
                }
            }

            // sh:sparql on this subject: node-level unless the subject is a
            // path-bearing property shape (then it already rode along on the
            // PropertyShape entry above — attaching both would double-fire).
            let sparql_constraints = if ps_map.get(id).is_some_and(|own| own.path.is_some()) {
                Vec::new()
            } else {
                built_sparql.get(id).cloned().unwrap_or_default()
            };

            compiled.push(CompiledShape {
                id: id.clone(),
                targets: data.targets.clone(),
                property_shapes: prop_shapes,
                node_constraints,
                structural_constraints,
                severity,
                name,
                description,
                message,
                deactivated: data.deactivated,
                sparql_constraints,
            });
        }

        Ok(compiled)
    }
}

/// Build the final constraint list from a `PropertyShapeData`, combining
/// pattern + flags and expanding sh:in values.
fn build_constraints_from_ps_data(ps_data: &PropertyShapeData) -> Vec<Constraint> {
    let mut constraints = Vec::new();

    for constraint in &ps_data.constraints {
        match constraint {
            // Skip In constraints — will be replaced with expanded values below
            Constraint::In(_) => {}
            other => constraints.push(other.clone()),
        }
    }

    // Add LanguageIn with all accumulated tags (one constraint, not one per tag)
    if !ps_data.language_in_values.is_empty() {
        let langs: Vec<String> = ps_data
            .language_in_values
            .iter()
            .filter_map(|v| match v {
                FlakeValue::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect();
        if !langs.is_empty() {
            constraints.push(Constraint::LanguageIn(langs));
        }
    }

    // Add Pattern constraint with flags if present
    if let Some(pattern) = &ps_data.pattern_string {
        constraints.push(Constraint::Pattern(
            pattern.clone(),
            ps_data.pattern_flags.clone(),
        ));
    }

    // Add In constraint with expanded values if present
    if !ps_data.in_values.is_empty() {
        constraints.push(Constraint::In(ps_data.in_values.clone()));
    } else {
        // Keep original In constraint if no expansion happened
        for constraint in &ps_data.constraints {
            if let Constraint::In(values) = constraint {
                // Only keep if it's not an RDF list reference
                if values.len() != 1 || !matches!(values.first(), Some(FlakeValue::Ref(_))) {
                    constraints.push(constraint.clone());
                }
            }
        }
    }

    constraints
}

/// The compiled path for a property shape, or an `Unresolvable` placeholder
/// when `sh:path` was present but never resolved. Keeping this off the error
/// path means one broken shape can't fail every transaction on the ledger — the
/// failure is scoped to focus nodes the owning shape actually targets.
fn resolved_path_of(ps_data: &PropertyShapeData) -> PropertyPath {
    ps_data.resolved_path.clone().unwrap_or_else(|| {
        PropertyPath::Unresolvable("unsupported or unresolvable sh:path expression".to_string())
    })
}

/// Build a `NestedShape` for a member of sh:or/sh:and/sh:xone/sh:not/sh:node
/// or a qualified value shape, inlining value-level or property constraints
/// from `PropertyShapeData` when the member is an anonymous shape.
fn build_nested_shape(sid: &ShapeId, ps_map: &HashMap<ShapeId, PropertyShapeData>) -> NestedShape {
    build_nested_shape_inner(sid, ps_map, &mut HashSet::new())
}

/// Recursive worker for [`build_nested_shape`]. `seen` holds the shape ids on
/// the current inlining stack: a qualified-shape reference cycle between
/// anonymous property shapes would otherwise inline forever. On re-entry the
/// member is left bare, deferring to named-ref resolution at validation time
/// (where the runtime recursion guard applies).
fn build_nested_shape_inner(
    sid: &ShapeId,
    ps_map: &HashMap<ShapeId, PropertyShapeData>,
    seen: &mut HashSet<ShapeId>,
) -> NestedShape {
    let bare = || NestedShape {
        id: sid.clone(),
        property_constraints: Vec::new(),
        node_constraints: Vec::new(),
        value_constraints: Vec::new(),
        message: None,
    };
    if !seen.insert(sid.clone()) {
        return bare();
    }

    let nested = if let Some(ps_data) = ps_map.get(sid) {
        if ps_data.path.is_none() {
            // Anonymous shape with constraints but no sh:path — these are
            // value-level constraints (e.g. sh:datatype on the value node).
            let value_constraints = build_constraints_from_ps_data(ps_data);
            NestedShape {
                id: sid.clone(),
                property_constraints: Vec::new(),
                node_constraints: Vec::new(),
                value_constraints,
                message: ps_data.message.clone(),
            }
        } else {
            // Has sh:path — inline as a property constraint on the nested
            // shape, carrying the compiled path AST (so complex paths on a
            // nested member are evaluated, not scanned as a bare blank-node
            // predicate).
            let mut constraints = build_constraints_from_ps_data(ps_data);
            if let Some(q) = qualified_constraint(ps_data, ps_map, seen) {
                constraints.push(q);
            }
            NestedShape {
                id: sid.clone(),
                property_constraints: vec![(resolved_path_of(ps_data), constraints)],
                node_constraints: Vec::new(),
                value_constraints: Vec::new(),
                message: ps_data.message.clone(),
            }
        }
    } else {
        // Named shape reference — constraints resolve at validation time.
        bare()
    };

    seen.remove(sid);
    nested
}

/// The `sh:qualifiedValueShape` constraint for a property shape, if declared.
fn qualified_constraint(
    ps_data: &PropertyShapeData,
    ps_map: &HashMap<ShapeId, PropertyShapeData>,
    seen: &mut HashSet<ShapeId>,
) -> Option<Constraint> {
    ps_data
        .qualified_shape
        .as_ref()
        .map(|q_ref| Constraint::QualifiedValueShape {
            shape: Arc::new(build_nested_shape_inner(q_ref, ps_map, seen)),
            min_count: ps_data.qualified_min,
            max_count: ps_data.qualified_max,
            disjoint: ps_data.qualified_disjoint,
            sibling_shapes: Vec::new(),
        })
}

/// Build shape-based and logical `NodeConstraint`s (sh:node, sh:not, sh:and,
/// sh:or, sh:xone) from a `ShapeData`, using `build_nested_shape` to inline
/// anonymous member constraints.
fn build_logical_constraints(
    data: &ShapeData,
    ps_map: &HashMap<ShapeId, PropertyShapeData>,
) -> Vec<NodeConstraint> {
    let mut constraints = Vec::new();

    for shape_ref in &data.node_shapes {
        constraints.push(NodeConstraint::Node(Arc::new(build_nested_shape(
            shape_ref, ps_map,
        ))));
    }

    if let Some(ref shape_ref) = data.not_shape {
        constraints.push(NodeConstraint::Not(Arc::new(build_nested_shape(
            shape_ref, ps_map,
        ))));
    }

    for (term, constraint) in [
        (
            &data.and_shapes,
            NodeConstraint::And as fn(_) -> NodeConstraint,
        ),
        (&data.or_shapes, NodeConstraint::Or),
        (&data.xone_shapes, NodeConstraint::Xone),
    ] {
        for members in term.lists.iter().filter(|members| !members.is_empty()) {
            let nested = members
                .iter()
                .map(|sid| Arc::new(build_nested_shape(sid, ps_map)))
                .collect();
            constraints.push(constraint(nested));
        }
    }

    constraints
}

/// The shapes of the `rdf:first` / `rdf:rest` spine `head` starts in `db`,
/// or `None` when it starts none there, as a shape does.
async fn spine_members(
    db: GraphDbRef<'_>,
    head: &Sid,
    rdf_first: &Sid,
    rdf_rest: &Sid,
    rdf_nil: &Sid,
) -> Result<Option<Vec<Sid>>> {
    let values = traverse_rdf_list(db, head, rdf_first, rdf_rest, rdf_nil).await?;
    Ok((!values.is_empty()).then(|| {
        values
            .into_iter()
            .filter_map(|v| match v {
                FlakeValue::Ref(sid) => Some(sid),
                _ => None,
            })
            .collect()
    }))
}

/// Traverse an RDF list and collect all values
async fn traverse_rdf_list(
    db: GraphDbRef<'_>,
    list_head: &Sid,
    rdf_first: &Sid,
    rdf_rest: &Sid,
    rdf_nil: &Sid,
) -> Result<Vec<FlakeValue>> {
    let mut values = Vec::new();
    let mut current = list_head.clone();

    // Limit iterations to prevent infinite loops
    const MAX_LIST_LENGTH: usize = 10000;

    for _ in 0..MAX_LIST_LENGTH {
        // Check if we've reached rdf:nil
        if current == *rdf_nil {
            break;
        }

        // Get rdf:first value
        let first_flakes = db
            .range(
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject_predicate(current.clone(), rdf_first.clone()),
            )
            .await?;

        if let Some(first_flake) = first_flakes.first() {
            values.push(first_flake.o.clone());
        }

        // Get rdf:rest to continue traversal
        let rest_flakes = db
            .range(
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject_predicate(current.clone(), rdf_rest.clone()),
            )
            .await?;

        if let Some(rest_flake) = rest_flakes.first() {
            if let FlakeValue::Ref(next) = &rest_flake.o {
                current = next.clone();
            } else {
                break;
            }
        } else {
            break;
        }
    }

    Ok(values)
}

/// Parse sh:nodeKind value to NodeKind enum
fn parse_node_kind(sid: &Sid) -> Option<NodeKind> {
    if sid.namespace_code != SHACL {
        return None;
    }
    match sid.name.as_ref() {
        predicates::BLANK_NODE => Some(NodeKind::BlankNode),
        predicates::IRI => Some(NodeKind::IRI),
        predicates::LITERAL => Some(NodeKind::Literal),
        predicates::BLANK_NODE_OR_IRI => Some(NodeKind::BlankNodeOrIRI),
        predicates::BLANK_NODE_OR_LITERAL => Some(NodeKind::BlankNodeOrLiteral),
        predicates::IRI_OR_LITERAL => Some(NodeKind::IRIOrLiteral),
        _ => None,
    }
}

/// Parse sh:severity value
fn parse_severity(sid: &Sid) -> Severity {
    if sid.namespace_code != SHACL {
        return Severity::Violation;
    }
    match sid.name.as_ref() {
        predicates::WARNING => Severity::Warning,
        predicates::INFO => Severity::Info,
        _ => Severity::Violation,
    }
}

/// SHACL node kind values
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    BlankNode,
    IRI,
    Literal,
    BlankNodeOrIRI,
    BlankNodeOrLiteral,
    IRIOrLiteral,
}

impl Default for ShapeCompiler {
    fn default() -> Self {
        Self::new()
    }
}
