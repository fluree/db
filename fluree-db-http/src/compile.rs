//! A mapping document, checked and compiled.
//!
//! Each node of the mapping becomes a flat table, with a row per JSON object
//! it was built from, and a [`TriplesMap`] over that table. A nested node's
//! rows carry the keys of the nodes around it, so its IRI may be built from
//! theirs and the edge from its parent is read from its own row. A property
//! that takes many values has a table to itself, a row per value.
//!
//! A table is named by the properties that lead to it, and a column by its
//! property ([`join_label`]). Any other column's name starts with `@`, which a
//! property's cannot, so no two names of a table are ever alike.

use std::collections::{BTreeSet, HashSet};

use fluree_db_r2rml::mapping::{
    push_template_escaped, template_parts, ConstantValue, EdgeTo, IriEscape, IriForm, NodeKind,
    ObjectMap, PredicateMap, PredicateObjectMap, SubjectMap, TemplatePart, TermType, TriplesMap,
};
use fluree_db_r2rml::materialize::TemplateReverser;
use fluree_vocab::{rdf, xsd};

use crate::context::{is_absolute_iri, Context};
use crate::dates::DateFormat;
use crate::error::{HttpSourceError, Result};
use crate::json::Json;
use crate::path::Path;
use crate::request::{Method, RenderedRequest, RequestTemplate, Values};
use crate::response::convert_text;
use crate::subject::{
    classes, datatype_and_language, is_iri_value, members, only, string, SubjectRule, Term,
};
use crate::template::{is_per_call, Part, Template, SESSION};
use crate::FORMAT_VERSION;

/// Between the parts of a label. No prefixed name, IRI or term holds a space.
const THEN: &str = " > ";
/// Says that a reference is to a node of the same answer.
const SAME_ANSWER: &str = "@sameAnswer";
/// Starts the name of an input's column.
pub(crate) const INPUT: &str = "@input ";
/// How a value is written into a node's IRI. A ledger's own IRIs hold letters
/// of any script, and a subject is looked up by its IRI as the ledger has it.
pub(crate) const IRI_ESCAPE: IriEscape = IriEscape::Unicode;

/// Where an input's value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputSource {
    /// The subject's IRI, by reversing the `@id` template.
    SubjectIri,
    /// Another property of the subject, bound by the `subject` shape.
    SubjectShape,
    /// The caller's request, supplied by the host.
    Session,
    /// Made for each call.
    Generated,
}

/// A value the request needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input {
    /// The name in its placeholder, `session.` or `new.` included.
    pub name: String,
    pub source: InputSource,
}

/// A mapping from one kind of request to the nodes in its response.
#[derive(Debug, Clone)]
pub struct ApiMapping {
    name: String,
    subject: SubjectRule,
    inputs: Vec<Input>,
    request: RequestTemplate,
    /// Where a response says that the request failed.
    pub(crate) failure: Vec<Path>,
    pub(crate) root: Node,
    /// The root's kind first, then those nested in it.
    kinds: Vec<NodeKind>,
    triples_maps: Vec<TriplesMap>,
}

/// How a node, and those nested in it, are read from a response.
#[derive(Debug, Clone)]
pub(crate) struct Node {
    /// Its place in the mapping.
    pub at: String,
    /// Its place among the mapping's kinds of node.
    pub kind: usize,
    /// How its IRI is made.
    pub iri: SubjectMap,
    /// From the object of the node around it, or the whole response.
    pub from: Path,
    pub table: String,
    pub columns: Vec<Column>,
    pub lists: Vec<List>,
    pub children: Vec<Node>,
}

impl Node {
    /// Whether it reads `$` as a value, as a node for each of `["a", "b"]`
    /// does.
    pub fn reads_itself(&self) -> bool {
        let by_column = self.columns.iter().any(|column| match &column.source {
            Source::Around | Source::Input(_) => false,
            Source::Text(path) => path.is_root(),
            Source::Field(field) => field.from.reads_itself(),
        });
        let mut children = self.children.iter();
        by_column || children.any(|child| child.from.is_root() && child.reads_itself())
    }

    /// Whether it, or a node nested in it, reads a value of the response.
    fn reads_response(&self) -> bool {
        let by_column = self.columns.iter().any(|column| match &column.source {
            Source::Around | Source::Input(_) => false,
            Source::Text(_) => true,
            Source::Field(field) => field.from.reads_response(),
        });
        by_column || !self.lists.is_empty() || self.children.iter().any(Self::reads_response)
    }

    /// Whether its `@id` is built from a value of its own object.
    fn is_told_apart(&self) -> bool {
        self.columns
            .iter()
            .any(|c| c.key && matches!(c.source, Source::Text(_) | Source::Field(_)))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Column {
    pub name: String,
    pub source: Source,
    /// Part of the node's `@id`: without it there is no node.
    pub key: bool,
}

#[derive(Debug, Clone)]
pub(crate) enum Source {
    /// The same column of the node around this one.
    Around,
    Input(String),
    /// The text of a string, number or boolean.
    Text(Path),
    Field(Field),
}

impl Source {
    /// The path it reads, if it is one path of the response.
    pub fn path(&self) -> Option<&Path> {
        match self {
            Self::Text(path)
            | Self::Field(Field {
                from: From::Path(path),
                ..
            }) => Some(path),
            Self::Around | Self::Input(_) | Self::Field(_) => None,
        }
    }
}

/// A property that takes a value for each element its path reads.
#[derive(Debug, Clone)]
pub(crate) struct List {
    pub table: String,
    pub column: String,
    pub field: Field,
}

#[derive(Debug, Clone)]
pub(crate) struct Field {
    pub from: From,
    pub convert: Convert,
}

#[derive(Debug, Clone)]
pub(crate) enum From {
    Path(Path),
    Template(Template),
    /// The first of them that has a value.
    First(Vec<From>),
}

impl From {
    /// Whether it reads `$` as a value.
    fn reads_itself(&self) -> bool {
        match self {
            Self::Path(path) => path.is_root(),
            Self::Template(template) => template
                .parts
                .iter()
                .any(|part| matches!(part, Part::Value(path) if path.is_root())),
            Self::First(each) => each.iter().any(Self::reads_itself),
        }
    }

    fn reads_response(&self) -> bool {
        match self {
            Self::Path(_) => true,
            Self::Template(template) => template.reads_response(),
            Self::First(each) => each.iter().any(Self::reads_response),
        }
    }

    /// The text it always is, if it is written out.
    fn as_constant(&self) -> Option<&str> {
        match self {
            Self::Template(template) => template.as_constant(),
            Self::Path(_) | Self::First(_) => None,
        }
    }
}

/// How a JSON value becomes a term's text.
#[derive(Debug, Clone)]
pub(crate) enum Convert {
    /// A string as it is. No other kind: its datatype would then depend on
    /// the response.
    String,
    /// The text of any scalar, checked against the datatype.
    Typed {
        datatype: String,
        /// The datatype as the mapping writes it, for messages.
        written: String,
    },
    Iri,
    Date {
        format: DateFormat,
        written: String,
    },
    /// The term for each code.
    Codes {
        codes: Vec<(String, String)>,
        /// For a code that is not listed: `None` is an error.
        default: Option<Option<String>>,
    },
}

impl Convert {
    /// The terms it gives, if they are written out: those of a `@map`.
    fn iris(&self) -> Option<Vec<String>> {
        match self {
            Self::Codes { codes, default } => {
                let terms = codes.iter().map(|(_, term)| term.clone());
                Some(terms.chain(default.clone().flatten()).collect())
            }
            _ => None,
        }
    }
}

/// What makes a node's IRI.
#[derive(Debug, Clone)]
enum Id {
    Constant(String),
    /// An R2RML template over the node's columns.
    Template(String),
    /// A column that holds the whole IRI.
    Column(String),
}

impl Id {
    fn form(&self) -> IriForm {
        match self {
            Self::Constant(iri) => IriForm::OneOf(vec![iri.clone()]),
            Self::Template(template) => IriForm::Template(template.clone(), IRI_ESCAPE),
            Self::Column(_) => IriForm::Any,
        }
    }

    fn subject_map(&self) -> SubjectMap {
        match self {
            Self::Constant(iri) => SubjectMap::constant(iri),
            Self::Template(template) => SubjectMap {
                iri_escape: IRI_ESCAPE,
                ..SubjectMap::template(template)
            },
            Self::Column(column) => SubjectMap::column(column),
        }
    }

    fn object_map(&self) -> ObjectMap {
        match self {
            Self::Constant(iri) => ObjectMap::constant_iri(iri),
            Self::Template(template) => ObjectMap::Template {
                template: template.clone(),
                columns: fluree_db_r2rml::mapping::extract_template_columns(template),
                term_type: TermType::Iri,
                datatype: None,
                language: None,
                iri_escape: IRI_ESCAPE,
            },
            Self::Column(column) => ObjectMap::column_iri(column),
        }
    }
}

impl ApiMapping {
    /// Compile the mapping document `text`. `name` tells it from the source's
    /// other mappings, in messages and table names.
    pub fn compile(name: &str, text: &str) -> Result<Self> {
        if name.contains(THEN) {
            return Err(HttpSourceError::mapping(
                "(name)",
                format!("`{name}` cannot hold `{THEN}`"),
            ));
        }
        let document = Json::parse(text)?;
        let object = members(&document, "(document)")?;
        only(
            object,
            &[
                "$schema", "version", "@context", "subject", "request", "failure", "node",
            ],
            "(document)",
        )?;
        if let Some(schema) = document.get("$schema") {
            string(schema, "$schema")?;
        }
        if document.get("version") != Some(&Json::Number(FORMAT_VERSION.to_string())) {
            return Err(HttpSourceError::mapping(
                "version",
                format!("must be {FORMAT_VERSION}, the version of the format this reads"),
            ));
        }
        let required = |key: &str, why: &str| {
            document.get(key).ok_or_else(|| {
                HttpSourceError::mapping("(document)", format!("needs `{key}`: {why}"))
            })
        };
        let context = match document.get("@context") {
            Some(context) => Context::parse(context)?,
            None => Context::default(),
        };
        let subject = SubjectRule::parse(
            required("subject", "\"any\", or the shape a subject must match")?,
            &context,
        )?;
        let request = RequestTemplate::parse(required("request", "what to ask the API")?)?;
        let failure = match document.get("failure") {
            Some(paths) => failure_paths(paths)?,
            None => Vec::new(),
        };
        let node = required("node", "what the response holds")?;

        let mut compiler = Compiler {
            name,
            context: &context,
            triples_maps: Vec::new(),
            map_iris: 0,
            node_inputs: BTreeSet::new(),
            kinds: Vec::new(),
            same_answer: Vec::new(),
        };
        let root = compiler.node(node, "node", "", None)?;
        let Compiler {
            triples_maps,
            node_inputs,
            mut kinds,
            same_answer,
            ..
        } = compiler;
        mark_askable(&root, &mut kinds);
        mark_within(&mut kinds, &same_answer)?;
        let subject_iri: Vec<&str> = root
            .columns
            .iter()
            .filter_map(|column| match &column.source {
                Source::Input(name) if column.key => Some(name.as_str()),
                _ => None,
            })
            .collect();
        let inputs = check_inputs(&subject_iri, &subject.inputs(), &request, &node_inputs)?;
        Ok(Self {
            name: name.to_owned(),
            subject,
            inputs,
            request,
            failure,
            root,
            kinds,
            triples_maps,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Which subjects may be looked up.
    pub fn subject(&self) -> &SubjectRule {
        &self.subject
    }

    /// Every value the request needs, in the order it uses them.
    pub fn inputs(&self) -> &[Input] {
        &self.inputs
    }

    /// The kinds of node its answers hold: the node a request is about, then
    /// those nested in it.
    pub fn kinds(&self) -> &[NodeKind] {
        &self.kinds
    }

    /// The triples the response holds, over the tables
    /// [`Self::read_response`] returns.
    pub fn triples_maps(&self) -> &[TriplesMap] {
        &self.triples_maps
    }

    pub fn method(&self) -> Method {
        self.request.method
    }

    /// The request as the mapping writes it, its placeholders unfilled: what
    /// messages, traces and `explain` show of it.
    pub fn describe_request(&self) -> String {
        self.request.to_string()
    }

    /// The headers the request sets.
    pub fn header_names(&self) -> impl Iterator<Item = &str> {
        self.request.header_names()
    }

    /// Whether the request may be sent again after a failure.
    pub fn is_repeatable(&self) -> bool {
        self.request.repeatable
    }

    /// Whether a request with `values` would ask for something other than what
    /// they name, and so is refused. A value that is still missing is not
    /// judged.
    pub fn is_misdirected(&self, values: &Values) -> bool {
        self.request.misdirected(values).is_some()
    }

    pub fn render_request(&self, values: &Values) -> Result<RenderedRequest> {
        self.request.render(values)
    }
}

/// The IRIs that a property's values can be; `None` for literals. `codes` are
/// those of a `@map`, whose terms are written out.
fn reference_form(object_map: &ObjectMap, codes: Option<Vec<String>>) -> Option<IriForm> {
    match object_map {
        ObjectMap::Constant {
            value: ConstantValue::Iri(iri),
        } => Some(IriForm::OneOf(vec![iri.clone()])),
        ObjectMap::Template {
            template,
            term_type: TermType::Iri,
            ..
        } => Some(IriForm::Template(template.clone(), IRI_ESCAPE)),
        ObjectMap::Column {
            term_type: TermType::Iri,
            ..
        } => Some(codes.map_or(IriForm::Any, IriForm::OneOf)),
        _ => None,
    }
}

/// An edge to a node that is not known yet to be in the same answer.
fn reference(iri: IriForm) -> EdgeTo {
    EdgeTo::Reference {
        iri,
        within: Vec::new(),
    }
}

/// Mark the edges to nodes that the same answer describes, wherever it does. The kinds
/// are those of one mapping, the root's first, already marked by [`mark_askable`].
///
/// A node that is nested in several places, as the banks of a payee and of its methods
/// are, can be one node in all of them. So can one that is named by its IRI, as when a
/// payee names one of its methods as the default. Such a reference needs no word from the
/// mapping if it is made from the same inputs as the node's own IRI: whoever asks about
/// the node makes this very request. Of another, the mapping has to say it (`said`). Its
/// node may be in another answer alone, and a query that looked for it here would miss it
/// without a sign.
fn mark_within(kinds: &mut [NodeKind], said: &[SameAnswer]) -> Result<()> {
    let targets: Vec<(IriForm, bool)> = kinds
        .iter()
        .map(|kind| (kind.iri.clone(), kind.askable))
        .collect();
    for (from, kind) in kinds.iter_mut().enumerate() {
        for (predicate, to) in &mut kind.edges {
            let (iri, nested, within) = match to {
                EdgeTo::Node { place, within } => (&targets[*place].0, Some(*place), within),
                EdgeTo::Reference { iri, within } => (&*iri, None, within),
            };
            let mut said = said.iter();
            let said = said.find(|said| said.from == from && said.predicate == *predicate);
            let places = targets.iter().enumerate();
            let here = places.filter(|(place, (kind, askable))| {
                // Of the roots, an answer is read only for those asked about.
                let is_here = said.is_some() || (nested.is_some() && !askable);
                nested == Some(*place)
                    || (is_here && *place != 0 && iri.may_equal(kind))
                    || (*askable && has_inputs_of(iri, kind, *place == 0))
            });
            *within = here.map(|(place, _)| place).collect();
            if let Some(said) = said.filter(|_| within.is_empty()) {
                return Err(HttpSourceError::mapping(
                    &*said.at,
                    format!(
                        "{SAME_ANSWER} is for the IRI of a node nested in this mapping, and none \
                         has such an IRI"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Whether two templates are alike but for the values they read of the response,
/// so that one IRI of both was made from the same inputs. A root that also holds
/// such values is not known by its inputs.
fn has_inputs_of(reference: &IriForm, kind: &IriForm, is_root: bool) -> bool {
    let (IriForm::Template(reference, _), IriForm::Template(kind, _)) = (reference, kind) else {
        return false;
    };
    let ours: Vec<_> = template_parts(reference).flatten().collect();
    let theirs: Vec<_> = template_parts(kind).flatten().collect();
    let is_input = |part: &TemplatePart<'_>| matches!(part, TemplatePart::Column(name) if name.starts_with(INPUT));
    ours.len() == theirs.len()
        && theirs.iter().any(is_input)
        && ours.iter().zip(&theirs).all(|(a, b)| match (a, b) {
            (TemplatePart::Column(_), TemplatePart::Column(_)) if !is_input(b) => !is_root,
            _ => a == b,
        })
}

/// Mark the kinds whose nodes a request can be made for: the root, and a nested
/// one whose IRI holds every input that the root's does. The root's IRI is then
/// made from the nested one's.
fn mark_askable(root: &Node, kinds: &mut [NodeKind]) {
    let by_input = |column: &&Column| matches!(column.source, Source::Input(_));
    let keys: Vec<&Column> = root.columns.iter().filter(|column| column.key).collect();
    let known = keys.iter().all(by_input);
    for (place, kind) in kinds.iter_mut().enumerate() {
        let holds_every_input = match &kind.iri {
            IriForm::Template(template, _) => TemplateReverser::new(template, IRI_ESCAPE)
                .is_some_and(|reverser| {
                    keys.iter()
                        .all(|key| reverser.columns().any(|column| column == key.name))
                }),
            IriForm::OneOf(_) => keys.is_empty(),
            IriForm::Any => false,
        };
        kind.askable = place == root.kind || (known && holds_every_input);
    }
}

/// `failure`: a path, or a list of them.
fn failure_paths(json: &Json) -> Result<Vec<Path>> {
    let at = "failure";
    let paths = match json {
        Json::Array(paths) => paths.as_slice(),
        one => std::slice::from_ref(one),
    };
    paths
        .iter()
        .map(|path| {
            let text = string(path, at)?;
            let refuse = |reason: String| HttpSourceError::mapping(at, reason);
            if !Path::is_path(text) {
                return Err(refuse(format!(
                    "`{text}` must be a path to what is there when the request failed, such as \
                     `$.fault`"
                )));
            }
            let path = Path::parse(text).map_err(refuse)?;
            if path.is_root() {
                return Err(refuse("`$` is there in every response".into()));
            }
            Ok(path)
        })
        .collect()
}

/// Where each input comes from, once every placeholder has a source and every
/// source a use.
fn check_inputs(
    subject_iri: &[&str],
    shape: &[&str],
    request: &RequestTemplate,
    node: &BTreeSet<String>,
) -> Result<Vec<Input>> {
    let used = request.inputs();
    let mut bound = HashSet::new();
    for name in shape {
        if subject_iri.contains(name) {
            return Err(HttpSourceError::mapping(
                "subject",
                format!("`{{{name}}}` is bound here and by the node's @id; rename one"),
            ));
        }
        if !bound.insert(*name) {
            return Err(HttpSourceError::mapping(
                "subject",
                format!("`{{{name}}}` is bound twice"),
            ));
        }
    }
    // Asked for without it, the response is the same for every value, and
    // would be credited to each subject that was looked up.
    let unused = subject_iri
        .iter()
        .map(|name| ("node > @id", name))
        .chain(shape.iter().map(|name| ("subject", name)))
        .find(|(_, name)| !used.contains(*name));
    if let Some((at, name)) = unused {
        return Err(HttpSourceError::mapping(
            at,
            format!("the request never uses `{{{name}}}`, so its response cannot depend on it"),
        ));
    }
    let unknown = |at: &str, name: &str| {
        HttpSourceError::mapping(
            at,
            format!(
                "nothing supplies `{{{name}}}`: it is not in the node's @id, bound in `subject`, \
                 or a `session.` or `new.` value"
            ),
        )
    };
    let known = |name: &str| subject_iri.contains(&name) || bound.contains(name);
    if let Some(name) = node.iter().find(|name| !known(name)) {
        return Err(unknown("node", name));
    }
    used.into_iter()
        .map(|name| {
            let source = if name.starts_with(SESSION) {
                InputSource::Session
            } else if is_per_call(name) {
                InputSource::Generated
            } else if subject_iri.contains(&name) {
                InputSource::SubjectIri
            } else if bound.contains(name) {
                InputSource::SubjectShape
            } else {
                return Err(unknown("request", name));
            };
            Ok(Input {
                name: name.to_owned(),
                source,
            })
        })
        .collect()
}

struct Compiler<'a> {
    name: &'a str,
    context: &'a Context,
    triples_maps: Vec<TriplesMap>,
    map_iris: usize,
    /// The inputs the node reads, in an `@id` or a value.
    node_inputs: BTreeSet<String>,
    kinds: Vec<NodeKind>,
    same_answer: Vec<SameAnswer>,
}

/// A reference that the mapping says is to a node of the same answer.
struct SameAnswer {
    at: String,
    /// The kind of node it is a property of, and the property.
    from: usize,
    predicate: String,
}

/// The node around the one being compiled.
struct Around<'a> {
    id: &'a Id,
    keys: Vec<String>,
    predicate: &'a str,
    /// Whether it, or a node around it, is one of many.
    of_many: bool,
}

/// A property, compiled.
enum Property {
    Value(ObjectMap, Option<Column>),
    List(ObjectMap, Field),
    Node,
}

impl Compiler<'_> {
    /// Compile the node `json`. `label` is the path of properties to it, empty
    /// for the root.
    fn node(
        &mut self,
        json: &Json,
        at: &str,
        label: &str,
        around: Option<&Around<'_>>,
    ) -> Result<Node> {
        let object = members(json, at)?;
        let from_at = format!("{at} > @from");
        let from = match json.get("@from") {
            Some(from) => Path::parse(string(from, &from_at)?)
                .map_err(|reason| HttpSourceError::mapping(&*from_at, reason))?,
            None => Path::root(),
        };
        let id_at = format!("{at} > @id");
        let Some(id) = json.get("@id") else {
            return Err(HttpSourceError::mapping(at, "a node needs an @id"));
        };
        let table = join_label(self.name, label);
        let mut columns: Vec<Column> = around
            .into_iter()
            .flat_map(|around| &around.keys)
            .map(|name| Column {
                name: name.clone(),
                source: Source::Around,
                key: true,
            })
            .collect();
        let id_text = string(id, &id_at)?;
        let id = self.id(id_text, &id_at, label, &mut columns)?;
        Self::check_id(&id, id_text, &id_at)?;
        let within_many = around.is_some_and(|around| around.of_many);

        // The edge from the node around this one, read from this one's rows.
        if let Some(around) = around {
            let mut edge = TriplesMap::new(self.next_map_iri(), &table);
            edge.subject_map = around.id.subject_map();
            self.triples_maps
                .push(edge.with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant(around.predicate),
                    object_map: id.object_map(),
                }));
        }
        let mut map = TriplesMap::new(self.next_map_iri(), &table);
        map.subject_map = id.subject_map();
        if let Some(types) = json.get("@type") {
            map.subject_map.classes = classes(types, self.context, &format!("{at} > @type"))?;
        }
        let kind = self.kinds.len();
        self.kinds.push(NodeKind {
            iri: id.form(),
            classes: map.subject_map.classes.clone(),
            predicates: Vec::new(),
            edges: Vec::new(),
            askable: false,
        });
        if !map.subject_map.classes.is_empty() {
            self.kinds[kind].predicates.push(rdf::TYPE.to_owned());
        }
        // Its place among the maps, ahead of those of what it holds.
        let place = self.triples_maps.len();
        let mut lists = Vec::new();
        let mut children = Vec::new();
        let mut predicates = HashSet::new();
        for (key, value) in object {
            if ["@from", "@id", "@type"].contains(&key.as_str()) {
                continue;
            }
            let at = format!("{at} > {key}");
            if key.starts_with('@') {
                return Err(HttpSourceError::mapping(
                    at,
                    "is not known here; a node has @from, @id, @type and properties",
                ));
            }
            let predicate = self.context.expand(key, &at)?;
            if !predicates.insert(predicate.clone()) {
                return Err(HttpSourceError::mapping(
                    at,
                    "the node has this property twice",
                ));
            }
            self.kinds[kind].predicates.push(predicate.clone());
            let label = join_label(label, key);
            let with_object = |map: TriplesMap, object_map| {
                map.with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant(&predicate),
                    object_map,
                })
            };
            let property = self.property(value, &at, &label, &mut columns)?;
            let to = match &property {
                Property::Value(object_map, column) => {
                    let field = column.as_ref().map(|column| &column.source);
                    let codes = field.and_then(|source| match source {
                        Source::Field(field) => field.convert.iris(),
                        _ => None,
                    });
                    reference_form(object_map, codes).map(reference)
                }
                Property::List(object_map, field) => {
                    reference_form(object_map, field.convert.iris()).map(reference)
                }
                Property::Node => Some(EdgeTo::Node {
                    place: self.kinds.len(),
                    within: Vec::new(),
                }),
            };
            if value.get(SAME_ANSWER).is_some() {
                self.same_answer.push(SameAnswer {
                    at: at.clone(),
                    from: kind,
                    predicate: predicate.clone(),
                });
            }
            let edge = to.map(|to| (predicate.clone(), to));
            self.kinds[kind].edges.extend(edge);
            match property {
                Property::Value(object_map, column) => {
                    columns.extend(column);
                    map = with_object(map, object_map);
                }
                Property::List(object_map, field) => {
                    let table = join_label(self.name, &label);
                    let mut list = TriplesMap::new(self.next_map_iri(), &table);
                    list.subject_map = id.subject_map();
                    self.triples_maps.push(with_object(list, object_map));
                    lists.push(List {
                        table,
                        column: label,
                        field,
                    });
                }
                Property::Node => {
                    let around = Around {
                        id: &id,
                        keys: columns
                            .iter()
                            .filter(|column| column.key)
                            .map(|column| column.name.clone())
                            .collect(),
                        predicate: &predicate,
                        of_many: within_many || from.is_many(),
                    };
                    children.push(self.node(value, &at, &label, Some(&around))?);
                }
            }
        }
        self.triples_maps.insert(place, map);
        let node = Node {
            at: at.to_owned(),
            kind,
            iri: id.subject_map(),
            from,
            table,
            columns,
            lists,
            children,
        };
        // One IRI for many nodes would put the values of all of them on it.
        let is_many = node.from.is_many();
        if !node.is_told_apart() && (is_many || (within_many && node.reads_response())) {
            let many = if is_many {
                format!("`{}` reads many nodes", node.from)
            } else {
                "a node around this one is read with `[*]`".to_owned()
            };
            return Err(HttpSourceError::mapping(
                id_at,
                format!(
                    "{many}, and `{id_text}` is the same IRI for each; build it from a value of \
                     the node, such as `{{$.id}}`"
                ),
            ));
        }
        Ok(node)
    }

    fn next_map_iri(&mut self) -> String {
        self.map_iris += 1;
        format!("urn:fluree:api-mapping:{}#{}", self.name, self.map_iris)
    }

    /// Refuse an `@id` that a subject could not be looked up by.
    fn check_id(id: &Id, written: &str, at: &str) -> Result<()> {
        if let Id::Template(template) = id {
            let has_input = template_parts(template).any(
                |part| matches!(part, Ok(TemplatePart::Column(name)) if name.starts_with(INPUT)),
            );
            if has_input && TemplateReverser::new(template, IRI_ESCAPE).is_none() {
                return Err(HttpSourceError::mapping(
                    at,
                    format!(
                        "the inputs of `{written}` cannot be read back from an IRI: each \
                         placeholder must end it, or be followed by a character that a value \
                         always escapes, such as `/`"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// An `@id`: a path to a whole IRI, or an IRI with placeholders, whose
    /// values become key columns.
    fn id(&mut self, text: &str, at: &str, label: &str, columns: &mut Vec<Column>) -> Result<Id> {
        let refuse = |reason: String| HttpSourceError::mapping(at, reason);
        if Path::is_path(text) {
            let path = Path::parse(text).map_err(refuse)?;
            if path.is_many() {
                return Err(refuse(format!("`{text}` would give the node many IRIs")));
            }
            let name = join_label(label, "@id");
            columns.push(Column {
                name: name.clone(),
                source: Source::Field(Field {
                    from: From::Path(path),
                    convert: Convert::Iri,
                }),
                key: true,
            });
            return Ok(Id::Column(name));
        }
        let template = self.iri_template(text, at)?;
        if let Some(iri) = template.as_constant() {
            return Ok(Id::Constant(iri.to_owned()));
        }
        let r2rml = self.over_columns(&template, label, columns, true);
        Ok(Id::Template(r2rml))
    }

    /// `text` as an IRI with placeholders, its prefix expanded.
    fn iri_template(&mut self, text: &str, at: &str) -> Result<Template> {
        let refuse = |reason: String| HttpSourceError::mapping(at, reason);
        let mut template = Template::parse(text).map_err(refuse)?;
        if let Some(name) = template.as_constant() {
            template.parts = vec![Part::Text(self.context.expand(name, at)?)];
            return Ok(template);
        }
        match template.parts.first_mut() {
            Some(Part::Text(start)) => *start = self.context.expand_start(start, at)?,
            _ => {
                return Err(refuse(format!(
                    "`{text}` must start with a scheme or a prefix; if the response holds the \
                     whole IRI, give its path alone, such as `$.url`"
                )))
            }
        }
        if let Some(name) = template.inputs().find(|name| is_per_call(name)) {
            return Err(refuse(format!(
                "`{{{name}}}` comes with the call and cannot be part of an IRI"
            )));
        }
        // Each value is escaped, so any stand-in shows whether the rest is
        // an IRI.
        let filled: String = template
            .parts
            .iter()
            .map(|part| match part {
                Part::Text(text) => text.as_str(),
                Part::Input(_) | Part::Value(_) => "x",
            })
            .collect();
        if !is_absolute_iri(&filled) {
            return Err(refuse(format!("`{text}` does not make an IRI")));
        }
        self.node_inputs
            .extend(template.inputs().map(ToOwned::to_owned));
        Ok(template)
    }

    /// `template` over columns of the node's table, which are added to
    /// `columns`.
    fn over_columns(
        &self,
        template: &Template,
        label: &str,
        columns: &mut Vec<Column>,
        key: bool,
    ) -> String {
        let mut out = String::new();
        for part in &template.parts {
            let (name, source) = match part {
                Part::Text(text) => {
                    push_template_escaped(&mut out, text);
                    continue;
                }
                Part::Input(name) => (format!("{INPUT}{name}"), Source::Input(name.clone())),
                // By label: `$.id` is another value in each node.
                Part::Value(path) => (
                    join_label(label, &format!("@{path}")),
                    Source::Text(path.clone()),
                ),
            };
            out.push('{');
            push_template_escaped(&mut out, &name);
            out.push('}');
            match columns.iter_mut().find(|column| column.name == name) {
                Some(column) => column.key |= key,
                None => columns.push(Column { name, source, key }),
            }
        }
        out
    }

    /// Compile a property's value. `label` names its column.
    fn property(
        &mut self,
        json: &Json,
        at: &str,
        label: &str,
        columns: &mut Vec<Column>,
    ) -> Result<Property> {
        match json {
            Json::String(_) => {
                let from = self.read_from(json, at)?;
                match from {
                    From::Template(template) if template.as_constant().is_some() => {
                        Term::parse(json, self.context, at)
                            .map(|term| Property::Value(constant_object(term), None))
                    }
                    from => Ok(value(
                        label,
                        Field {
                            from,
                            convert: Convert::String,
                        },
                        TermType::Literal,
                        None,
                        None,
                    )),
                }
            }
            Json::Object(members)
                if json.get("@value").is_some() || json.get("@firstOf").is_some() =>
            {
                self.value(json, members, at, label, columns)
            }
            Json::Object(members) => {
                let is_reference = |(key, _): &(String, Json)| key == "@id" || key == SAME_ANSWER;
                let Some(id) = json.get("@id").filter(|_| members.iter().all(is_reference)) else {
                    return Ok(Property::Node);
                };
                if json
                    .get(SAME_ANSWER)
                    .is_some_and(|it| *it != Json::Bool(true))
                {
                    return Err(HttpSourceError::mapping(
                        at,
                        format!("{SAME_ANSWER} can only be true"),
                    ));
                }
                self.reference(id, &format!("{at} > @id"), label, columns)
            }
            other => Err(HttpSourceError::mapping(
                at,
                format!(
                    "must be a string, a value ({{\"@value\": …}}) or a node, not {}",
                    other.kind()
                ),
            )),
        }
    }

    /// The `@id` of `{"@id": …}` alone: an edge to a node by its IRI.
    fn reference(
        &mut self,
        json: &Json,
        at: &str,
        label: &str,
        columns: &mut Vec<Column>,
    ) -> Result<Property> {
        let text = string(json, at)?;
        if Path::is_path(text) {
            let path = Path::parse(text).map_err(|r| HttpSourceError::mapping(at, r))?;
            let field = Field {
                from: From::Path(path),
                convert: Convert::Iri,
            };
            return Ok(value(label, field, TermType::Iri, None, None));
        }
        let template = self.iri_template(text, at)?;
        let id = match template.as_constant() {
            Some(iri) => Id::Constant(iri.to_owned()),
            None => Id::Template(self.over_columns(&template, label, columns, false)),
        };
        Ok(Property::Value(id.object_map(), None))
    }

    /// `{"@value": …}`, or `{"@firstOf": […]}`.
    fn value(
        &mut self,
        json: &Json,
        members: &[(String, Json)],
        at: &str,
        label: &str,
        columns: &mut Vec<Column>,
    ) -> Result<Property> {
        only(
            members,
            &[
                "@value",
                "@firstOf",
                "@type",
                "@language",
                "@format",
                "@map",
                "@default",
            ],
            at,
        )?;
        let refuse = |reason: String| HttpSourceError::mapping(at, reason);
        let has = |key: &str| json.get(key).is_some();
        let from = match (json.get("@value"), json.get("@firstOf")) {
            (Some(read), None) => {
                if is_iri_value(json, at)? && !has("@map") && !has("@default") {
                    return self.reference(read, at, label, columns);
                }
                self.read_from(read, at)?
            }
            (None, Some(each)) => {
                if is_iri_value(json, at)? && !has("@map") {
                    return Err(refuse(
                        "@firstOf is for a value, not for an IRI; its @type cannot be @id".into(),
                    ));
                }
                self.first_of(each, &format!("{at} > @firstOf"))?
            }
            _ => return Err(refuse("needs a @value or a @firstOf, and not both".into())),
        };
        if from.as_constant().is_some() {
            if has("@map") || has("@format") {
                return Err(refuse(
                    "a value that is written out needs no conversion".into(),
                ));
            }
            return Term::parse(json, self.context, at)
                .map(|term| Property::Value(constant_object(term), None));
        }
        if let Some(codes) = json.get("@map") {
            if has("@type") || has("@language") || has("@format") {
                return Err(refuse(
                    "the entries of a @map are terms already; give each its own @type".into(),
                ));
            }
            return self.codes(from, codes, json.get("@default"), at, label);
        }
        if has("@default") {
            return Err(refuse("@default is for a code missing from a @map".into()));
        }
        let (datatype, language) = datatype_and_language(json, self.context, at)?;
        let convert = match (&datatype, json.get("@format")) {
            (_, Some(pattern)) => {
                let date_only = match datatype.as_deref() {
                    Some(xsd::DATE) => true,
                    Some(xsd::DATE_TIME) => false,
                    _ => {
                        return Err(refuse(
                            "@format is for an @type of xsd:date or xsd:dateTime".into(),
                        ))
                    }
                };
                let written = string(pattern, at)?.to_owned();
                Convert::Date {
                    format: DateFormat::parse(&written, date_only).map_err(refuse)?,
                    written,
                }
            }
            (Some(datatype), None) => Convert::Typed {
                datatype: datatype.clone(),
                written: json
                    .get("@type")
                    .and_then(Json::as_str)
                    .unwrap_or(datatype)
                    .to_owned(),
            },
            (None, None) => Convert::String,
        };
        let field = Field { from, convert };
        check_written_out(&field, at)?;
        Ok(value(label, field, TermType::Literal, datatype, language))
    }

    /// `@firstOf`: what to read a value from, in the order to look.
    fn first_of(&mut self, json: &Json, at: &str) -> Result<From> {
        let refuse = |reason: String| HttpSourceError::mapping(at, reason);
        let Json::Array(each) = json else {
            return Err(refuse(format!("must be a list, not {}", json.kind())));
        };
        if each.len() < 2 {
            return Err(refuse("needs two or more; for one, use @value".into()));
        }
        let mut read = Vec::with_capacity(each.len());
        for (place, one) in each.iter().enumerate() {
            let from = self.read_from(one, at)?;
            if matches!(&from, From::Path(path) if path.is_many()) {
                return Err(refuse(format!(
                    "`{}` reads many values, and this takes one",
                    string(one, at)?
                )));
            }
            if from.as_constant().is_some() && place + 1 < each.len() {
                return Err(refuse(format!(
                    "what follows `{}` is never read, since that is always there",
                    string(one, at)?
                )));
            }
            read.push(from);
        }
        Ok(From::First(read))
    }

    /// `@map`: a term for each code.
    fn codes(
        &self,
        from: From,
        codes: &Json,
        default: Option<&Json>,
        at: &str,
        label: &str,
    ) -> Result<Property> {
        let map_at = format!("{at} > @map");
        let mut texts = Vec::new();
        let mut kind: Option<(TermType, Option<String>, Option<String>)> = None;
        let mut add = |json: &Json, at: &str| -> Result<String> {
            let (text, this) = match Term::parse(json, self.context, at)? {
                Term::Iri(iri) => (iri, (TermType::Iri, None, None)),
                Term::Literal {
                    value,
                    datatype,
                    language,
                } => (value, (TermType::Literal, datatype, language)),
            };
            match &kind {
                Some(kind) if *kind != this => Err(HttpSourceError::mapping(
                    at,
                    "every entry of a @map must be the same kind of term: all IRIs, or all \
                     values of one @type or @language",
                )),
                _ => {
                    kind = Some(this);
                    Ok(text)
                }
            }
        };
        for (code, term) in members(codes, &map_at)? {
            texts.push((code.clone(), add(term, &format!("{map_at} > {code}"))?));
        }
        let default = match default {
            None => None,
            Some(Json::Null) => Some(None),
            Some(term) => Some(Some(add(term, &format!("{at} > @default"))?)),
        };
        let kind = kind.filter(|_| !texts.is_empty());
        let Some((term_type, datatype, language)) = kind else {
            return Err(HttpSourceError::mapping(map_at, "has no codes"));
        };
        let field = Field {
            from,
            convert: Convert::Codes {
                codes: texts,
                default,
            },
        };
        check_written_out(&field, at)?;
        Ok(value(label, field, term_type, datatype, language))
    }

    /// What a `@value` is read from: a path, or text with placeholders.
    fn read_from(&mut self, json: &Json, at: &str) -> Result<From> {
        let refuse = |reason: String| HttpSourceError::mapping(at, reason);
        let text = string(json, at)?;
        if Path::is_path(text) {
            return Path::parse(text).map(From::Path).map_err(refuse);
        }
        let template = Template::parse(text).map_err(refuse)?;
        if let Some(name) = template.inputs().find(|name| is_per_call(name)) {
            return Err(refuse(format!(
                "`{{{name}}}` comes with the call and cannot be part of a value"
            )));
        }
        self.node_inputs
            .extend(template.inputs().map(ToOwned::to_owned));
        Ok(From::Template(template))
    }
}

/// Refuse a `@firstOf` that ends in text no term can be made of. It would be an
/// error in the first response that has none of the others.
fn check_written_out(field: &Field, at: &str) -> Result<()> {
    let From::First(each) = &field.from else {
        return Ok(());
    };
    let Some(text) = each.iter().find_map(From::as_constant) else {
        return Ok(());
    };
    let why = match convert_text(&field.convert, text, at) {
        Ok(_) => return Ok(()),
        Err(HttpSourceError::Response { reason, .. }) => reason,
        Err(_) => "is not one of the codes".to_owned(),
    };
    Err(HttpSourceError::mapping(at, format!("`{text}` {why}")))
}

/// A property read from the response, in a column named `label`.
fn value(
    label: &str,
    field: Field,
    term_type: TermType,
    datatype: Option<String>,
    language: Option<String>,
) -> Property {
    let object_map = ObjectMap::Column {
        column: label.to_owned(),
        // R2RML's default for a column with no datatype, and the ledger's.
        datatype: datatype.filter(|d| d != xsd::STRING),
        language,
        term_type,
    };
    if matches!(&field.from, From::Path(path) if path.is_many()) {
        return Property::List(object_map, field);
    }
    let column = Column {
        name: label.to_owned(),
        source: Source::Field(field),
        key: false,
    };
    Property::Value(object_map, Some(column))
}

fn constant_object(term: Term) -> ObjectMap {
    ObjectMap::Constant {
        value: match term {
            Term::Iri(iri) => ConstantValue::Iri(iri),
            Term::Literal {
                value,
                datatype,
                language,
            } => ConstantValue::Literal {
                value,
                datatype: datatype.filter(|d| d != xsd::STRING),
                language,
            },
        },
    }
}

/// `part` within what `label` names, either of which may be empty.
fn join_label(label: &str, part: &str) -> String {
    match (label, part) {
        ("", part) => part.to_owned(),
        (label, "") => label.to_owned(),
        (label, part) => format!("{label}{THEN}{part}"),
    }
}

/// Refuse mappings of one source that would each supply a property of the same
/// nodes: a query could not tell which of them to ask.
pub fn check_together(mappings: &[ApiMapping]) -> Result<()> {
    for (i, second) in mappings.iter().enumerate() {
        for first in &mappings[..i] {
            let clash = |reason: String| HttpSourceError::Together {
                first: first.name.clone(),
                second: second.name.clone(),
                reason,
            };
            if first.name == second.name {
                return Err(clash("have the same name".into()));
            }
            let shared = first.triples_maps.iter().find_map(|a| {
                second.triples_maps.iter().find_map(|b| {
                    let nodes = nodes_of(a).filter(|nodes| nodes_of(b).as_ref() == Some(nodes))?;
                    let of_b = predicates_of(b);
                    let predicate = predicates_of(a).into_iter().find(|p| of_b.contains(p))?;
                    Some((nodes, predicate))
                })
            });
            if let Some((nodes, predicate)) = shared {
                return Err(clash(format!(
                    "both supply <{predicate}> of the nodes `{nodes}`; each property of a node \
                     must come from one mapping"
                )));
            }
        }
    }
    Ok(())
}

/// The IRIs a map gives its subjects, placeholders unnamed; `None` for IRIs
/// read whole from a response, which could be any.
fn nodes_of(map: &TriplesMap) -> Option<String> {
    let subject = &map.subject_map;
    if let Some(iri) = &subject.constant {
        return Some(iri.clone());
    }
    let mut nodes = String::new();
    for part in template_parts(subject.template.as_deref()?) {
        match part.ok()? {
            TemplatePart::Literal(text) => nodes.push_str(text),
            TemplatePart::Column(_) => nodes.push_str("{}"),
        }
    }
    Some(nodes)
}

pub(crate) fn predicates_of(map: &TriplesMap) -> Vec<&str> {
    let of_class = (!map.subject_map.classes.is_empty()).then_some(rdf::TYPE);
    map.predicate_object_maps
        .iter()
        .filter_map(|pom| pom.predicate_map.as_constant())
        .chain(of_class)
        .collect()
}
