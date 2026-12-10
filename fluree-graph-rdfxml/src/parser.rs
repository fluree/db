//! The RDF/XML grammar (RDF 1.1 XML Syntax §7, with the RDF 1.2 additions),
//! read from XML events into a [`GraphSink`].
//!
//! The reader keeps one frame per open element. A frame's kind says what its
//! children may be: the `rdf:RDF` document element and a property element
//! holding a node hold node elements; a node element holds property
//! elements; a `parseType="Literal"` element holds XML that becomes the
//! literal. Triples are emitted as soon as their three terms are known, so
//! memory is bounded by the document's nesting, not its size.
//!
//! A top-level node element is one statement for the sink
//! ([`GraphSink::end_statement`]): the literals it creates are not used once
//! it closes.

use std::collections::HashSet;
use std::sync::Arc;

use fluree_graph_ir::syntax::{is_lang_tag_body, is_ncname};
use fluree_graph_ir::{CollectionStyle, Datatype, GraphSink, SinkError, TermId};
use fluree_vocab::iri::{is_absolute_iri, resolve_iri};
use fluree_vocab::rdf;
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::name::QName;
use quick_xml::{Reader, XmlVersion};

use crate::entities::{Entities, MAX_ENTITY_DEPTH};
use crate::error::{line_column, RdfXmlError, Result};
use crate::namespaces::{Namespaces, Resolved, XML_NS};
use crate::xml_literal::{Binding, CapturedAttr, XmlLiteral};

const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
const XML: &str = XML_NS;
const ITS: &str = "http://www.w3.org/2005/11/its";

/// Replacement text a document may expand its entities to: generous for
/// namespace entities used on every line, and bounded against amplification.
fn entity_budget(input_len: usize) -> usize {
    input_len.saturating_mul(16).saturating_add(16 << 20)
}

/// How a document is read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RdfXmlOptions {
    /// How `rdf:parseType="Collection"` reaches the sink. The default,
    /// [`CollectionStyle::IndexedItems`], is what Turtle's `( … )` produces
    /// on ingest; [`CollectionStyle::Spine`] is the RDF the syntax denotes.
    pub collections: CollectionStyle,
    /// The document's base IRI (where it was retrieved from), against which
    /// relative references resolve until an `xml:base` says otherwise. With
    /// neither, a relative reference is an error.
    pub base: Option<String>,
}

impl RdfXmlOptions {
    /// Ingest defaults: indexed list items, no base.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the collection style.
    pub fn with_collections(mut self, collections: CollectionStyle) -> Self {
        self.collections = collections;
        self
    }

    /// Set the document base IRI.
    pub fn with_base(mut self, base: impl Into<String>) -> Self {
        self.base = Some(base.into());
        self
    }
}

/// Read an RDF/XML document into `sink` with the ingest defaults.
pub fn parse<S: GraphSink + ?Sized>(input: &str, sink: &mut S) -> Result<()> {
    parse_with_options(input, sink, &RdfXmlOptions::default())
}

/// Read an RDF/XML document into `sink`.
pub fn parse_with_options<S: GraphSink + ?Sized>(
    input: &str,
    sink: &mut S,
    options: &RdfXmlOptions,
) -> Result<()> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut parser = Parser {
        input,
        reader: Reader::from_str(input),
        namespaces: Namespaces::default(),
        sink,
        collections: options.collections,
        entities: Entities::new(entity_budget(input.len())),
        stack: Vec::new(),
        ids: HashSet::new(),
        root_base: options.base.as_deref().map(Arc::from),
        seen_root: false,
        emitted: false,
        pos: 0,
        scratch: String::new(),
    };
    let result = parser.run();
    if result.is_err() && parser.emitted {
        parser.sink.abort_statement();
    }
    result
}

/// The `xml:base`, `xml:lang`, `its:dir` and `rdf:version` in force on an
/// element.
#[derive(Clone, Default)]
struct Scope {
    base: Option<Arc<str>>,
    lang: Option<Arc<str>>,
    dir: Option<Arc<str>>,
    /// `rdf:version`. A document without one is read as RDF 1.1 RDF/XML: no
    /// base direction and no triple terms (RDF/XML 1.2 §5.1.2).
    version: Option<Arc<str>>,
}

impl Scope {
    /// Whether RDF 1.2 triple terms are read: a version that announces them
    /// (`1.2-basic` does not).
    fn triple_terms(&self) -> bool {
        self.version.as_deref().is_some_and(|v| v != "1.2-basic")
    }
}

/// What a triple carries besides itself: an `rdf:ID` reification and an
/// RDF 1.2 `rdf:annotation` reifier.
#[derive(Clone, Copy, Default)]
struct Reify {
    id: Option<TermId>,
    annotation: Option<TermId>,
}

impl Reify {
    fn is_some(&self) -> bool {
        self.id.is_some() || self.annotation.is_some()
    }
}

/// A property element's attributes that only an empty element may carry.
#[derive(Default)]
struct EmptyAttrs {
    resource: Option<String>,
    node_id: Option<String>,
    /// Property attributes, as (predicate IRI, value).
    properties: Vec<(String, String)>,
}

impl EmptyAttrs {
    fn is_empty(&self) -> bool {
        self.resource.is_none() && self.node_id.is_none() && self.properties.is_empty()
    }
}

/// A property element whose content is not known yet.
struct Pending {
    subject: TermId,
    predicate: TermId,
    reify: Reify,
    datatype: Option<String>,
    empty: EmptyAttrs,
    text: String,
    /// The node element it holds, once one opens.
    object: Option<TermId>,
}

/// A `parseType="Collection"` element.
struct Collection {
    subject: TermId,
    predicate: TermId,
    reify: Reify,
    items: Vec<TermId>,
}

/// A `parseType="Literal"` element.
struct Literal {
    subject: TermId,
    predicate: TermId,
    reify: Reify,
    xml: XmlLiteral,
}

/// A `parseType="Triple"` element (RDF 1.2): the one triple its node
/// element describes becomes a triple term instead of being asserted.
struct TripleTerm {
    subject: TermId,
    predicate: TermId,
    reify: Reify,
    captured: Vec<(TermId, TermId, TermId)>,
}

enum Kind {
    /// `rdf:RDF`: node elements.
    Rdf,
    /// A node element, or a `parseType="Resource"` property element: the
    /// property elements of `subject`. `li` numbers the next `rdf:li`.
    Node {
        subject: TermId,
        li: u32,
    },
    Property(Box<Pending>),
    Collection(Box<Collection>),
    Literal(Box<Literal>),
    Triple(Box<TripleTerm>),
    /// A `parseType="Triple"` element with no `rdf:version` in force, which
    /// RDF 1.1 does not define: skipped with its content. `depth` counts its
    /// open descendants.
    Ignored {
        depth: usize,
    },
}

struct Frame {
    scope: Scope,
    kind: Kind,
}

/// An attribute, classified.
enum Attr {
    /// `rdf:<local>` (or one of the unqualified spellings RDF/XML reads as one).
    Rdf(String),
    /// `xml:lang` / `xml:base`.
    Xml(String),
    /// `its:dir` / `its:version`.
    Its(String),
    /// Any other attribute: a property attribute with this predicate IRI.
    Property(String),
    /// A namespace declaration, or an `xml…` attribute RDF/XML ignores.
    Ignored,
}

struct Parser<'i, 's, S: GraphSink + ?Sized> {
    input: &'i str,
    reader: Reader<&'i [u8]>,
    /// The namespace bindings in force, with declared values expanded.
    namespaces: Namespaces,
    sink: &'s mut S,
    collections: CollectionStyle,
    entities: Entities,
    stack: Vec<Frame>,
    /// The IRIs `rdf:ID` has named, each of which may be named once.
    ids: HashSet<String>,
    root_base: Option<Arc<str>>,
    seen_root: bool,
    /// Whether the current statement has emitted anything.
    emitted: bool,
    /// Byte offset of the event being read, for errors.
    pos: usize,
    scratch: String,
}

impl<S: GraphSink + ?Sized> Parser<'_, '_, S> {
    fn run(&mut self) -> Result<()> {
        loop {
            self.pos = usize::try_from(self.reader.buffer_position()).unwrap_or(usize::MAX);
            let event = match self.reader.read_event() {
                Ok(event) => event,
                Err(e) => {
                    self.pos = usize::try_from(self.reader.error_position()).unwrap_or(0);
                    return Err(self.syntax(format!("malformed XML: {e}")));
                }
            };
            match event {
                Event::Start(e) => {
                    self.declare_namespaces(&e)?;
                    self.open(&e, false)?;
                }
                Event::Empty(e) => {
                    self.declare_namespaces(&e)?;
                    self.open(&e, true)?;
                    self.namespaces.close();
                }
                Event::End(_) => {
                    self.close()?;
                    self.namespaces.close();
                }
                Event::Text(t) => self.text(&t.xml10_content())?,
                Event::CData(c) => self.text(&c.xml10_content())?,
                Event::GeneralRef(r) => self.reference(&r)?,
                Event::DocType(d) => {
                    let content = d.into_inner();
                    self.entities
                        .declare(&content)
                        .map_err(|m| self.syntax(m))?;
                }
                Event::PI(pi) => {
                    if let Some(Frame {
                        kind: Kind::Literal(lit),
                        ..
                    }) = self.stack.last_mut()
                    {
                        lit.xml.processing_instruction(pi.target(), pi.content());
                    }
                }
                Event::Decl(_) | Event::Comment(_) => {}
                Event::Eof => break,
            }
        }
        if !self.seen_root {
            return Err(self.syntax("the document has no root element".to_string()));
        }
        // A document cut off mid-element would otherwise yield what was read
        // before the cut, and a sync would retract everything after it.
        if !self.stack.is_empty() {
            return Err(self.syntax(format!(
                "the document ends with {} element(s) still open; is it truncated?",
                self.stack.len()
            )));
        }
        Ok(())
    }

    // ----- errors -----

    fn at(&self) -> (usize, usize) {
        line_column(self.input, self.pos)
    }

    fn syntax(&self, message: String) -> RdfXmlError {
        let (line, column) = self.at();
        RdfXmlError::Syntax {
            line,
            column,
            message,
        }
    }

    fn unsupported(&self, message: String) -> RdfXmlError {
        let (line, column) = self.at();
        RdfXmlError::Unsupported {
            line,
            column,
            message,
        }
    }

    fn sink_error(&self, source: SinkError) -> RdfXmlError {
        let (line, column) = self.at();
        RdfXmlError::Sink {
            line,
            column,
            source,
        }
    }

    // ----- names, attributes, IRIs -----

    /// The IRI an element's qualified name stands for.
    fn element_iri(&self, name: QName<'_>) -> Result<String> {
        let (ns, local) = self.namespaces.element(name.as_ref());
        match ns {
            Resolved::Bound(ns) => Ok(format!("{ns}{local}")),
            Resolved::Unbound => Err(self.syntax(format!(
                "element <{}> has no namespace; RDF/XML names every node and property with one",
                name.as_ref()
            ))),
            Resolved::Unknown(prefix) => {
                Err(self.syntax(format!("undeclared namespace prefix '{prefix}'")))
            }
        }
    }

    /// Bind the namespaces an element declares, for it and its descendants.
    /// A declared value is an attribute value: its entity and character
    /// references are expanded before it binds.
    fn declare_namespaces(&mut self, e: &BytesStart<'_>) -> Result<()> {
        let mut decls = Vec::new();
        for attr in e.attributes() {
            let attr = attr.map_err(|err| self.syntax(format!("malformed attribute: {err}")))?;
            let key = attr.key.as_ref();
            let prefix = if key == "xmlns" {
                ""
            } else if let Some(prefix) = key.strip_prefix("xmlns:") {
                prefix
            } else {
                continue;
            };
            let ns = self.attr_value(&attr)?;
            match prefix {
                "xmlns" => {
                    return Err(self.syntax("the prefix 'xmlns' cannot be declared".to_string()))
                }
                "xml" if ns != XML_NS => {
                    return Err(
                        self.syntax(format!("the prefix 'xml' is bound to {XML_NS}, not '{ns}'"))
                    )
                }
                "" => {}
                _ if ns.is_empty() => {
                    return Err(self.syntax(format!(
                        "the prefix '{prefix}' cannot be bound to an empty namespace"
                    )))
                }
                _ => {}
            }
            decls.push((prefix.to_string(), ns));
        }
        self.namespaces.open(decls);
        Ok(())
    }

    fn classify(&self, key: QName<'_>) -> Result<Attr> {
        let raw = key.as_ref();
        if raw == "xmlns" || raw.starts_with("xmlns:") {
            return Ok(Attr::Ignored);
        }
        let (ns, local) = self.namespaces.attribute(raw);
        match ns {
            Resolved::Bound(ns) if ns == RDF => Ok(Attr::Rdf(local.to_string())),
            Resolved::Bound(ns) if ns == XML => match local {
                "lang" | "base" => Ok(Attr::Xml(local.to_string())),
                _ => Ok(Attr::Ignored),
            },
            Resolved::Bound(ns) if ns == ITS => Ok(Attr::Its(local.to_string())),
            Resolved::Bound(ns) => {
                let prefix = key.prefix().map(|p| p.as_ref().to_ascii_lowercase());
                if prefix.is_some_and(|p| p.starts_with("xml")) {
                    Ok(Attr::Ignored)
                } else {
                    Ok(Attr::Property(format!("{ns}{local}")))
                }
            }
            Resolved::Unbound => {
                if local.to_ascii_lowercase().starts_with("xml") {
                    return Ok(Attr::Ignored);
                }
                // RDF/XML §6.1.4: these unqualified names are read as the rdf:
                // attributes they were once written as.
                match local {
                    "ID" | "about" | "resource" | "parseType" | "type" => {
                        Ok(Attr::Rdf(local.to_string()))
                    }
                    _ => Err(self.syntax(format!(
                        "attribute '{local}' has no namespace; RDF/XML properties need one"
                    ))),
                }
            }
            Resolved::Unknown(prefix) => {
                Err(self.syntax(format!("undeclared namespace prefix '{prefix}'")))
            }
        }
    }

    /// An attribute's value, normalized, with entity references expanded.
    fn attr_value(&self, value: &quick_xml::events::attributes::Attribute<'_>) -> Result<String> {
        let entities = &self.entities;
        value
            .normalized_value_with(XmlVersion::Implicit1_0, MAX_ENTITY_DEPTH, |name| {
                entities.get(name)
            })
            .map(std::borrow::Cow::into_owned)
            .map_err(|e| {
                if entities.exhausted() {
                    self.syntax(entities.unresolved(""))
                } else {
                    self.syntax(format!("invalid attribute value: {e}"))
                }
            })
    }

    /// `reference` resolved against the base in `scope`.
    fn resolve(&self, scope: &Scope, reference: &str) -> Result<String> {
        if is_absolute_iri(reference) {
            return Ok(reference.to_string());
        }
        match &scope.base {
            Some(base) => Ok(resolve_iri(base, reference)),
            None => Err(self.syntax(format!(
                "relative IRI '{reference}' has no base to resolve against; add an \
                 absolute xml:base to the document element, or write the IRI in full"
            ))),
        }
    }

    /// The IRI `rdf:ID="id"` names, checked for its grammar and uniqueness.
    fn id_iri(&mut self, scope: &Scope, id: &str) -> Result<TermId> {
        if !is_ncname(id) {
            return Err(self.syntax(format!("rdf:ID '{id}' is not an XML NCName")));
        }
        let iri = self.resolve(scope, &format!("#{id}"))?;
        if !self.ids.insert(iri.clone()) {
            return Err(self.syntax(format!("rdf:ID '{id}' names {iri} a second time")));
        }
        Ok(self.sink.term_iri(&iri))
    }

    fn node_id(&mut self, label: &str) -> Result<TermId> {
        if !is_ncname(label) {
            return Err(self.syntax(format!("rdf:nodeID '{label}' is not an XML NCName")));
        }
        Ok(self.sink.term_blank(Some(label)))
    }

    fn rdf(&mut self, local: &str) -> TermId {
        self.scratch.clear();
        self.scratch.push_str(RDF);
        self.scratch.push_str(local);
        self.sink.term_iri(&self.scratch)
    }

    /// A plain or language-tagged literal in `scope`, or a typed one.
    fn literal(&mut self, scope: &Scope, value: &str, datatype: Option<&str>) -> TermId {
        match (datatype, &scope.lang) {
            (Some(dt), _) => self.sink.term_literal(value, Datatype::from_iri(dt), None),
            (None, Some(lang)) => {
                let tag = match (&scope.dir, &scope.version) {
                    (Some(dir), Some(_)) => rdf::with_base_direction(lang, dir),
                    _ => lang.to_string(),
                };
                self.sink
                    .term_literal(value, Datatype::rdf_lang_string(), Some(&tag))
            }
            (None, None) => self.sink.term_literal(value, Datatype::xsd_string(), None),
        }
    }

    // ----- emission -----

    /// The innermost `parseType="Triple"` being read, which takes triples
    /// instead of the sink.
    fn capture(&mut self) -> Option<&mut TripleTerm> {
        self.stack.iter_mut().rev().find_map(|f| match &mut f.kind {
            Kind::Triple(t) => Some(t.as_mut()),
            _ => None,
        })
    }

    fn triple(&mut self, s: TermId, p: TermId, o: TermId) -> Result<()> {
        if let Some(capture) = self.capture() {
            capture.captured.push((s, p, o));
            return Ok(());
        }
        self.emitted = true;
        self.sink
            .emit_triple(s, p, o)
            .map_err(|e| self.sink_error(e))
    }

    /// A property's triple, with its reification and annotation.
    fn property(&mut self, s: TermId, p: TermId, o: TermId, reify: Reify) -> Result<()> {
        self.triple(s, p, o)?;
        if let Some(id) = reify.id {
            let ty = self.rdf("type");
            let statement = self.rdf("Statement");
            let subject = self.rdf("subject");
            let predicate = self.rdf("predicate");
            let object = self.rdf("object");
            self.triple(id, ty, statement)?;
            self.triple(id, subject, s)?;
            self.triple(id, predicate, p)?;
            self.triple(id, object, o)?;
        }
        if let Some(reifier) = reify.annotation {
            if self.capture().is_some() {
                return Err(
                    self.unsupported("an annotation inside rdf:parseType=\"Triple\"".to_string())
                );
            }
            if !self.sink.supports_reified_triples() {
                return Err(self.unsupported(
                    "rdf:annotation: this ingest path does not store RDF 1.2 reifications"
                        .to_string(),
                ));
            }
            self.emitted = true;
            self.sink
                .emit_reified_triple(s, p, o, reifier)
                .map_err(|e| self.sink_error(e))?;
        }
        Ok(())
    }

    // ----- events -----

    fn open(&mut self, e: &BytesStart<'_>, empty: bool) -> Result<()> {
        if let Some(Frame {
            kind: Kind::Ignored { depth },
            ..
        }) = self.stack.last_mut()
        {
            if !empty {
                *depth += 1;
            }
            return Ok(());
        }
        if let Some(Frame {
            kind: Kind::Literal(_),
            ..
        }) = self.stack.last()
        {
            self.literal_start(e)?;
            if empty {
                self.literal_end();
            }
            return Ok(());
        }

        let parent_scope = match self.stack.last() {
            Some(frame) => frame.scope.clone(),
            None => Scope {
                base: self.root_base.clone(),
                ..Scope::default()
            },
        };
        let scope = self.scope(e, parent_scope)?;
        let iri = self.element_iri(e.name())?;

        if self.stack.is_empty() {
            if self.seen_root {
                return Err(self.syntax("a second document element".to_string()));
            }
            self.seen_root = true;
            self.declare_prefixes(&scope);
            if iri == format!("{RDF}RDF") {
                self.check_rdf_element(e)?;
                self.stack.push(Frame {
                    scope,
                    kind: Kind::Rdf,
                });
                if empty {
                    self.close()?;
                }
                return Ok(());
            }
        }

        match self.stack.last().map(|f| &f.kind) {
            None | Some(Kind::Rdf | Kind::Property(_) | Kind::Collection(_) | Kind::Triple(_)) => {
                self.node_element(e, &iri, scope)?;
            }
            Some(Kind::Node { .. }) => self.property_element(e, &iri, scope)?,
            Some(Kind::Literal(_) | Kind::Ignored { .. }) => unreachable!("handled above"),
        }
        if empty {
            self.close()?;
        }
        Ok(())
    }

    /// Hand the document element's namespace declarations to the sink, as a
    /// Turtle document's `@prefix` lines are, and its base.
    fn declare_prefixes(&mut self, scope: &Scope) {
        for (prefix, ns) in self.namespaces.in_scope() {
            if !prefix.is_empty() {
                self.sink.on_prefix(&prefix, &ns);
            }
        }
        if let Some(base) = &scope.base {
            self.sink.on_base(base);
        }
    }

    /// The scope an element establishes: its parent's, with its own
    /// `xml:base`, `xml:lang` and `its:dir`.
    fn scope(&self, e: &BytesStart<'_>, mut scope: Scope) -> Result<Scope> {
        for attr in e.attributes() {
            let attr = attr.map_err(|err| self.syntax(format!("malformed attribute: {err}")))?;
            match self.classify(attr.key)? {
                Attr::Xml(local) => {
                    let value = self.attr_value(&attr)?;
                    if local == "base" {
                        let base = self.resolve(&scope, &value)?;
                        // A base's fragment never takes part in resolution.
                        let base = base.split('#').next().unwrap_or_default();
                        scope.base = Some(Arc::from(base));
                    } else if value.is_empty() {
                        scope.lang = None;
                    } else if is_lang_tag_body(&value) {
                        scope.lang = Some(Arc::from(value.as_str()));
                    } else {
                        // Turtle, N-Quads and JSON-LD refuse such a tag, so a
                        // graph holding one could not be written back out.
                        return Err(self.syntax(format!(
                            "xml:lang '{value}' is not a language tag (letters, then \
                             '-'-separated letters and digits)"
                        )));
                    }
                }
                Attr::Rdf(local) if local == "version" => {
                    scope.version = Some(Arc::from(self.attr_value(&attr)?.as_str()));
                }
                Attr::Its(local) if local == "dir" => {
                    let value = self.attr_value(&attr)?;
                    if !rdf::is_base_direction(&value) {
                        return Err(
                            self.syntax(format!("its:dir must be ltr or rtl, not '{value}'"))
                        );
                    }
                    scope.dir = Some(Arc::from(value.as_str()));
                }
                _ => {}
            }
        }
        Ok(scope)
    }

    fn check_rdf_element(&self, e: &BytesStart<'_>) -> Result<()> {
        for attr in e.attributes().flatten() {
            match self.classify(attr.key)? {
                Attr::Rdf(local) if local == "version" => {}
                Attr::Rdf(local) => {
                    return Err(self.syntax(format!("rdf:{local} is not allowed on rdf:RDF")))
                }
                Attr::Property(iri) => {
                    return Err(self.syntax(format!("attribute <{iri}> is not allowed on rdf:RDF")))
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// A node element: its subject, its type and property attributes, and
    /// the property (or collection item) it is the object of.
    fn node_element(&mut self, e: &BytesStart<'_>, iri: &str, scope: Scope) -> Result<()> {
        if let Some(local) = iri.strip_prefix(RDF) {
            if matches!(
                local,
                "RDF"
                    | "ID"
                    | "about"
                    | "parseType"
                    | "resource"
                    | "nodeID"
                    | "datatype"
                    | "li"
                    | "aboutEach"
                    | "aboutEachPrefix"
                    | "bagID"
                    | "annotation"
                    | "annotationNodeID"
            ) {
                return Err(self.syntax(format!("rdf:{local} cannot name a node element")));
            }
        }

        let mut subject = None;
        let mut type_iri = None;
        let mut properties = Vec::new();
        for attr in e.attributes() {
            let attr = attr.map_err(|err| self.syntax(format!("malformed attribute: {err}")))?;
            match self.classify(attr.key)? {
                Attr::Rdf(local) => {
                    let value = self.attr_value(&attr)?;
                    let term = match local.as_str() {
                        "about" => Some(
                            self.resolve(&scope, &value)
                                .map(|i| self.sink.term_iri(&i))?,
                        ),
                        "ID" => Some(self.id_iri(&scope, &value)?),
                        "nodeID" => Some(self.node_id(&value)?),
                        "type" => {
                            type_iri = Some(self.resolve(&scope, &value)?);
                            None
                        }
                        "version" => None,
                        "resource" | "parseType" | "datatype" | "li" | "RDF" | "Description"
                        | "aboutEach" | "aboutEachPrefix" | "bagID" | "annotation"
                        | "annotationNodeID" => {
                            return Err(self
                                .syntax(format!("rdf:{local} is not allowed on a node element")))
                        }
                        _ => {
                            properties.push((format!("{RDF}{local}"), value));
                            None
                        }
                    };
                    if let Some(term) = term {
                        if subject.replace(term).is_some() {
                            return Err(self.syntax(
                                "a node element takes at most one of rdf:about, rdf:ID and \
                                 rdf:nodeID"
                                    .to_string(),
                            ));
                        }
                    }
                }
                Attr::Property(p) => {
                    let value = self.attr_value(&attr)?;
                    properties.push((p, value));
                }
                Attr::Xml(_) | Attr::Its(_) | Attr::Ignored => {}
            }
        }
        let subject = match subject {
            Some(s) => s,
            None => self.sink.term_blank(None),
        };

        // Link the node to what holds it.
        match self.stack.last_mut().map(|f| &mut f.kind) {
            Some(Kind::Property(p)) => {
                if p.object.is_some() {
                    return Err(self
                        .syntax("a property element holds at most one node element".to_string()));
                }
                if !p.text.trim_matches(is_xml_space).is_empty() {
                    return Err(self
                        .syntax("a property element holds text or a node, not both".to_string()));
                }
                if p.datatype.is_some() || !p.empty.is_empty() {
                    return Err(self.syntax(
                        "rdf:datatype, rdf:resource, rdf:nodeID and property attributes are \
                         not allowed on a property element that holds a node"
                            .to_string(),
                    ));
                }
                p.object = Some(subject);
                let (s, pr, reify) = (p.subject, p.predicate, p.reify);
                self.property(s, pr, subject, reify)?;
            }
            Some(Kind::Collection(c)) => c.items.push(subject),
            _ => {}
        }

        if iri != format!("{RDF}Description") {
            let ty = self.rdf("type");
            let class = self.sink.term_iri(iri);
            self.triple(subject, ty, class)?;
        }
        if let Some(type_iri) = type_iri {
            let ty = self.rdf("type");
            let class = self.sink.term_iri(&type_iri);
            self.triple(subject, ty, class)?;
        }
        for (p, value) in properties {
            let p = self.sink.term_iri(&p);
            let o = self.literal(&scope, &value, None);
            self.triple(subject, p, o)?;
        }
        self.stack.push(Frame {
            scope,
            kind: Kind::Node { subject, li: 1 },
        });
        Ok(())
    }

    fn property_element(&mut self, e: &BytesStart<'_>, iri: &str, scope: Scope) -> Result<()> {
        let Some(Frame {
            kind: Kind::Node { subject, li },
            ..
        }) = self.stack.last_mut()
        else {
            unreachable!("property elements open inside node frames");
        };
        let subject = *subject;
        let predicate_iri = match iri.strip_prefix(RDF) {
            Some("li") => {
                let n = *li;
                *li += 1;
                format!("{RDF}_{n}")
            }
            Some(
                local @ ("RDF" | "ID" | "about" | "parseType" | "resource" | "nodeID" | "datatype"
                | "Description" | "aboutEach" | "aboutEachPrefix" | "bagID" | "annotation"
                | "annotationNodeID"),
            ) => {
                return Err(self.syntax(format!("rdf:{local} cannot name a property element")));
            }
            _ => iri.to_string(),
        };
        let predicate = self.sink.term_iri(&predicate_iri);

        let mut reify = Reify::default();
        let mut parse_type = None;
        let mut datatype = None;
        let mut empty = EmptyAttrs::default();
        for attr in e.attributes() {
            let attr = attr.map_err(|err| self.syntax(format!("malformed attribute: {err}")))?;
            match self.classify(attr.key)? {
                Attr::Rdf(local) => {
                    let value = self.attr_value(&attr)?;
                    match local.as_str() {
                        "ID" => reify.id = Some(self.id_iri(&scope, &value)?),
                        "parseType" => parse_type = Some(value),
                        "datatype" => datatype = Some(self.resolve(&scope, &value)?),
                        "resource" => empty.resource = Some(self.resolve(&scope, &value)?),
                        "nodeID" => {
                            if !is_ncname(&value) {
                                return Err(self
                                    .syntax(format!("rdf:nodeID '{value}' is not an XML NCName")));
                            }
                            empty.node_id = Some(value);
                        }
                        "annotation" => {
                            let iri = self.resolve(&scope, &value)?;
                            reify.annotation = Some(self.sink.term_iri(&iri));
                        }
                        "annotationNodeID" => reify.annotation = Some(self.node_id(&value)?),
                        "version" => {}
                        "about" | "li" | "RDF" | "Description" | "aboutEach"
                        | "aboutEachPrefix" | "bagID" => {
                            return Err(self.syntax(format!(
                                "rdf:{local} is not allowed on a property element"
                            )))
                        }
                        // `rdf:type` and other rdf: names are property attributes.
                        _ => empty.properties.push((format!("{RDF}{local}"), value)),
                    }
                }
                Attr::Property(p) => {
                    let value = self.attr_value(&attr)?;
                    empty.properties.push((p, value));
                }
                Attr::Xml(_) | Attr::Its(_) | Attr::Ignored => {}
            }
        }
        if empty.resource.is_some() && empty.node_id.is_some() {
            return Err(self.syntax(
                "a property element takes rdf:resource or rdf:nodeID, not both".to_string(),
            ));
        }

        let kind = match parse_type {
            None => Kind::Property(Box::new(Pending {
                subject,
                predicate,
                reify,
                datatype,
                empty,
                text: String::new(),
                object: None,
            })),
            Some(parse_type) => {
                if datatype.is_some() || !empty.is_empty() {
                    return Err(self.syntax(format!(
                        "rdf:parseType=\"{parse_type}\" takes no rdf:datatype, rdf:resource, \
                         rdf:nodeID or property attributes"
                    )));
                }
                match parse_type.as_str() {
                    "Resource" => {
                        let node = self.sink.term_blank(None);
                        self.property(subject, predicate, node, reify)?;
                        Kind::Node {
                            subject: node,
                            li: 1,
                        }
                    }
                    "Collection" => Kind::Collection(Box::new(Collection {
                        subject,
                        predicate,
                        reify,
                        items: Vec::new(),
                    })),
                    "Triple" if !scope.triple_terms() => Kind::Ignored { depth: 0 },
                    "Triple" => Kind::Triple(Box::new(TripleTerm {
                        subject,
                        predicate,
                        reify,
                        captured: Vec::new(),
                    })),
                    // "Literal", and every other value (RDF/XML §7.2.20).
                    _ => Kind::Literal(Box::new(Literal {
                        subject,
                        predicate,
                        reify,
                        xml: XmlLiteral::default(),
                    })),
                }
            }
        };
        self.stack.push(Frame { scope, kind });
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        if let Some(Frame {
            kind: Kind::Literal(lit),
            ..
        }) = self.stack.last_mut()
        {
            if lit.xml.depth() > 0 {
                lit.xml.end();
                return Ok(());
            }
        }
        if let Some(Frame {
            kind: Kind::Ignored { depth },
            ..
        }) = self.stack.last_mut()
        {
            if *depth > 0 {
                *depth -= 1;
                return Ok(());
            }
        }
        let Some(frame) = self.stack.pop() else {
            return Err(self.syntax("an end tag with no open element".to_string()));
        };
        match frame.kind {
            Kind::Rdf | Kind::Ignored { .. } => {}
            Kind::Node { .. } => {
                if matches!(self.stack.last().map(|f| &f.kind), None | Some(Kind::Rdf)) {
                    self.sink.end_statement();
                    self.emitted = false;
                }
            }
            Kind::Property(p) => self.close_property(*p, &frame.scope)?,
            Kind::Collection(c) => self.close_collection(*c)?,
            Kind::Literal(lit) => {
                let Literal {
                    subject,
                    predicate,
                    reify,
                    xml,
                } = *lit;
                let datatype = format!("{RDF}XMLLiteral");
                let o = self
                    .sink
                    .term_literal(&xml.finish(), Datatype::from_iri(&datatype), None);
                self.property(subject, predicate, o, reify)?;
            }
            Kind::Triple(t) => {
                let TripleTerm {
                    subject,
                    predicate,
                    reify,
                    captured,
                } = *t;
                let [(s, p, o)] = captured[..] else {
                    return Err(self.syntax(format!(
                        "rdf:parseType=\"Triple\" must describe exactly one triple, not {}",
                        captured.len()
                    )));
                };
                if !self.sink.supports_triple_terms() {
                    return Err(self.unsupported(
                        "rdf:parseType=\"Triple\": this ingest path does not store triple terms"
                            .to_string(),
                    ));
                }
                let term = self
                    .sink
                    .term_triple(s, p, o)
                    .map_err(|e| self.sink_error(e))?;
                self.property(subject, predicate, term, reify)?;
            }
        }
        Ok(())
    }

    fn close_property(&mut self, p: Pending, scope: &Scope) -> Result<()> {
        if p.object.is_some() {
            return if p.text.trim_matches(is_xml_space).is_empty() {
                Ok(())
            } else {
                Err(self.syntax("a property element holds text or a node, not both".to_string()))
            };
        }
        if p.empty.is_empty() || !p.text.is_empty() || p.datatype.is_some() {
            if !p.empty.is_empty() {
                return Err(self.syntax(
                    "rdf:resource, rdf:nodeID and property attributes need an empty property \
                     element"
                        .to_string(),
                ));
            }
            let o = self.literal(scope, &p.text, p.datatype.as_deref());
            return self.property(p.subject, p.predicate, o, p.reify);
        }
        // An empty property element whose object is a resource.
        let EmptyAttrs {
            resource,
            node_id,
            properties,
        } = p.empty;
        let object = match (resource, node_id) {
            (Some(iri), _) => self.sink.term_iri(&iri),
            (None, Some(label)) => self.sink.term_blank(Some(&label)),
            (None, None) => self.sink.term_blank(None),
        };
        self.property(p.subject, p.predicate, object, p.reify)?;
        for (predicate, value) in properties {
            let pred = self.sink.term_iri(&predicate);
            let o = if predicate == format!("{RDF}type") {
                let iri = self.resolve(scope, &value)?;
                self.sink.term_iri(&iri)
            } else {
                self.literal(scope, &value, None)
            };
            self.triple(object, pred, o)?;
        }
        Ok(())
    }

    fn close_collection(&mut self, c: Collection) -> Result<()> {
        let Collection {
            subject,
            predicate,
            reify,
            items,
        } = c;
        if items.is_empty() {
            let nil = self.rdf("nil");
            return self.property(subject, predicate, nil, reify);
        }
        match self.collections {
            CollectionStyle::IndexedItems => {
                if reify.is_some() {
                    return Err(self.unsupported(
                        "rdf:ID or rdf:annotation on a collection, which is stored as list \
                         items with no node to reify"
                            .to_string(),
                    ));
                }
                if self.capture().is_some() {
                    return Err(self
                        .unsupported("a collection inside rdf:parseType=\"Triple\"".to_string()));
                }
                for (index, item) in items.into_iter().enumerate() {
                    let index = i32::try_from(index)
                        .map_err(|_| self.unsupported("a collection that long".to_string()))?;
                    self.emitted = true;
                    self.sink
                        .emit_list_item(subject, predicate, item, index)
                        .map_err(|e| self.sink_error(e))?;
                }
                Ok(())
            }
            CollectionStyle::Spine => {
                let (first, rest, nil) = (self.rdf("first"), self.rdf("rest"), self.rdf("nil"));
                let cells: Vec<TermId> = items.iter().map(|_| self.sink.term_blank(None)).collect();
                self.property(subject, predicate, cells[0], reify)?;
                for (i, (cell, item)) in cells.iter().zip(&items).enumerate() {
                    self.triple(*cell, first, *item)?;
                    let next = cells.get(i + 1).copied().unwrap_or(nil);
                    self.triple(*cell, rest, next)?;
                }
                Ok(())
            }
        }
    }

    fn text(&mut self, text: &str) -> Result<()> {
        match self.stack.last_mut().map(|f| &mut f.kind) {
            Some(Kind::Property(p)) => {
                p.text.push_str(text);
                Ok(())
            }
            Some(Kind::Literal(lit)) => {
                lit.xml.text(text);
                Ok(())
            }
            Some(Kind::Ignored { .. }) => Ok(()),
            _ if text.trim_matches(is_xml_space).is_empty() => Ok(()),
            None => Err(self.syntax("text outside the document element".to_string())),
            Some(_) => Err(self.syntax(format!(
                "text where RDF/XML expects elements: '{}'",
                text.trim().chars().take(40).collect::<String>()
            ))),
        }
    }

    fn reference(&mut self, r: &BytesRef<'_>) -> Result<()> {
        let mut text = String::new();
        let resolved = match r.resolve_char_ref() {
            Ok(Some(c)) => {
                text.push(c);
                Ok(())
            }
            Ok(None) => self.entities.expand_into(r, &mut text),
            Err(e) => Err(format!("invalid character reference '&{};': {e}", &**r)),
        };
        resolved.map_err(|m| self.syntax(m))?;
        self.text(&text)
    }

    // ----- parseType="Literal" content -----

    fn literal_start(&mut self, e: &BytesStart<'_>) -> Result<()> {
        let name = e.name();
        let prefix = name
            .prefix()
            .map(|p| p.as_ref().to_string())
            .unwrap_or_default();
        let element_ns = match self.namespaces.element(name.as_ref()).0 {
            Resolved::Bound(ns) => ns.to_string(),
            Resolved::Unbound => String::new(),
            Resolved::Unknown(p) => {
                return Err(self.syntax(format!("undeclared namespace prefix '{p}'")))
            }
        };
        // Every binding in force, in document order; then the element's own
        // name's, which carries an unbound default (`xmlns=""`) the list
        // leaves out.
        let mut in_scope: Vec<Binding> = self.namespaces.in_scope();
        in_scope.push((prefix, element_ns));
        let mut attrs = Vec::new();
        for attr in e.attributes() {
            let attr = attr.map_err(|err| self.syntax(format!("malformed attribute: {err}")))?;
            let qname = attr.key.as_ref();
            if qname == "xmlns" || qname.starts_with("xmlns:") {
                continue;
            }
            if let (Resolved::Unknown(p), _) = self.namespaces.attribute(qname) {
                return Err(self.syntax(format!("undeclared namespace prefix '{p}'")));
            }
            attrs.push(CapturedAttr {
                qname: qname.to_string(),
                value: self.attr_value(&attr)?,
            });
        }
        if let Some(Frame {
            kind: Kind::Literal(lit),
            ..
        }) = self.stack.last_mut()
        {
            lit.xml.start(name.as_ref(), in_scope, attrs);
        }
        Ok(())
    }

    fn literal_end(&mut self) {
        if let Some(Frame {
            kind: Kind::Literal(lit),
            ..
        }) = self.stack.last_mut()
        {
            lit.xml.end();
        }
    }
}

/// XML's whitespace (`S`): space, tab, carriage return and line feed.
fn is_xml_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}
