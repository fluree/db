//! RDF text, located once and parsed once.
//!
//! Every write verb that takes RDF text — upsert, the TriG insert fallback,
//! graph sync and graph insert — reads it here, with the conformant Turtle
//! parser, into one [`TemplateSink`]. Nothing re-encodes the text as
//! JSON-LD, reorders it, or reads block contents with a second parser.
//!
//! A TriG document is Turtle statements interleaved with graph blocks. The
//! locator (the `locate` module) reads tokens only: it finds each block's
//! label and extent and never interprets a term, so it cannot disagree with
//! the parser about what the text means. The driver then parses each segment
//! in document order, carrying the prefix and base declarations forward from
//! where they appear: a redefinition applies to what follows it and to
//! nothing before it. Block labels are resolved by the parser too, under the
//! declarations in force where the block appears. One sink serves the whole
//! document, so a blank node label means one node everywhere in it.
//!
//! Plain Turtle — no `{` and no `GRAPH` anywhere — takes a single parse.

use crate::error::{Result, TransactError};
use crate::ir::{GraphSel, Txn, TxnOpts, TxnType};
use crate::namespace::NamespaceRegistry;
use crate::parse::trig_meta::{might_contain_graph_block, TXN_META_GRAPH_IRI};
use crate::template_sink::{RdfTextParts, Scope, TemplateSink};
use fluree_graph_ir::{Datatype, GraphSink, LiteralValue, SinkResult, TermId};
use fluree_graph_turtle::{ParserOptions, RelativeIris, SegmentParser, TurtleError};
use std::collections::HashMap;
use std::sync::Arc;

mod locate;

pub use locate::has_graph_blocks;
use locate::{locate, Located, SegmentKind};

/// The syntax of an RDF text payload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum RdfSyntax {
    /// Turtle and the syntaxes its reader covers: N-Triples, and TriG's
    /// graph blocks where the write allows them.
    #[default]
    Turtle,
    /// RDF/XML (`application/rdf+xml`): default-graph statements only.
    RdfXml,
}

impl RdfSyntax {
    /// The syntax's name in messages.
    pub fn name(self) -> &'static str {
        match self {
            RdfSyntax::Turtle => "Turtle",
            RdfSyntax::RdfXml => "RDF/XML",
        }
    }
}

/// RDF text with the syntax it is written in. The two travel together from
/// where a request's syntax is known (a media type, a file extension) to the
/// parser, so no lane can read one syntax's text with another's reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RdfInput<'a> {
    pub text: &'a str,
    pub syntax: RdfSyntax,
}

impl<'a> RdfInput<'a> {
    pub fn new(text: &'a str, syntax: RdfSyntax) -> Self {
        Self { text, syntax }
    }

    /// Turtle, N-Triples or TriG text.
    pub fn turtle(text: &'a str) -> Self {
        Self::new(text, RdfSyntax::Turtle)
    }

    /// RDF/XML text.
    pub fn rdf_xml(text: &'a str) -> Self {
        Self::new(text, RdfSyntax::RdfXml)
    }
}

/// Where a document's statements land.
#[derive(Clone, Copy, Debug)]
pub enum Placement<'a> {
    /// As written: default-graph statements in the default graph, each
    /// block's statements in the block's graph.
    AsWritten,
    /// Every statement in one graph (`None`: the default graph), for a write
    /// scoped to a graph the request names. A block must name that graph,
    /// and a document holds the graph's statements either in blocks or as
    /// default-graph statements, not both.
    Into(Option<&'a str>),
}

/// A document parsed for one transaction: the templates and graphs it
/// writes, its `<#txn-meta>` entries, and what it held.
#[derive(Debug)]
pub struct RdfText {
    pub parts: RdfTextParts,
    /// Data statements in the document (not counting `<#txn-meta>`).
    pub statements: usize,
}

/// What [`parse_rdf_text_txn`] read, beside the transaction it built.
#[derive(Clone, Copy, Debug)]
pub struct RdfTextSummary {
    /// See [`RdfTextParts::content_id`]: computed for an upsert that
    /// scopes its blank nodes by it.
    pub content_id: Option<u128>,
    /// Data statements in the document (not counting `<#txn-meta>`).
    pub statements: usize,
}

/// Parse `input` into a [`Txn`] of `txn_type`.
///
/// Upsert gets a blank-node skolem scope derived from the document's
/// content (see [`TemplateSink`]'s content identity) unless `opts` already
/// names one, so the same document upserted again addresses the same blank
/// nodes. A graph-scoped [`Placement::Into`] write registers its target
/// graph; a sync additionally gets `sync_graph`.
pub fn parse_rdf_text_txn(
    input: RdfInput<'_>,
    txn_type: TxnType,
    placement: Placement<'_>,
    sync: bool,
    opts: TxnOpts,
    ns: &mut NamespaceRegistry,
) -> Result<(Txn, RdfTextSummary)> {
    let parsed = parse_rdf_text(
        input,
        placement,
        ContentIdentity::for_txn(txn_type, &opts),
        ns,
    )?;
    into_txn(parsed, txn_type, placement, sync, opts)
}

/// [`parse_rdf_text_txn`] for text the streaming Turtle parser stopped on:
/// `Ok(None)` when the locator finds no graph block (`<#txn-meta>`
/// included), so the text is not TriG and the caller's Turtle error stands.
/// The document is located once.
pub fn parse_trig_txn(
    text: &str,
    txn_type: TxnType,
    opts: TxnOpts,
    ns: &mut NamespaceRegistry,
) -> Result<Option<(Txn, RdfTextSummary)>> {
    if !might_contain_graph_block(text) {
        return Ok(None);
    }
    let located = locate(text)?;
    if !located.has_blocks() {
        return Ok(None);
    }
    let identity = ContentIdentity::for_txn(txn_type, &opts);
    let parsed = parse_located(&located, Placement::AsWritten, identity, ns)?;
    into_txn(parsed, txn_type, Placement::AsWritten, false, opts).map(Some)
}

/// Build the transaction for a parsed document.
fn into_txn(
    parsed: RdfText,
    txn_type: TxnType,
    placement: Placement<'_>,
    sync: bool,
    mut opts: TxnOpts,
) -> Result<(Txn, RdfTextSummary)> {
    let RdfText { parts, statements } = parsed;
    let summary = RdfTextSummary {
        content_id: parts.content_id,
        statements,
    };
    if let (TxnType::Upsert, None, Some(id)) = (txn_type, &opts.skolem_txn_id, parts.content_id) {
        let folded = (id as u64) ^ ((id >> 64) as u64);
        opts.skolem_txn_id = Some(format!(
            "upsert{}",
            fluree_db_core::skolem::doc_scope(folded)
        ));
    }
    let mut txn = match txn_type {
        TxnType::Upsert => Txn::upsert(),
        TxnType::Insert => Txn::insert(),
        TxnType::Update => {
            return Err(TransactError::Parse(
                "RDF text cannot express an update; use SPARQL UPDATE or JSON-LD".to_string(),
            ))
        }
    }
    .with_opts(opts);
    txn.insert_templates = parts.templates;
    txn.write_graphs = parts.write_graphs;
    txn.txn_meta = parts.txn_meta;
    if sync {
        txn.sync_graph = Some(match placement {
            Placement::Into(Some(iri)) => GraphSel::Graph(iri.to_string()),
            Placement::Into(None) | Placement::AsWritten => GraphSel::Default,
        });
    }
    Ok((txn, summary))
}

/// Whether [`parse_rdf_text`] computes the document's content identity
/// ([`RdfTextParts::content_id`]). An upsert scopes its blank nodes by it; no
/// other lane uses it, and skipping it hashes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentIdentity {
    Compute,
    Skip,
}

impl ContentIdentity {
    /// Computed for an upsert with no caller-supplied skolem scope: the one
    /// transaction that scopes its blank nodes by the document's content.
    fn for_txn(txn_type: TxnType, opts: &TxnOpts) -> Self {
        if txn_type == TxnType::Upsert && opts.skolem_txn_id.is_none() {
            ContentIdentity::Compute
        } else {
            ContentIdentity::Skip
        }
    }

    fn sink(self, ns: &mut NamespaceRegistry) -> TemplateSink<'_> {
        match self {
            ContentIdentity::Compute => TemplateSink::with_content_identity(ns),
            ContentIdentity::Skip => TemplateSink::new(ns),
        }
    }
}

/// Parse `input` into templates under `placement`.
///
/// RDF/XML has no graph blocks: its statements land in the default graph,
/// or all in the graph a [`Placement::Into`] write names. A
/// `parseType="Collection"` is read as list items, as Turtle's `( … )` is.
pub fn parse_rdf_text(
    input: RdfInput<'_>,
    placement: Placement<'_>,
    identity: ContentIdentity,
    ns: &mut NamespaceRegistry,
) -> Result<RdfText> {
    let text = input.text;
    if input.syntax == RdfSyntax::RdfXml {
        let mut sink = identity.sink(ns);
        sink.set_scope(default_scope(placement));
        fluree_graph_rdfxml::parse(text, &mut sink)?;
        let statements = sink.statements();
        return Ok(RdfText {
            parts: sink.into_parts()?,
            statements,
        });
    }
    if !might_contain_graph_block(text) {
        let mut sink = identity.sink(ns);
        sink.set_scope(default_scope(placement));
        fluree_graph_turtle::parse(text, &mut sink)?;
        let statements = sink.statements();
        return Ok(RdfText {
            parts: sink.into_parts()?,
            statements,
        });
    }
    let located = locate(text)?;
    parse_located(&located, placement, identity, ns)
}

/// The scope a document's default-graph statements land in.
fn default_scope(placement: Placement<'_>) -> Scope {
    match placement {
        Placement::AsWritten | Placement::Into(None) => Scope::Default,
        Placement::Into(Some(iri)) => Scope::Named(Arc::from(iri)),
    }
}

/// Parse a located document segment by segment, in document order.
///
/// A labeled block keeps a relative IRI reference exactly as written when no
/// `@base` is in force ([`RelativeIris::Verbatim`]), in its label and in its
/// contents: ledger configuration names a ledger by its id, and an id such
/// as `org/governance:main` is a relative reference (`f:ledger
/// <org/governance:main>`). What a graph name denotes is decided where
/// staging resolves write graphs, not here. Default-graph statements resolve
/// against the base as everywhere else, and are refused without one.
///
/// One parser runs over every segment, reading the tokens the locator
/// lexed, so the document is lexed once, and declarations, the base and the
/// parser's term caches carry from segment to segment with nothing copied
/// per block. Each distinct label is resolved once per declaration epoch: a
/// document of many small blocks costs what one parse does.
fn parse_located(
    located: &Located<'_>,
    placement: Placement<'_>,
    identity: ContentIdentity,
    ns: &mut NamespaceRegistry,
) -> Result<RdfText> {
    let mut sink = identity.sink(ns);
    let default_scope = default_scope(placement);
    let mut default_statements = 0usize;
    let mut named_blocks = 0usize;
    // (label as written, declaration epoch) -> graph IRI.
    let mut labels: HashMap<(&str, u64), Arc<str>> = HashMap::new();
    {
        let mut capture = Capture {
            sink: &mut sink,
            prefixes: Vec::new(),
            base: None,
            epoch: 0,
        };
        let mut parser = SegmentParser::new(located.text, &mut capture, ParserOptions::default())?;
        for segment in &located.segments {
            let cap = parser.sink_mut();
            let before = cap.sink.statements();
            match &segment.kind {
                SegmentKind::Default | SegmentKind::DefaultBlock => {
                    cap.sink.set_scope(default_scope.clone());
                }
                SegmentKind::Named { label, at } => {
                    let iri = match labels.get(&(label.as_str(), cap.epoch)) {
                        Some(iri) => Arc::clone(iri),
                        None => {
                            let iri: Arc<str> =
                                resolve_label(label, *at, &cap.prefixes, cap.base.as_deref())?
                                    .into();
                            labels.insert((label.as_str(), cap.epoch), Arc::clone(&iri));
                            iri
                        }
                    };
                    // `urn:default` names the default graph, which is no named
                    // graph: a block by that name is refused on every lane, as
                    // staging refuses any write graph by that name.
                    if &*iri == fluree_db_core::DEFAULT_GRAPH_IRI {
                        return Err(TransactError::DefaultGraphNameAsGraph);
                    }
                    if &*iri == TXN_META_GRAPH_IRI {
                        cap.sink.set_scope(Scope::TxnMeta);
                    } else {
                        named_blocks += 1;
                        match placement {
                            Placement::AsWritten => cap.sink.set_scope(Scope::Named(iri)),
                            Placement::Into(target) if target == Some(&*iri) => {
                                cap.sink.set_scope(default_scope.clone());
                            }
                            Placement::Into(target) => {
                                return Err(TransactError::PayloadGraphMismatch(format!(
                                    "the request targets one graph, {}; the body also has a \
                                     GRAPH block for <{iri}>",
                                    describe_target(target)
                                )));
                            }
                        }
                    }
                }
            }
            parser.set_relative_iris(match segment.kind {
                SegmentKind::Named { .. } => RelativeIris::Verbatim,
                SegmentKind::Default | SegmentKind::DefaultBlock => RelativeIris::Resolve,
            });
            parser.parse(&located.tokens[segment.tokens.clone()], segment.range.end)?;
            if matches!(
                segment.kind,
                SegmentKind::Default | SegmentKind::DefaultBlock
            ) {
                default_statements += parser.sink_mut().sink.statements() - before;
            }
        }
    }
    if let Placement::Into(target) = placement {
        if default_statements > 0 && named_blocks > 0 {
            let target = describe_target(target);
            return Err(TransactError::PayloadGraphMismatch(format!(
                "a TriG body holds {target}'s triples either in GRAPH {target} blocks or as \
                 default-graph triples, not both"
            )));
        }
    }
    let statements = sink.statements();
    Ok(RdfText {
        parts: sink.into_parts()?,
        statements,
    })
}

fn describe_target(target: Option<&str>) -> String {
    match target {
        Some(iri) => format!("<{iri}>"),
        None => "the default graph".to_string(),
    }
}

/// Resolve a block label with the parser, under the declarations in force
/// where the block appears: exactly the expansion an IRI in the block's
/// contents gets (prefixed-name unescaping, relative references against the
/// base, kept as written with no base).
///
/// `<#txn-meta>` with no base in force is the txn-meta block, as it always
/// was; under a base it resolves like any relative reference.
fn resolve_label(
    label: &str,
    at: usize,
    prefixes: &[(String, String)],
    base: Option<&str>,
) -> Result<String> {
    if base.is_none() && label == "<#txn-meta>" {
        return Ok(TXN_META_GRAPH_IRI.to_string());
    }
    let probe = format!("{label} <urn:fluree:probe> <urn:fluree:probe> .");
    let mut sink = LabelProbe(None);
    fluree_graph_turtle::parse_with_prefixes_base_options(
        &probe,
        &mut sink,
        prefixes,
        base,
        ParserOptions::default().with_relative_iris(RelativeIris::Verbatim),
    )
    .map_err(|e| {
        let message = match e {
            TurtleError::Parse { message, .. } | TurtleError::Lexer { message, .. } => message,
            other => other.to_string(),
        };
        TransactError::Turtle(TurtleError::Parse {
            position: at,
            message: format!("graph label {label}: {message}"),
        })
    })?;
    sink.0.ok_or_else(|| {
        TransactError::Turtle(TurtleError::parse(
            at,
            format!("graph label {label} is not an IRI"),
        ))
    })
}

/// Records the first IRI a probe statement names: the label.
struct LabelProbe(Option<String>);

impl GraphSink for LabelProbe {
    fn on_base(&mut self, _: &str) {}
    fn on_prefix(&mut self, _: &str, _: &str) {}
    fn term_iri(&mut self, iri: &str) -> TermId {
        if self.0.is_none() {
            self.0 = Some(iri.to_string());
        }
        TermId::new(0)
    }
    fn term_blank(&mut self, _: Option<&str>) -> TermId {
        TermId::new(0)
    }
    fn term_literal(&mut self, _: &str, _: Datatype, _: Option<&str>) -> TermId {
        TermId::new(0)
    }
    fn term_literal_value(&mut self, _: LiteralValue, _: Datatype) -> TermId {
        TermId::new(0)
    }
    fn emit_triple(&mut self, _: TermId, _: TermId, _: TermId) -> SinkResult {
        Ok(())
    }
}

/// Forwards every event to the sink and records the declarations in force,
/// for resolving block labels.
struct Capture<'s, 'n> {
    sink: &'s mut TemplateSink<'n>,
    prefixes: Vec<(String, String)>,
    base: Option<String>,
    /// Bumped by every declaration, so a label resolved under one set of
    /// declarations is not reused under another.
    epoch: u64,
}

impl GraphSink for Capture<'_, '_> {
    fn on_base(&mut self, base_iri: &str) {
        self.base = Some(base_iri.to_string());
        self.epoch += 1;
        self.sink.on_base(base_iri);
    }
    fn on_prefix(&mut self, prefix: &str, namespace_iri: &str) {
        match self.prefixes.iter_mut().find(|(p, _)| p == prefix) {
            Some(entry) => entry.1 = namespace_iri.to_string(),
            None => self
                .prefixes
                .push((prefix.to_string(), namespace_iri.to_string())),
        }
        self.epoch += 1;
        self.sink.on_prefix(prefix, namespace_iri);
    }
    fn term_iri(&mut self, iri: &str) -> TermId {
        self.sink.term_iri(iri)
    }
    fn term_blank(&mut self, label: Option<&str>) -> TermId {
        self.sink.term_blank(label)
    }
    fn term_literal(&mut self, value: &str, datatype: Datatype, language: Option<&str>) -> TermId {
        self.sink.term_literal(value, datatype, language)
    }
    fn term_literal_value(&mut self, value: LiteralValue, datatype: Datatype) -> TermId {
        self.sink.term_literal_value(value, datatype)
    }
    fn emit_triple(&mut self, subject: TermId, predicate: TermId, object: TermId) -> SinkResult {
        self.sink.emit_triple(subject, predicate, object)
    }
    fn emit_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        index: i32,
    ) -> SinkResult {
        self.sink.emit_list_item(subject, predicate, object, index)
    }
    fn supports_quads(&self) -> bool {
        self.sink.supports_quads()
    }
    fn emit_quad(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
    ) -> SinkResult {
        self.sink.emit_quad(subject, predicate, object, graph)
    }
    fn emit_quad_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
        index: i32,
    ) -> SinkResult {
        self.sink
            .emit_quad_list_item(subject, predicate, object, graph, index)
    }
    fn end_statement(&mut self) {
        self.sink.end_statement();
    }
    fn abort_statement(&mut self) {
        self.sink.abort_statement();
    }
    fn supports_reified_triples(&self) -> bool {
        self.sink.supports_reified_triples()
    }
    fn supports_triple_terms(&self) -> bool {
        self.sink.supports_triple_terms()
    }
    fn term_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
    ) -> std::result::Result<TermId, fluree_graph_ir::SinkError> {
        self.sink.term_triple(subject, predicate, object)
    }
    fn emit_reified_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        reifier: TermId,
    ) -> SinkResult {
        self.sink
            .emit_reified_triple(subject, predicate, object, reifier)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::{TemplateGraph, TemplateTerm, TripleTemplate};
    use fluree_db_core::{DatatypeConstraint, FlakeValue, Sid};
    use fluree_db_novelty::TxnMetaValue;

    const EX: &str = "@prefix ex: <http://example.org/> .\n";
    const XSD_STRING: &str = "^^<http://www.w3.org/2001/XMLSchema#string>";

    fn iri(ns: &NamespaceRegistry, sid: &Sid) -> String {
        format!(
            "{}{}",
            ns.get_prefix(sid.namespace_code).unwrap_or("?"),
            sid.name
        )
    }

    fn term(ns: &NamespaceRegistry, t: &TemplateTerm) -> String {
        match t {
            TemplateTerm::Sid(sid) => format!("<{}>", iri(ns, sid)),
            TemplateTerm::BlankNode(label) => format!("_:{label}"),
            TemplateTerm::Value(FlakeValue::String(s)) => format!("{s:?}"),
            TemplateTerm::Value(v) => format!("{v:?}"),
            TemplateTerm::Var(v) => format!("?{v:?}"),
            TemplateTerm::TripleTerm(tt) => format!(
                "<<( {} {} {} )>>",
                term(ns, &tt.s),
                term(ns, &tt.p),
                term(ns, &tt.o)
            ),
        }
    }

    /// `[graph] s p o[@lang|^^dt][#i]`
    fn render(ns: &NamespaceRegistry, t: &TripleTemplate) -> String {
        let graph = match &t.graph {
            TemplateGraph::Default => String::new(),
            TemplateGraph::Iri(g) => format!("[{g}] "),
            TemplateGraph::Var(v) => format!("[?{v:?}] "),
        };
        let dtc = match &t.dtc {
            None => String::new(),
            Some(DatatypeConstraint::LangTag(l)) => format!("@{l}"),
            Some(DatatypeConstraint::Explicit(dt)) => format!("^^<{}>", iri(ns, dt)),
        };
        let i = t.list_index.map(|i| format!("#{i}")).unwrap_or_default();
        format!(
            "{graph}{} {} {}{dtc}{i}",
            term(ns, &t.subject),
            term(ns, &t.predicate),
            term(ns, &t.object)
        )
    }

    fn parse_ok(text: &str, placement: Placement<'_>) -> (RdfText, NamespaceRegistry) {
        let mut ns = NamespaceRegistry::new();
        let parsed = parse_rdf_text(
            RdfInput::turtle(text),
            placement,
            ContentIdentity::Compute,
            &mut ns,
        )
        .unwrap_or_else(|e| panic!("{e}"));
        (parsed, ns)
    }

    fn rendered(text: &str) -> Vec<String> {
        let (parsed, ns) = parse_ok(text, Placement::AsWritten);
        let mut out: Vec<String> = parsed
            .parts
            .templates
            .iter()
            .map(|t| render(&ns, t))
            .collect();
        out.sort();
        out
    }

    fn err(text: &str, placement: Placement<'_>) -> String {
        let mut ns = NamespaceRegistry::new();
        parse_rdf_text(
            RdfInput::turtle(text),
            placement,
            ContentIdentity::Skip,
            &mut ns,
        )
        .expect_err("should be refused")
        .to_string()
    }

    /// `input`'s templates, rendered and sorted, with blank-node labels
    /// blanked: two syntaxes label anonymous nodes differently.
    fn rendered_input(input: RdfInput<'_>, placement: Placement<'_>) -> Vec<String> {
        let mut ns = NamespaceRegistry::new();
        let parsed = parse_rdf_text(input, placement, ContentIdentity::Skip, &mut ns)
            .unwrap_or_else(|e| panic!("{e}"));
        let mut out: Vec<String> = parsed
            .parts
            .templates
            .iter()
            .map(|t| {
                let line = render(&ns, t);
                line.split(' ')
                    .map(|w| if w.starts_with("_:") { "_:b" } else { w })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        out.sort();
        out
    }

    /// RDF/XML lowers to the templates the equivalent Turtle does: typed
    /// nodes, language tags, datatypes, nested blank nodes, and a collection
    /// as list items.
    #[test]
    fn rdf_xml_writes_what_the_equivalent_turtle_does() {
        let ttl = r#"@prefix ex: <http://example.org/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
ex:Term a owl:Class ;
    ex:label "term"@en ;
    ex:count "3"^^xsd:integer ;
    ex:restriction [ ex:onProperty ex:code ] ;
    owl:unionOf ( ex:A ex:B ) .
"#;
        let xml = r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:ex="http://example.org/" xmlns:owl="http://www.w3.org/2002/07/owl#">
  <owl:Class rdf:about="http://example.org/Term">
    <ex:label xml:lang="en">term</ex:label>
    <ex:count rdf:datatype="http://www.w3.org/2001/XMLSchema#integer">3</ex:count>
    <ex:restriction rdf:parseType="Resource">
      <ex:onProperty rdf:resource="http://example.org/code"/>
    </ex:restriction>
    <owl:unionOf rdf:parseType="Collection">
      <rdf:Description rdf:about="http://example.org/A"/>
      <rdf:Description rdf:about="http://example.org/B"/>
    </owl:unionOf>
  </owl:Class>
</rdf:RDF>"#;
        for placement in [
            Placement::AsWritten,
            Placement::Into(Some("http://example.org/g")),
        ] {
            let turtle = rendered_input(RdfInput::turtle(ttl), placement);
            let rdf_xml = rendered_input(RdfInput::rdf_xml(xml), placement);
            assert_eq!(turtle.len(), 7, "{turtle:#?}");
            assert_eq!(rdf_xml, turtle);
        }
    }

    #[test]
    fn an_rdf_xml_error_names_its_line() {
        let mut ns = NamespaceRegistry::new();
        let e = parse_rdf_text(
            RdfInput::rdf_xml("<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n<oops></rdf:RDF>"),
            Placement::AsWritten,
            ContentIdentity::Skip,
            &mut ns,
        )
        .expect_err("malformed");
        assert!(matches!(e, TransactError::RdfXml(_)), "{e:?}");
        assert!(e.to_string().contains("line 2"), "{e}");
    }

    #[test]
    fn a_parse_error_in_a_block_reports_the_document_offset() {
        let doc = format!(
            "{EX}GRAPH <http://g/1> {{ ex:a ex:p 1 }}\nGRAPH <http://g/2> {{ ex:b ex:p ; }}\n"
        );
        let e = err(&doc, Placement::AsWritten);
        let semicolon = doc.rfind(';').unwrap();
        let position: usize = e
            .split("position ")
            .nth(1)
            .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no position in {e}"));
        let second_block = doc.find("GRAPH <http://g/2>").unwrap();
        assert!(
            position >= second_block && position <= semicolon + 2,
            "the offset points into the second block of the document: {e}"
        );
    }

    // ---- Directives in document order (U1) -----------------------------

    #[test]
    fn a_redefined_prefix_or_base_applies_only_after_it() {
        let doc = "@prefix ex: <http://a.org/> .\n\
                   ex:x ex:p \"mentions the graph word\" .\n\
                   GRAPH <http://g/1> { ex:y ex:p \"1\" . }\n\
                   @prefix ex: <http://b.org/> .\n\
                   ex:z ex:p \"2\" .\n\
                   GRAPH <http://g/2> { ex:w ex:p \"3\" . }\n";
        assert_eq!(
            rendered(doc),
            vec![
                format!(
                    "<http://a.org/x> <http://a.org/p> \"mentions the graph word\"{XSD_STRING}"
                ),
                format!("<http://b.org/z> <http://b.org/p> \"2\"{XSD_STRING}"),
                format!("[http://g/1] <http://a.org/y> <http://a.org/p> \"1\"{XSD_STRING}"),
                format!("[http://g/2] <http://b.org/w> <http://b.org/p> \"3\"{XSD_STRING}"),
            ]
        );
        let doc = "@base <http://a.org/> .\n<x> <p> \"1\" .\nGRAPH <g1> { <y> <p> \"2\" . }\n\
                   @base <http://b.org/> .\n<z> <p> \"3\" .\nGRAPH <g2> { <w> <p> \"4\" . }\n";
        assert_eq!(
            rendered(doc),
            vec![
                format!("<http://a.org/x> <http://a.org/p> \"1\"{XSD_STRING}"),
                format!("<http://b.org/z> <http://b.org/p> \"3\"{XSD_STRING}"),
                format!("[http://a.org/g1] <http://a.org/y> <http://a.org/p> \"2\"{XSD_STRING}"),
                format!("[http://b.org/g2] <http://b.org/w> <http://b.org/p> \"4\"{XSD_STRING}"),
            ]
        );
    }

    /// A label is resolved once per declaration epoch: the same label under
    /// a redefined prefix or base names another graph, and repeated blocks
    /// under one epoch share one.
    #[test]
    fn a_block_label_follows_the_declarations_in_force() {
        let doc = "@prefix g: <http://a.org/> .\n\
                   g:x { <http://s> <http://p> 1 . }\n\
                   g:x { <http://s> <http://p> 2 . }\n\
                   @prefix g: <http://b.org/> .\n\
                   g:x { <http://s> <http://p> 3 . }\n\
                   @base <http://c.org/> .\n\
                   <y> { <http://s> <http://p> 4 . }\n\
                   @base <http://d.org/> .\n\
                   <y> { <http://s> <http://p> 5 . }\n";
        let graphs: Vec<String> = rendered(doc)
            .iter()
            .map(|t| t.split(']').next().unwrap_or_default().to_string())
            .collect();
        assert_eq!(
            graphs,
            [
                "[http://a.org/x",
                "[http://a.org/x",
                "[http://b.org/x",
                "[http://c.org/y",
                "[http://d.org/y"
            ]
        );
    }

    #[test]
    fn relative_references_need_a_base_in_the_default_graph() {
        // Before a block, after one, and in an anonymous default block.
        for doc in [
            "<s> <http://p> 1 .",
            "GRAPH <http://g> { <http://s> <http://p> 1 . }\n<s> <http://p> 1 .",
            "{ <s> <http://p> 1 . }",
        ] {
            let e = err(doc, Placement::AsWritten);
            assert!(e.contains("relative"), "{doc}: {e}");
        }
    }

    /// In a block, with no base in force, a relative reference is kept as
    /// written, as the block's label and in its contents: ledger
    /// configuration names ledgers by id this way. A base, when in force,
    /// still resolves both.
    #[test]
    fn a_ledger_id_in_a_block_is_kept_as_written() {
        let doc = "@prefix f: <https://ns.flur.ee/db#> .\n\
                   GRAPH <cfg/local> { <urn:cfg:src> f:ledger <org/governance:main> . }\n";
        assert_eq!(
            rendered(doc),
            ["[cfg/local] <urn:cfg:src> <https://ns.flur.ee/db#ledger> <org/governance:main>"]
        );
        let based = format!("@base <http://b.org/> .\n{doc}");
        assert_eq!(
            rendered(&based),
            [
                "[http://b.org/cfg/local] <urn:cfg:src> <https://ns.flur.ee/db#ledger> \
              <http://b.org/org/governance:main>"
            ]
        );
    }

    // ---- Block contents: the full grammar -------------------------------

    #[test]
    fn blocks_accept_the_full_turtle_grammar_and_match_the_default_graph() {
        let body = "ex:s ex:p [ ex:q \"x\" ] ; ex:list ( \"c\" \"a\" \"b\" \"a\" ) ; \
                    ex:nested ( ( 1 ) ) ; ex:empty () ; ex:anon [] ; a _:k , \"lit\" .\n\
                    ex:s ex:r ex:o ~ ex:reifier {| ex:source \"wiki\" |} .\n";
        let default = rendered(&format!("{EX}{body}"));
        let block = rendered(&format!("{EX}GRAPH <http://g> {{\n{body}}}\n"));
        let mut stripped: Vec<String> = block
            .iter()
            .map(|t| t.trim_start_matches("[http://g] ").to_string())
            .collect();
        stripped.sort();
        assert_eq!(
            stripped, default,
            "block contents parse exactly as default-graph Turtle"
        );
        assert!(
            block
                .iter()
                .any(|t| t.starts_with("[http://g] ") && t.contains("#reifies> <<(")),
            "a named-graph reifier's link is in its graph: {block:?}"
        );
        // Collections keep order and duplicates.
        for (i, v) in ["c", "a", "b", "a"].iter().enumerate() {
            let needle = format!("\"{v}\"{XSD_STRING}#{i}");
            assert!(
                default
                    .iter()
                    .any(|t| t.contains("/list>") && t.ends_with(&needle)),
                "{needle}: {default:?}"
            );
        }
        // `rdf:type` takes a blank node and a literal like any predicate.
        let rdf_type = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>";
        assert!(default
            .iter()
            .any(|t| t.contains(rdf_type) && t.ends_with("_:k")));
        assert!(default
            .iter()
            .any(|t| t.contains(rdf_type) && t.contains("\"lit\"")));
    }

    #[test]
    fn blank_node_labels_are_document_scoped_and_anonymous_nodes_are_fresh() {
        let (parsed, ns) = parse_ok(
            &format!(
                "{EX}_:b ex:p 1 .\nGRAPH <http://g/1> {{ _:b ex:q 2 . [] ex:r 3 . }}\n\
                 GRAPH <http://g/2> {{ _:b ex:q 4 . [] ex:r 5 . }}\n"
            ),
            Placement::AsWritten,
        );
        let subjects: Vec<String> = parsed
            .parts
            .templates
            .iter()
            .map(|t| term(&ns, &t.subject))
            .collect();
        assert_eq!(
            subjects.iter().filter(|s| *s == "_:b").count(),
            3,
            "one label, one node, across the default graph and both blocks: {subjects:?}"
        );
        let anon: Vec<&String> = subjects.iter().filter(|s| s.starts_with("_:-b")).collect();
        assert_eq!(anon.len(), 2);
        assert_ne!(anon[0], anon[1], "`[]` in two blocks is two nodes");
    }

    /// An upsert scopes a document's blank nodes by its content, so an
    /// anonymous node's stored id ends in the label minted here. Re-upserting a
    /// payload resolves to the nodes it made before only while this spelling
    /// holds, so it is pinned exactly.
    #[test]
    fn anonymous_nodes_mint_the_labels_an_upsert_resolves_by() {
        let (parsed, ns) = parse_ok(
            &format!("{EX}[] ex:p 1 .\n[] ex:p 2 .\n"),
            Placement::AsWritten,
        );
        let subjects: Vec<String> = parsed
            .parts
            .templates
            .iter()
            .map(|t| term(&ns, &t.subject))
            .collect();
        assert_eq!(subjects, ["_:-b1", "_:-b2"]);
    }

    /// A stable Fluree blank-node id (`_:fdb-…`) in a block addresses the
    /// stored node; any other label stays a blank node, minted at staging.
    #[test]
    fn a_stable_blank_node_id_in_a_block_addresses_the_stored_node() {
        let (parsed, ns) = parse_ok(
            "GRAPH <http://g/1> { _:fdb-1234-0-b0 <http://example.org/knows> _:other . }",
            Placement::AsWritten,
        );
        let [template] = &parsed.parts.templates[..] else {
            panic!("one template: {:?}", parsed.parts.templates);
        };
        assert!(
            matches!(&template.subject, TemplateTerm::Sid(sid) if *sid == ns.blank_node_sid("1234-0-b0")),
            "{:?}",
            template.subject
        );
        assert!(
            matches!(&template.object, TemplateTerm::BlankNode(label) if label == "other"),
            "{:?}",
            template.object
        );
    }

    /// A hand-written `f:reifies*` statement is refused in a block as in the
    /// default graph: annotation bundles come only from the annotation syntax.
    #[test]
    fn a_reserved_reifies_predicate_is_refused_in_a_block() {
        for doc in [
            "GRAPH <http://g/1> { <http://example.org/claim> \
             <https://ns.flur.ee/db#reifiesSubject> <http://example.org/evil> . }",
            "<http://example.org/claim> <https://ns.flur.ee/db#reifiesSubject> \
             <http://example.org/evil> .",
        ] {
            let mut ns = NamespaceRegistry::new();
            let e = parse_rdf_text(
                RdfInput::turtle(doc),
                Placement::AsWritten,
                ContentIdentity::Skip,
                &mut ns,
            )
            .expect_err("reserved predicate");
            assert!(
                matches!(e, TransactError::UnsupportedFeature(_))
                    && e.to_string().contains("system-controlled predicate"),
                "{doc}: {e}"
            );
        }
    }

    #[test]
    fn literals_convert_as_insert_converts_them() {
        // A typed literal parses as its datatype, as an insert parses it, and
        // an ill-typed lexical form is refused with the insert's error: one
        // conversion on every RDF-text lane.
        let got = rendered(&format!(
            "{EX}@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\
             ex:s ex:m \"12\"^^xsd:integer .\n"
        ));
        assert!(got.iter().any(|t| t.contains("Long(12)")), "{got:?}");
        let refused = err(
            &format!(
                "{EX}@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\
                 ex:s ex:n \"abc\"^^xsd:integer .\n"
            ),
            Placement::AsWritten,
        );
        assert!(
            refused.contains("Cannot parse 'abc' as integer"),
            "{refused}"
        );
    }

    // ---- txn-meta ------------------------------------------------------

    fn meta(doc: &str) -> Vec<(String, TxnMetaValue)> {
        let (parsed, _) = parse_ok(doc, Placement::AsWritten);
        parsed
            .parts
            .txn_meta
            .iter()
            .map(|e| (e.predicate_name.clone(), e.value.clone()))
            .collect()
    }

    const META_PREFIXES: &str = "@prefix ex: <http://example.org/> .\n\
                                 @prefix fluree: <https://ns.flur.ee/db#> .\n\
                                 @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n";

    #[test]
    fn txn_meta_blocks_become_commit_metadata() {
        let doc = format!(
            "{META_PREFIXES}ex:alice ex:name \"Alice\" .\n\
             GRAPH <#txn-meta> {{\n\
               fluree:commit:this ex:machine \"server-01\" ; ex:batchId 42 ;\n\
                 ex:validated true ; ex:ratio 1.5e0 ; ex:author ex:alice ;\n\
                 ex:description \"Mise a jour\"@fr ;\n\
                 ex:timestamp \"2025-01-15T10:30:00Z\"^^xsd:dateTime ;\n\
                 ex:tags \"a\", \"b\" .\n\
             }}\n"
        );
        let entries = meta(&doc);
        let find = |p: &str| -> Vec<&TxnMetaValue> {
            entries
                .iter()
                .filter(|(n, _)| n == p)
                .map(|(_, v)| v)
                .collect()
        };
        assert!(matches!(find("machine")[..], [TxnMetaValue::String(s)] if s == "server-01"));
        assert!(matches!(find("batchId")[..], [TxnMetaValue::Long(42)]));
        assert!(matches!(
            find("validated")[..],
            [TxnMetaValue::Boolean(true)]
        ));
        assert!(matches!(find("ratio")[..], [TxnMetaValue::Double(d)] if (*d - 1.5).abs() < 1e-9));
        assert!(matches!(find("author")[..], [TxnMetaValue::Ref { name, .. }] if name == "alice"));
        assert!(matches!(find("description")[..],
            [TxnMetaValue::LangString { value, lang }] if value == "Mise a jour" && lang == "fr"));
        assert!(matches!(find("timestamp")[..],
            [TxnMetaValue::TypedLiteral { value, dt_name, .. }]
                if value == "2025-01-15T10:30:00Z" && dt_name == "dateTime"));
        assert_eq!(find("tags").len(), 2);
        // The default-graph triple is data, not metadata.
        let (parsed, _) = parse_ok(&doc, Placement::AsWritten);
        assert_eq!(parsed.statements, 1);
        // The scheme spelling, a full IRI subject, the compact block form and
        // SPARQL-style prefixes all read the same.
        for doc in [
            "PREFIX ex: <http://example.org/>\n<#txn-meta> { <fluree:commit:this> ex:k \"v\" }\n",
            "@prefix ex: <http://example.org/> .\n\
             GRAPH <#txn-meta> { <https://ns.flur.ee/db#commit:this> ex:k \"v\" . }\n",
        ] {
            assert!(
                matches!(&meta(doc)[..], [(k, TxnMetaValue::String(v))] if k == "k" && v == "v"),
                "{doc}"
            );
        }
    }

    #[test]
    fn txn_meta_refuses_what_commit_metadata_cannot_hold() {
        for (body, needle) in [
            ("ex:alice ex:machine \"server-01\" .", "fluree:commit:this"),
            ("_:b1 ex:machine \"server-01\" .", "blank nodes not allowed"),
            (
                "fluree:commit:this ex:source _:b1 .",
                "blank nodes not allowed",
            ),
            (
                "fluree:commit:this ex:source [ ex:p 1 ] .",
                "blank nodes not allowed",
            ),
            (
                "fluree:commit:this ex:items ( 1 2 ) .",
                "lists are not allowed",
            ),
            ("fluree:commit:this ex:p ex:o ~ ex:r .", "reifiers"),
        ] {
            let doc = format!("{META_PREFIXES}GRAPH <#txn-meta> {{ {body} }}\n");
            let e = err(&doc, Placement::AsWritten);
            assert!(e.contains(needle), "{body}: {e}");
        }
        // Under a base, `<#txn-meta>` resolves like any relative reference.
        let (parsed, _) = parse_ok(
            "@base <http://b.org/doc> .\nGRAPH <#txn-meta> { <http://s> <http://p> 1 . }\n",
            Placement::AsWritten,
        );
        assert!(parsed.parts.txn_meta.is_empty());
        assert!(parsed
            .parts
            .write_graphs
            .contains("http://b.org/doc#txn-meta"));
    }

    // ---- Content identity ------------------------------------------------

    fn content_id(doc: &str) -> u128 {
        parse_ok(doc, Placement::AsWritten)
            .0
            .parts
            .content_id
            .expect("computed")
    }

    #[test]
    fn content_identity_ignores_statement_order_but_not_content() {
        let a = format!(
            "{EX}ex:s ex:p [ ex:q \"x\" ] .\nex:t ex:p \"y\" , \"z\" .\nex:l ex:p ( 1 2 ) .\n"
        );
        let reordered = format!(
            "{EX}ex:l ex:p ( 1 2 ) .\nex:t ex:p \"z\" , \"y\" .\nex:s ex:p [ ex:q \"x\" ] .\n"
        );
        assert_eq!(content_id(&a), content_id(&reordered));
        let edited = a.replace("\"y\"", "\"y2\"");
        assert_ne!(content_id(&a), content_id(&edited));
        let list_order = a.replace("( 1 2 )", "( 2 1 )");
        assert_ne!(
            content_id(&a),
            content_id(&list_order),
            "list order is content"
        );
        let meta_only = format!(
            "{a}@prefix fluree: <https://ns.flur.ee/db#> .\n\
             GRAPH <#txn-meta> {{ fluree:commit:this ex:at \"t1\" }}\n"
        );
        assert_eq!(
            content_id(&a),
            content_id(&meta_only),
            "commit metadata does not change the data's identity"
        );
    }

    /// The identity is the statements as stored: the spellings of one stored
    /// literal, a prefixed or full IRI, and a statement written twice give
    /// the same id; another term, or a renamed blank-node label, does not.
    /// (Each document holds a blank node, which is what the identity scopes.)
    #[test]
    fn content_identity_ignores_how_a_term_is_spelled() {
        let doc = |body: &str| {
            format!(
                "{EX}@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n\
                 _:anchor ex:q 0 .\n{body}\n"
            )
        };
        let same = [
            ("ex:s ex:p 1 .", "ex:s ex:p \"1\"^^xsd:integer ."),
            ("ex:s ex:p true .", "ex:s ex:p \"true\"^^xsd:boolean ."),
            ("ex:s ex:p 1.5e0 .", "ex:s ex:p \"1.5\"^^xsd:double ."),
            ("ex:s ex:p 1.0 .", "ex:s ex:p 1.00 ."),
            ("ex:s ex:p 0.0 .", "ex:s ex:p 0.00 ."),
            (
                "ex:s ex:p 123456789012345678901234567890.10 .",
                "ex:s ex:p 123456789012345678901234567890.1 .",
            ),
            ("ex:s ex:p \"x\"@en-US .", "ex:s ex:p \"x\"@en-us ."),
            ("ex:s ex:p \"x\" .", "ex:s ex:p 'x' ."),
            ("ex:s ex:p ex:o .", "ex:s ex:p <http://example.org/o> ."),
            ("_:b ex:p 1 .", "_:b ex:p 1 .\n_:b ex:p 1 ."),
        ];
        for (a, b) in same {
            assert_eq!(content_id(&doc(a)), content_id(&doc(b)), "{a} | {b}");
        }
        let different = [
            ("ex:s ex:p 1 .", "ex:s ex:p \"1\"^^xsd:int ."),
            ("ex:s ex:p 1 .", "ex:s ex:p \"1\" ."),
            ("ex:s ex:p \"x\"@en .", "ex:s ex:p \"x\"@fr ."),
            ("_:b ex:p 1 .", "_:c ex:p 1 ."),
        ];
        for (a, b) in different {
            assert_ne!(content_id(&doc(a)), content_id(&doc(b)), "{a} | {b}");
        }
    }

    /// Only an upsert that scopes its blank nodes by the document computes
    /// the content identity; an insert, or an upsert given a scope, hashes
    /// nothing.
    #[test]
    fn only_an_upsert_computes_the_content_identity() {
        let doc = format!("{EX}_:b ex:p 1 .\n");
        let identity = |txn_type, opts: TxnOpts| {
            let mut ns = NamespaceRegistry::new();
            parse_rdf_text_txn(
                RdfInput::turtle(&doc),
                txn_type,
                Placement::AsWritten,
                false,
                opts,
                &mut ns,
            )
            .expect("parse")
            .1
            .content_id
        };
        assert!(identity(TxnType::Upsert, TxnOpts::default()).is_some());
        assert!(identity(TxnType::Insert, TxnOpts::default()).is_none());
        // A document with no blank node has nothing for the identity to scope.
        let mut ns = NamespaceRegistry::new();
        let no_blank = format!("{EX}ex:s ex:p 1 .\n");
        let (_, summary) = parse_rdf_text_txn(
            RdfInput::turtle(&no_blank),
            TxnType::Upsert,
            Placement::AsWritten,
            false,
            TxnOpts::default(),
            &mut ns,
        )
        .expect("parse");
        assert!(summary.content_id.is_none());
        let scoped = TxnOpts {
            skolem_txn_id: Some("caller".to_string()),
            ..TxnOpts::default()
        };
        assert!(identity(TxnType::Upsert, scoped).is_none());
    }

    // ---- Placement ---------------------------------------------------------

    #[test]
    fn a_graph_scoped_write_homes_every_statement_and_checks_the_blocks() {
        let target = "http://g/t";
        let in_target =
            |t: &TripleTemplate| matches!(&t.graph, TemplateGraph::Iri(g) if &**g == target);
        let (parsed, ns) = parse_ok(
            &format!("{EX}GRAPH <{target}> {{ ex:a ex:p 1 ~ ex:r . }}\n"),
            Placement::Into(Some(target)),
        );
        assert!(parsed.parts.templates.iter().all(in_target));
        assert!(parsed
            .parts
            .templates
            .iter()
            .any(|t| render(&ns, t).contains("#reifies> <<(")));
        let (parsed, _) = parse_ok(
            &format!("{EX}ex:a ex:p 1 .\n"),
            Placement::Into(Some(target)),
        );
        assert!(parsed.parts.templates.iter().all(in_target));
        assert!(parsed.parts.write_graphs.contains(target));

        let e = err(
            &format!("{EX}GRAPH <http://g/other> {{ ex:a ex:p 1 }}\n"),
            Placement::Into(Some(target)),
        );
        assert!(e.contains("<http://g/other>"), "{e}");
        let e = err(
            &format!("{EX}ex:b ex:p 2 .\nGRAPH <{target}> {{ ex:a ex:p 1 }}\n"),
            Placement::Into(Some(target)),
        );
        assert!(e.contains("not both"), "{e}");
        let e = err(
            &format!("{EX}GRAPH <{target}> {{ ex:a ex:p 1 }}\n"),
            Placement::Into(None),
        );
        assert!(e.contains("the default graph"), "{e}");
    }
}
