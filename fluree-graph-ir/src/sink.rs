//! GraphSink trait for event-driven graph construction
//!
//! This module provides a Raphael-style event interface for parsers to emit
//! graph events without knowing the concrete sink type.
//!
//! # Design
//!
//! Parsers call methods like `term_iri()` and `emit_triple()` on a sink.
//! The sink can be:
//! - `GraphCollectorSink`: Collects events into a `Graph`
//! - Future: `FlureeIngestSink`: Converts events to transaction IR
//! - Future: `StreamingSink`: Writes triples directly to output

use crate::{BlankId, Dataset, Datatype, Graph, LiteralValue, Term, Triple};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Error returned by a [`GraphSink`] when it cannot accept an event.
///
/// Emission is fallible so a sink that writes somewhere (a file, a socket,
/// a pipe) can report failure at the point it happens and have the producer
/// stop immediately. That is what makes `convert big.ttl | head -5` cost five
/// statements instead of a full parse against a dead pipe.
///
/// Producers MUST propagate this error rather than continuing to emit; a sink
/// that has failed once is not required to behave sensibly afterwards.
#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// The sink's downstream writer failed (broken pipe, disk full, …).
    #[error("sink I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// The sink refused the event: an unsupported capability, or an
    /// invariant the event would violate.
    #[error("sink rejected event: {0}")]
    Rejected(String),
}

impl SinkError {
    /// Build a [`SinkError::Rejected`] from any message.
    pub fn rejected(message: impl Into<String>) -> Self {
        Self::Rejected(message.into())
    }

    /// Whether this error is a broken pipe.
    ///
    /// CLI drivers use this to exit quietly (status 0) when a downstream
    /// consumer such as `head` closes the pipe, rather than reporting the
    /// normal, expected shutdown as a conversion failure.
    pub fn is_broken_pipe(&self) -> bool {
        matches!(self, Self::Io(e) if e.kind() == std::io::ErrorKind::BrokenPipe)
    }
}

/// How RDF collections reach a sink: Turtle's `( a b c )` and RDF/XML's
/// `rdf:parseType="Collection"` alike.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum CollectionStyle {
    /// Object-position collections become indexed
    /// [`emit_list_item`](GraphSink::emit_list_item) events
    /// on the enclosing subject/predicate. An object-position `()` is the
    /// IRI `rdf:nil` and emits that one triple, exactly as if `rdf:nil` had
    /// been written out (issue #1694 — it used to emit nothing, silently
    /// losing the statement).
    ///
    /// This is Fluree's storage shape — a list is metadata on the edge, not a
    /// chain of blank nodes — and it is lossy as RDF for non-empty
    /// collections: the W3C-defined three triples of a one-item collection
    /// arrive as one event. Subject-position collections are unaffected;
    /// they have always emitted a spine.
    #[default]
    IndexedItems,

    /// Collections become an `rdf:first`/`rdf:rest` blank-node spine
    /// terminated by `rdf:nil`, in every position, and `()` denotes
    /// `rdf:nil`. This is what RDF says a collection *is*, and what the W3C
    /// Turtle suite tests.
    ///
    /// In this mode a collection has a single object term (the spine head),
    /// so an RDF 1.2 annotation may follow one — the deferral that applies to
    /// non-empty collections in [`CollectionStyle::IndexedItems`] exists only
    /// because indexed items leave nothing to reify. (`()` is a single term —
    /// `rdf:nil` — in both styles, and annotations on it work in both.)
    Spine,
}

/// Result alias for [`GraphSink`] emission methods.
pub type SinkResult = std::result::Result<(), SinkError>;

/// Opaque term identifier for efficient triple emission
///
/// `TermId` is only valid within a single sink session. It allows parsers
/// to reference terms efficiently without repeated string allocations.
///
/// # Lifetime
///
/// Term IDs fall into two lifetime classes, and producers must respect the
/// difference so that sinks are free to reclaim storage (see
/// [`GraphSink::end_statement`]):
///
/// - IDs from [`GraphSink::term_iri`] and [`GraphSink::term_blank`] are valid
///   for the whole sink session. Parsers cache and reuse them across
///   statements.
/// - IDs from [`GraphSink::term_literal`] and
///   [`GraphSink::term_literal_value`] are **statement-scoped**: valid only
///   until the next [`GraphSink::end_statement`] call. Literals are minted per
///   occurrence and never deduplicated, so retaining them across statements is
///   what makes a long document's term table grow without bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TermId(pub(crate) u32);

impl TermId {
    /// Create a new TermId from a raw index.
    ///
    /// This is intended for `GraphSink` implementations outside this crate
    /// that need to allocate term IDs.
    pub fn new(id: u32) -> Self {
        Self(id)
    }

    /// Get the raw index value.
    pub fn index(self) -> u32 {
        self.0
    }
}

/// Event-driven interface for RDF graph construction
///
/// Inspired by the Raphael library's generator pattern, this trait allows
/// parsers to emit graph events without knowing the concrete sink type.
///
/// # Fallibility
///
/// `term_*` methods are infallible: they only intern a term and hand back an
/// id. `emit_*` methods return [`SinkResult`] because that is where a writing
/// sink actually touches its output. Producers must propagate emission errors
/// immediately (riot-style early termination) instead of parsing on against a
/// sink that has already failed.
///
/// # Finishing
///
/// [`GraphSink::finish`] is the *protocol* finish: flush and finalize, called
/// by whoever owns the sink once no more events are coming. It takes
/// `&mut self` and returns no value, because a sink may be fed by several
/// producer calls (bulk import parses one sink's worth of events per chunk).
/// Sinks that also *produce* something — a `Graph`, a `Vec<Flake>`, a commit
/// writer — expose that separately as a consuming `into_*` method, so that
/// `finish()` always means "flush", never "give me your contents".
///
/// # Example
///
/// ```
/// use fluree_graph_ir::{GraphSink, GraphCollectorSink, Datatype};
///
/// let mut sink = GraphCollectorSink::new();
///
/// // Declare prefixes
/// sink.on_prefix("foaf", "http://xmlns.com/foaf/0.1/");
///
/// // Create terms
/// let alice = sink.term_iri("http://example.org/alice");
/// let name = sink.term_iri("http://xmlns.com/foaf/0.1/name");
/// let alice_name = sink.term_literal("Alice", Datatype::xsd_string(), None);
///
/// // Emit triple
/// sink.emit_triple(alice, name, alice_name).unwrap();
/// sink.finish().unwrap();
///
/// // Get the resulting graph
/// let graph = sink.into_graph();
/// assert_eq!(graph.len(), 1);
/// ```
pub trait GraphSink {
    /// Called when a base IRI is declared
    ///
    /// In Turtle: `@base <http://example.org/> .`
    /// In JSON-LD: `"@base": "http://example.org/"`
    fn on_base(&mut self, base_iri: &str);

    /// Called when a prefix is declared
    ///
    /// In Turtle: `@prefix foaf: <http://xmlns.com/foaf/0.1/> .`
    /// In JSON-LD: `"foaf": "http://xmlns.com/foaf/0.1/"` in @context
    fn on_prefix(&mut self, prefix: &str, namespace_iri: &str);

    /// Create an IRI term and return its ID
    ///
    /// The IRI should be fully expanded (not prefixed).
    fn term_iri(&mut self, iri: &str) -> TermId;

    /// Create a blank node term and return its ID
    ///
    /// If `label` is Some, the blank node has that label (for consistent
    /// identity across references). If None, generate a fresh blank node.
    fn term_blank(&mut self, label: Option<&str>) -> TermId;

    /// Create a literal term from a string value
    ///
    /// The value is the lexical form of the literal.
    fn term_literal(&mut self, value: &str, datatype: Datatype, language: Option<&str>) -> TermId;

    /// Create a literal term from a native value
    ///
    /// Use this for non-string values (boolean, integer, double, JSON).
    fn term_literal_value(&mut self, value: LiteralValue, datatype: Datatype) -> TermId;

    /// Emit a triple using previously created term IDs
    fn emit_triple(&mut self, subject: TermId, predicate: TermId, object: TermId) -> SinkResult;

    /// Emit a list item (triple with list index)
    ///
    /// The `index` is the 0-based position in the list for this (subject, predicate).
    /// List items will be formatted as `{"@list": [...]}` in JSON-LD output.
    ///
    /// A list's items are emitted in order from position 0, and position 0
    /// begins a new list: two lists on one subject and predicate are two runs
    /// from 0. Another list's items may come between a list's items.
    ///
    /// Default implementation falls back to `emit_triple` (ignoring index).
    fn emit_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        index: i32,
    ) -> SinkResult {
        // Default: fall back to regular triple (losing index info)
        // Implementations that support lists should override this
        let _ = index;
        self.emit_triple(subject, predicate, object)
    }

    /// Whether this sink can consume quad events ([`Self::emit_quad`]).
    ///
    /// Producers of named-graph syntaxes (N-Quads, TriG, JSON-LD `@graph`)
    /// MUST check this before emitting any quad and reject the input with a
    /// clear error when it returns `false`. Defaults to `false`: the IR is
    /// triple-only today, and *silently* folding named graphs into the
    /// default graph is a data-loss bug, not a fallback.
    fn supports_quads(&self) -> bool {
        false
    }

    /// Emit a quad: the triple `(subject, predicate, object)` in the named
    /// graph `graph`.
    ///
    /// Only called when [`Self::supports_quads`] returns `true`. Unlike
    /// [`Self::emit_reified_triple`] — whose producers are all guarded by an
    /// explicit parser-side capability check — the default body **errors**
    /// rather than no-ops, because no producer emits quads yet and this
    /// backstop is what keeps a future quad producer from silently dropping
    /// graph names against a triple-only sink.
    fn emit_quad(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
    ) -> SinkResult {
        let _ = (subject, predicate, object, graph);
        debug_assert!(
            self.supports_quads(),
            "emit_quad called on a sink that does not support quads"
        );
        Err(SinkError::rejected(
            "this sink is triple-only and cannot represent named graphs",
        ))
    }

    /// Emit a list item in the named graph `graph`: [`Self::emit_list_item`]
    /// for a quad.
    ///
    /// Only called when [`Self::supports_quads`] returns `true`. The default
    /// body errors, as [`Self::emit_quad`]'s does: a quad sink that does not
    /// override it refuses list items in a named graph rather than drop the
    /// graph name or the index.
    fn emit_quad_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
        index: i32,
    ) -> SinkResult {
        let _ = (subject, predicate, object, graph, index);
        debug_assert!(
            self.supports_quads(),
            "emit_quad_list_item called on a sink that does not support quads"
        );
        Err(SinkError::rejected(
            "this sink cannot represent list items in named graphs",
        ))
    }

    /// Called by the producer at each statement terminator, after the
    /// statement has parsed and emitted successfully.
    ///
    /// Two uses, both of which need the same boundary:
    ///
    /// - **Term lifetime.** Statement-scoped literal ids (see [`TermId`]) are
    ///   dead after this call, so a sink may reclaim their storage. Without
    ///   it, one live term-table entry accumulates per literal *occurrence*
    ///   for the length of the document.
    /// - **Statement-scoped buffering.** A sink that buffers output per
    ///   statement (needed for `--continue-on-error`, because triples are
    ///   emitted during descent, before the terminating `.` proves the
    ///   statement valid) commits its buffer here. A statement that fails to
    ///   parse reaches [`Self::abort_statement`] instead, and so contributes
    ///   nothing.
    ///
    /// Default: no-op.
    fn end_statement(&mut self) {}

    /// Called by the producer when a statement FAILS after it had already
    /// emitted — the counterpart to [`Self::end_statement`].
    ///
    /// The parser emits during descent: property lists and collections push
    /// triples before the terminating `.` proves the statement well-formed.
    /// Without this hook a rejected statement still leaves its partial
    /// triples in the sink, so "a rejected statement contributes nothing"
    /// (riot's semantics, and what `--continue-on-error` has to guarantee)
    /// would be false at the sink level.
    ///
    /// Contract:
    /// - Called at most once per statement, and only when at least one
    ///   `emit_*` succeeded for it — a statement that fails before emitting
    ///   has nothing to roll back.
    /// - Never paired with [`Self::end_statement`] for the same statement:
    ///   exactly one of the two ends a statement.
    /// - Implementations discard everything emitted since the last statement
    ///   boundary and may reclaim the same storage `end_statement` reclaims.
    ///
    /// Default: no-op, preserving the pre-rollback behavior for sinks that
    /// have no notion of a statement.
    fn abort_statement(&mut self) {}

    /// Flush and finalize. Called once by whoever owns the sink, after the
    /// last producer has finished emitting.
    ///
    /// Producers do NOT call this — a single sink may be fed by many producer
    /// calls (one per chunk on the bulk-import path), and flushing per chunk
    /// would be wrong for a streaming writer.
    ///
    /// Default: no-op, for sinks that hold no external resource.
    fn finish(&mut self) -> SinkResult {
        Ok(())
    }

    /// Whether this sink can consume RDF 1.2 reified-triple events
    /// ([`Self::emit_reified_triple`]).
    ///
    /// Parsers MUST check this before emitting any reified-triple event
    /// and reject the input with a clear "deferred / unsupported on this
    /// path" error when it returns `false`. Defaults to `false`, so a sink
    /// rejects Turtle-star input rather than silently dropping the reifier
    /// semantics.
    ///
    /// `GraphCollectorSink` overrides it: it records attachments as
    /// [`crate::Graph::reifications`] for the Turtle-to-JSON-LD adapter. Its
    /// other consumers do not read that list, so each is responsible for
    /// refusing a non-empty one — the R2RML mapping loader does.
    fn supports_reified_triples(&self) -> bool {
        false
    }

    /// Whether this sink accepts triple-term values (`<<( s p o )>>` as an
    /// object). Parsers MUST check this before calling
    /// [`Self::term_triple`]; defaults to `false`.
    fn supports_triple_terms(&self) -> bool {
        false
    }

    /// The triple-term value `<<( subject predicate object )>>`, valid for
    /// the current statement like a literal. Only called when
    /// [`Self::supports_triple_terms`] returns `true`; the default refuses.
    fn term_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
    ) -> std::result::Result<TermId, SinkError> {
        let _ = (subject, predicate, object);
        debug_assert!(
            self.supports_triple_terms(),
            "term_triple called on a sink that does not support triple terms"
        );
        Err(SinkError::rejected(
            "this sink cannot represent triple terms",
        ))
    }

    /// Emit an RDF 1.2 reified-triple event: `reifier` reifies the base
    /// triple `(subject, predicate, object)`.
    ///
    /// Contract:
    /// - This event records only the reifier attachment. The base triple is
    ///   asserted only by the annotation syntax (`s p o ~ r` / `{| … |}`),
    ///   whose parser emits it via [`Self::emit_triple`] first; a reified
    ///   triple (`<< s p o >>`, `r rdf:reifies <<( s p o )>>`) does not
    ///   assert it.
    /// - The parser mints a FRESH blank-node reifier per anonymous
    ///   occurrence (`<< s p o >>` / `{| … |}` without `~ reifier`) and
    ///   never deduplicates reifiers by base-triple identity; sinks must
    ///   not dedup either.
    /// - Annotation-body properties (`{| p o |}`) arrive as ordinary
    ///   [`Self::emit_triple`] events with `reifier` as the subject.
    ///
    /// Only called when [`Self::supports_reified_triples`] returns `true`.
    /// The default body refuses — `debug_assert` in development, an error in
    /// release — for the same reason [`Self::emit_quad`] does: a dropped
    /// reification is data loss, not a fallback. Every producer already
    /// checks the probe and rejects the input up-front, so the refusal costs
    /// nothing on any path that exists today; it is the backstop for the
    /// producer that forgets.
    fn emit_reified_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        reifier: TermId,
    ) -> SinkResult {
        let _ = (subject, predicate, object, reifier);
        debug_assert!(
            self.supports_reified_triples(),
            "emit_reified_triple called on a sink that does not support reified triples"
        );
        Err(SinkError::rejected(
            "this sink cannot represent reified triples",
        ))
    }

    /// Emit a reified-triple event whose attachment belongs to the named
    /// graph `graph`, as an annotation inside a TriG graph block does. The
    /// triple term itself belongs to no graph; the `rdf:reifies` link does.
    ///
    /// Only called when both [`Self::supports_quads`] and
    /// [`Self::supports_reified_triples`] return `true`; the default refuses.
    fn emit_quad_reified_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        reifier: TermId,
        graph: TermId,
    ) -> SinkResult {
        let _ = (subject, predicate, object, reifier, graph);
        debug_assert!(
            self.supports_quads() && self.supports_reified_triples(),
            "emit_quad_reified_triple called on a sink that does not support it"
        );
        Err(SinkError::rejected(
            "this sink cannot represent reified triples in named graphs",
        ))
    }
}

/// A sink that collects triples into a Graph
///
/// This is the standard sink for building an in-memory graph from parser
/// events. It is triple-only unless built with
/// [`GraphCollectorSink::with_named_graphs`], which also collects the named
/// graphs of TriG and N-Quads into a [`Dataset`].
#[derive(Debug)]
pub struct GraphCollectorSink {
    /// The graph being built (the default graph)
    graph: Graph,
    /// Named graphs; `None` makes the sink triple-only.
    named: Option<BTreeMap<Term, Graph>>,
    /// The named graphs the current statement has written to, each with its
    /// rewind point for [`GraphSink::abort_statement`]: its length and
    /// reification count before the statement, or `None` when the statement
    /// created it.
    named_marks: Vec<(Term, Option<(usize, usize)>)>,
    /// Terms indexed by TermId
    terms: Vec<Term>,
    /// Counter for generating blank node IDs
    blank_counter: u32,
    /// What an anonymous blank node's final label starts with (see
    /// [`Self::with_blank_prefix`]).
    blank_prefix: String,
    /// Cache for blank node labels to TermId mapping
    blank_labels: HashMap<String, TermId>,
    /// Slots in `terms` that hold literals, in mint order.
    ///
    /// Literals are the only statement-scoped terms (see [`TermId`]): they
    /// are minted per occurrence and never deduplicated, while IRI and blank
    /// ids are cached by producers for the whole parse. `emit_*` clones a
    /// term into the graph, so once the statement ends its literal slots hold
    /// nothing anyone can still reference and may be overwritten.
    literal_slots: Vec<u32>,
    /// How far into `literal_slots` the current statement has consumed.
    /// Reset to 0 by `end_statement`, which is what turns the list into a
    /// per-statement ring instead of a per-document one.
    literal_cursor: usize,
    /// Graph length at the current statement's start — the rewind point for
    /// [`GraphSink::abort_statement`]. Advanced at every statement boundary,
    /// so it is always "everything before the statement in flight".
    statement_mark: usize,
    /// Reification count at the current statement's start — the rewind
    /// point for reifier attachments, kept alongside `statement_mark`.
    reification_mark: usize,
    /// Where each statement went, in the order emitted, when recording
    /// ([`Self::recording_order`]).
    order: Option<Vec<StatementPosition>>,
    /// `order`'s length at the current statement's start.
    order_mark: usize,
    /// The prefixes declared, in order, when recording.
    declared_prefixes: Vec<(String, String)>,
}

/// Where one statement a [`GraphCollectorSink`] collected went: its graph
/// and its index there, among the graph's triples or its reifications.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementPosition {
    /// The named graph, or `None` for the default graph.
    pub graph: Option<Term>,
    /// The index among the graph's triples, or its reifications.
    pub index: usize,
    /// Whether the statement is a reification rather than a triple.
    pub reification: bool,
}

/// A [`GraphCollectorSink`]'s product with the document's order: the
/// statements as emitted, and the prefixes as declared.
#[derive(Debug, Clone)]
pub struct OrderedDataset {
    pub dataset: Dataset,
    pub order: Vec<StatementPosition>,
    pub prefixes: Vec<(String, String)>,
}

impl GraphCollectorSink {
    /// Create a new collector sink
    pub fn new() -> Self {
        Self {
            graph: Graph::new(),
            named: None,
            named_marks: Vec::new(),
            terms: Vec::new(),
            blank_counter: 0,
            blank_prefix: "b".to_string(),
            blank_labels: HashMap::new(),
            literal_slots: Vec::new(),
            literal_cursor: 0,
            statement_mark: 0,
            reification_mark: 0,
            order: None,
            order_mark: 0,
            declared_prefixes: Vec::new(),
        }
    }

    /// Create a sink with a pre-configured base IRI
    pub fn with_base(base: impl Into<String>) -> Self {
        Self {
            graph: Graph::with_base(base),
            named: None,
            named_marks: Vec::new(),
            terms: Vec::new(),
            blank_counter: 0,
            blank_prefix: "b".to_string(),
            blank_labels: HashMap::new(),
            literal_slots: Vec::new(),
            literal_cursor: 0,
            statement_mark: 0,
            reification_mark: 0,
            order: None,
            order_mark: 0,
            declared_prefixes: Vec::new(),
        }
    }

    /// A sink that also collects named graphs, for TriG and N-Quads; read
    /// its product with [`Self::into_dataset`].
    pub fn with_named_graphs() -> Self {
        Self {
            named: Some(BTreeMap::new()),
            ..Self::new()
        }
    }

    /// Label anonymous blank nodes `{prefix}N` rather than `bN`. Two
    /// documents read with different prefixes then share no minted label, so
    /// their statements can be put together without two anonymous nodes
    /// becoming one. `prefix` followed by a number must be a blank node
    /// label; labels the document writes itself are kept as written.
    pub fn with_blank_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.blank_prefix = prefix.into();
        self
    }

    /// Consume the sink and return the collected graph.
    ///
    /// This is the sink's *product*, distinct from the protocol's
    /// [`GraphSink::finish`] (flush/finalize) — see the trait docs. A sink
    /// built [`Self::with_named_graphs`] is read with [`Self::into_dataset`].
    pub fn into_graph(self) -> Graph {
        debug_assert!(
            self.named.as_ref().is_none_or(BTreeMap::is_empty),
            "into_graph would drop this sink's named graphs; use into_dataset"
        );
        self.graph
    }

    /// Consume the sink and return the default graph and every named graph.
    ///
    /// Anonymous blank nodes (`[]`, collections, annotations) are labeled
    /// `bN` here, or `bN_k` when the document wrote `_:bN` itself, so the
    /// dataset can be written back in any RDF syntax. While parsing they are
    /// `-bN`, a label no document can write (see [`GraphSink::term_blank`]).
    pub fn into_dataset(self) -> Dataset {
        self.into_ordered_dataset().dataset
    }

    /// A sink that also records the order the producer emits statements and
    /// declares prefixes in, read with [`Self::into_ordered_dataset`].
    pub fn recording_order(mut self) -> Self {
        self.order = Some(Vec::new());
        self
    }

    /// [`Self::into_dataset`], with the statements in the order emitted and
    /// the prefixes in the order declared when the sink was
    /// [recording](Self::recording_order) them (empty otherwise).
    pub fn into_ordered_dataset(self) -> OrderedDataset {
        let mut order = self.order.unwrap_or_default();
        let prefixes = self.declared_prefixes;
        let mut dataset = Dataset {
            default: self.graph,
            named: self.named.unwrap_or_default(),
        };
        if self.blank_counter == 0 {
            return OrderedDataset {
                dataset,
                order,
                prefixes,
            };
        }
        let names: Vec<BlankId> = (1..=self.blank_counter)
            .map(|n| {
                let prefix = &self.blank_prefix;
                let mut name = format!("{prefix}{n}");
                let mut k = 0;
                while self.blank_labels.contains_key(&name) {
                    k += 1;
                    name = format!("{prefix}{n}_{k}");
                }
                BlankId::new(name)
            })
            .collect();
        dataset.default.terms_mut().for_each(|t| relabel(t, &names));
        dataset.named = std::mem::take(&mut dataset.named)
            .into_iter()
            .map(|(mut name, mut graph)| {
                relabel(&mut name, &names);
                graph.terms_mut().for_each(|t| relabel(t, &names));
                (name, graph)
            })
            .collect();
        order
            .iter_mut()
            .filter_map(|position| position.graph.as_mut())
            .for_each(|name| relabel(name, &names));
        OrderedDataset {
            dataset,
            order,
            prefixes,
        }
    }

    /// [`Self::record`] for a statement just added to the named graph
    /// `graph`.
    fn record_named(&mut self, graph: TermId, reification: bool) {
        if self.order.is_some() {
            let name = self.get_term(graph).clone();
            self.record(Some(&name), reification);
        }
    }

    /// Note where a statement just added went, when recording.
    fn record(&mut self, graph: Option<&Term>, reification: bool) {
        let Some(order) = self.order.as_mut() else {
            return;
        };
        let target = match graph {
            None => Some(&self.graph),
            Some(name) => self.named.as_ref().and_then(|named| named.get(name)),
        };
        let Some(target) = target else {
            return;
        };
        let len = if reification {
            target.reifications_len()
        } else {
            target.len()
        };
        order.push(StatementPosition {
            graph: graph.cloned(),
            index: len - 1,
            reification,
        });
    }

    /// The named graph `graph`, noting its rewind point the first time the
    /// current statement writes to it.
    fn named_graph(&mut self, graph: TermId) -> std::result::Result<&mut Graph, SinkError> {
        let Some(named) = self.named.as_mut() else {
            return Err(SinkError::rejected(
                "this sink is triple-only and cannot represent named graphs",
            ));
        };
        let name = &self.terms[graph.0 as usize];
        if !self.named_marks.iter().any(|(n, _)| n == name) {
            let mark = named.get(name).map(|g| (g.len(), g.reifications_len()));
            self.named_marks.push((name.clone(), mark));
        }
        Ok(named.entry(name.clone()).or_default())
    }

    /// Get the current graph (non-consuming)
    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    /// Get the current graph mutably
    pub fn graph_mut(&mut self) -> &mut Graph {
        &mut self.graph
    }

    /// Get a term by its ID
    fn get_term(&self, id: TermId) -> &Term {
        &self.terms[id.0 as usize]
    }

    /// Add a term and return its ID
    fn add_term(&mut self, term: Term) -> TermId {
        let id = TermId(self.terms.len() as u32);
        self.terms.push(term);
        id
    }

    /// Debug-only invariant: every slot the current statement is about to
    /// retire still holds a literal.
    ///
    /// `literal_slots` may only ever contain slots minted by
    /// [`Self::add_literal_term`]. If an IRI or blank term is found in one,
    /// something has routed a session-scoped term through the literal lane,
    /// and retiring the slot would hand a producer-cached id to the next
    /// literal — corrupting the graph silently and in a way that still looks
    /// well-formed. Fail loudly in debug builds instead; compiled out of
    /// release.
    fn debug_assert_retiring_slots_are_literals(&self) {
        if cfg!(debug_assertions) {
            for &slot in &self.literal_slots[..self.literal_cursor] {
                debug_assert!(
                    matches!(
                        self.terms[slot as usize],
                        Term::Literal { .. } | Term::TripleTerm(_)
                    ),
                    "retiring non-literal slot {slot}: {:?} — literal_slots is polluted, \
                     recycling it would clobber a producer-cached term id",
                    self.terms[slot as usize]
                );
            }
        }
    }

    /// Add a literal term, reusing a slot retired by [`GraphSink::end_statement`]
    /// when one is available.
    ///
    /// Without this, the term table grows by one entry per literal
    /// *occurrence* for the length of the document; with it, the high-water
    /// mark is the widest single statement. Producers that never delimit
    /// statements (the JSON-LD adapter) simply never recycle and keep
    /// today's behavior.
    fn add_literal_term(&mut self, term: Term) -> TermId {
        if let Some(&slot) = self.literal_slots.get(self.literal_cursor) {
            self.literal_cursor += 1;
            self.terms[slot as usize] = term;
            return TermId(slot);
        }
        let id = self.add_term(term);
        self.literal_slots.push(id.0);
        self.literal_cursor = self.literal_slots.len();
        id
    }
}

/// Give a minted `-bN` blank node in `term` its final label `names[N - 1]`.
fn relabel(term: &mut Term, names: &[BlankId]) {
    fn minted(term: &Term) -> bool {
        match term {
            Term::BlankNode(id) => id.as_str().starts_with('-'),
            Term::TripleTerm(t) => t.iter().any(minted),
            Term::Iri(_) | Term::Literal { .. } => false,
        }
    }
    match term {
        Term::BlankNode(id) => {
            let n = id
                .as_str()
                .strip_prefix("-b")
                .and_then(|n| n.parse::<usize>().ok());
            if let Some(name) = n.and_then(|n| names.get(n.wrapping_sub(1))) {
                *id = name.clone();
            }
        }
        Term::TripleTerm(t) if t.iter().any(minted) => {
            Arc::make_mut(t)
                .iter_mut()
                .for_each(|part| relabel(part, names));
        }
        Term::TripleTerm(_) | Term::Iri(_) | Term::Literal { .. } => {}
    }
}

impl Default for GraphCollectorSink {
    fn default() -> Self {
        Self::new()
    }
}

impl GraphSink for GraphCollectorSink {
    fn on_base(&mut self, base_iri: &str) {
        self.graph.set_base(base_iri);
    }

    fn on_prefix(&mut self, prefix: &str, namespace_iri: &str) {
        self.graph.add_prefix(prefix, namespace_iri);
        if self.order.is_some() {
            self.declared_prefixes
                .push((prefix.to_string(), namespace_iri.to_string()));
        }
    }

    fn term_iri(&mut self, iri: &str) -> TermId {
        self.add_term(Term::iri(iri))
    }

    fn term_blank(&mut self, label: Option<&str>) -> TermId {
        match label {
            Some(l) => {
                // Check if we've seen this label before
                if let Some(&id) = self.blank_labels.get(l) {
                    return id;
                }

                // Create new blank node with this label
                let id = self.add_term(Term::blank(l));
                self.blank_labels.insert(l.to_string(), id);
                id
            }
            None => {
                // Anonymous blank node (`[ … ]`, collection spine nodes,
                // reifiers): a counter-based reserved label.
                self.blank_counter += 1;
                let label = crate::syntax::reserved_blank_label("b", self.blank_counter);
                self.add_term(Term::blank(label))
            }
        }
    }

    fn term_literal(&mut self, value: &str, datatype: Datatype, language: Option<&str>) -> TermId {
        let term = match language {
            Some(lang) => Term::lang_string(value, lang),
            None if datatype.is_xsd_string() => Term::string(value),
            None => Term::typed(value, datatype),
        };
        self.add_literal_term(term)
    }

    fn term_literal_value(&mut self, value: LiteralValue, datatype: Datatype) -> TermId {
        let term = Term::Literal {
            value,
            datatype,
            language: None,
        };
        self.add_literal_term(term)
    }

    fn supports_triple_terms(&self) -> bool {
        true
    }

    fn term_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
    ) -> std::result::Result<TermId, SinkError> {
        let term = Term::triple(
            self.get_term(subject).clone(),
            self.get_term(predicate).clone(),
            self.get_term(object).clone(),
        );
        Ok(self.add_literal_term(term))
    }

    /// Retire this statement's literal slots for reuse, and move the rewind
    /// point past the statement just committed. Recycling is sound because
    /// `emit_*` has already cloned every term it needed into the graph, and
    /// because producers only cache IRI and blank ids across statements.
    fn end_statement(&mut self) {
        self.debug_assert_retiring_slots_are_literals();
        self.literal_cursor = 0;
        self.statement_mark = self.graph.len();
        self.reification_mark = self.graph.reifications_len();
        self.named_marks.clear();
        self.order_mark = self.order.as_ref().map_or(0, Vec::len);
    }

    /// Roll the graph back to the statement's start, so a statement that
    /// failed mid-emit contributes nothing. Its literal slots are retired
    /// exactly as a successful statement's are.
    fn abort_statement(&mut self) {
        // Same retirement, same invariant.
        self.debug_assert_retiring_slots_are_literals();
        self.graph.truncate(self.statement_mark);
        self.graph.truncate_reifications(self.reification_mark);
        if let Some(order) = self.order.as_mut() {
            order.truncate(self.order_mark);
        }
        if let Some(named) = self.named.as_mut() {
            for (name, mark) in self.named_marks.drain(..) {
                match mark {
                    Some((len, reifications)) => {
                        if let Some(graph) = named.get_mut(&name) {
                            graph.truncate(len);
                            graph.truncate_reifications(reifications);
                        }
                    }
                    None => {
                        named.remove(&name);
                    }
                }
            }
        }
        self.literal_cursor = 0;
    }

    fn emit_triple(&mut self, subject: TermId, predicate: TermId, object: TermId) -> SinkResult {
        let s = self.get_term(subject).clone();
        let p = self.get_term(predicate).clone();
        let o = self.get_term(object).clone();
        self.graph.add(Triple::new(s, p, o));
        self.record(None, false);
        Ok(())
    }

    /// The collector records reifier attachments as [`Graph::reifications`]
    /// so consumers (the Turtle→JSON-LD adapter) can re-emit them as
    /// `@annotation` blocks. Producers may hand this sink a literal object id
    /// that stays live across an annotation body; that is safe here because
    /// literal slots are recycled only at `end_statement`, never inside a
    /// statement (see [`Self::add_literal_term`]).
    fn supports_reified_triples(&self) -> bool {
        true
    }

    fn emit_reified_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        reifier: TermId,
    ) -> SinkResult {
        let s = self.get_term(subject).clone();
        let p = self.get_term(predicate).clone();
        let o = self.get_term(object).clone();
        let r = self.get_term(reifier).clone();
        self.graph.add_reification(s, p, o, r);
        self.record(None, true);
        Ok(())
    }

    fn emit_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        index: i32,
    ) -> SinkResult {
        let s = self.get_term(subject).clone();
        let p = self.get_term(predicate).clone();
        let o = self.get_term(object).clone();
        self.graph.add_list_item(s, p, o, index);
        self.record(None, false);
        Ok(())
    }

    fn supports_quads(&self) -> bool {
        self.named.is_some()
    }

    fn emit_quad(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
    ) -> SinkResult {
        let triple = Triple::new(
            self.get_term(subject).clone(),
            self.get_term(predicate).clone(),
            self.get_term(object).clone(),
        );
        self.named_graph(graph)?.add(triple);
        self.record_named(graph, false);
        Ok(())
    }

    fn emit_quad_list_item(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        graph: TermId,
        index: i32,
    ) -> SinkResult {
        let s = self.get_term(subject).clone();
        let p = self.get_term(predicate).clone();
        let o = self.get_term(object).clone();
        self.named_graph(graph)?.add_list_item(s, p, o, index);
        self.record_named(graph, false);
        Ok(())
    }

    fn emit_quad_reified_triple(
        &mut self,
        subject: TermId,
        predicate: TermId,
        object: TermId,
        reifier: TermId,
        graph: TermId,
    ) -> SinkResult {
        let s = self.get_term(subject).clone();
        let p = self.get_term(predicate).clone();
        let o = self.get_term(object).clone();
        let r = self.get_term(reifier).clone();
        self.named_graph(graph)?.add_reification(s, p, o, r);
        self.record_named(graph, true);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_collector_sink_basic() {
        let mut sink = GraphCollectorSink::new();

        let s = sink.term_iri("http://example.org/alice");
        let p = sink.term_iri("http://xmlns.com/foaf/0.1/name");
        let o = sink.term_literal("Alice", Datatype::xsd_string(), None);

        sink.emit_triple(s, p, o).unwrap();

        let graph = sink.into_graph();
        assert_eq!(graph.len(), 1);

        let triple = graph.iter().next().unwrap();
        assert_eq!(triple.s.as_iri(), Some("http://example.org/alice"));
        assert_eq!(triple.p.as_iri(), Some("http://xmlns.com/foaf/0.1/name"));
    }

    #[test]
    fn test_collector_sink_blank_nodes() {
        let mut sink = GraphCollectorSink::new();

        // Same label should produce same TermId
        let b1 = sink.term_blank(Some("b0"));
        let b2 = sink.term_blank(Some("b0"));
        assert_eq!(b1, b2);

        // Different labels should produce different TermIds
        let b3 = sink.term_blank(Some("b1"));
        assert_ne!(b1, b3);

        // Anonymous blank nodes get sequential IDs
        let anon1 = sink.term_blank(None);
        let anon2 = sink.term_blank(None);
        assert_ne!(anon1, anon2);
    }

    #[test]
    fn test_collector_sink_prefixes() {
        let mut sink = GraphCollectorSink::new();

        sink.on_base("http://example.org/");
        sink.on_prefix("foaf", "http://xmlns.com/foaf/0.1/");

        let graph = sink.into_graph();

        assert_eq!(graph.base, Some("http://example.org/".to_string()));
        assert_eq!(
            graph.prefixes.get("foaf"),
            Some(&"http://xmlns.com/foaf/0.1/".to_string())
        );
    }

    #[test]
    fn test_collector_sink_language_literal() {
        let mut sink = GraphCollectorSink::new();

        let s = sink.term_iri("http://example.org/alice");
        let p = sink.term_iri("http://xmlns.com/foaf/0.1/name");
        let o = sink.term_literal("Alicia", Datatype::rdf_lang_string(), Some("es"));

        sink.emit_triple(s, p, o).unwrap();

        let graph = sink.into_graph();
        let triple = graph.iter().next().unwrap();

        if let Term::Literal {
            language, datatype, ..
        } = &triple.o
        {
            assert_eq!(language.as_deref(), Some("es"));
            assert!(datatype.is_lang_string());
        } else {
            panic!("Expected literal");
        }
    }

    #[test]
    fn test_collector_sink_literal_values() {
        let mut sink = GraphCollectorSink::new();

        let s = sink.term_iri("http://example.org/test");
        let p = sink.term_iri("http://example.org/value");

        // Boolean
        let bool_val =
            sink.term_literal_value(LiteralValue::Boolean(true), Datatype::xsd_boolean());
        sink.emit_triple(s, p, bool_val).unwrap();

        // Integer
        let int_val = sink.term_literal_value(LiteralValue::Integer(42), Datatype::xsd_integer());
        sink.emit_triple(s, p, int_val).unwrap();

        // Double
        let double_val =
            sink.term_literal_value(LiteralValue::Double(3.13), Datatype::xsd_double());
        sink.emit_triple(s, p, double_val).unwrap();

        let graph = sink.into_graph();
        assert_eq!(graph.len(), 3);
    }

    #[test]
    fn test_collector_sink_list_items() {
        let mut sink = GraphCollectorSink::new();

        let s = sink.term_iri("http://example.org/alice");
        let p = sink.term_iri("http://example.org/friends");

        // Emit list items out of order
        let o2 = sink.term_literal("Charlie", Datatype::xsd_string(), None);
        sink.emit_list_item(s, p, o2, 2).unwrap();

        let o0 = sink.term_literal("Alice", Datatype::xsd_string(), None);
        sink.emit_list_item(s, p, o0, 0).unwrap();

        let o1 = sink.term_literal("Bob", Datatype::xsd_string(), None);
        sink.emit_list_item(s, p, o1, 1).unwrap();

        let mut graph = sink.into_graph();
        assert_eq!(graph.len(), 3);

        // All triples should have list_index
        for triple in graph.iter() {
            assert!(triple.is_list_element());
        }

        // After sorting, should be in list order (0, 1, 2)
        graph.sort();
        let indices: Vec<_> = graph.iter().map(|t| t.list_index().unwrap()).collect();
        assert_eq!(indices, vec![0, 1, 2]);
    }

    #[test]
    fn a_named_graph_collector_keeps_each_graph() {
        let mut sink = GraphCollectorSink::with_named_graphs();
        assert!(sink.supports_quads());
        let (s, p, o) = (
            sink.term_iri("http://ex/s"),
            sink.term_iri("http://ex/p"),
            sink.term_iri("http://ex/o"),
        );
        let (g, r) = (sink.term_iri("http://ex/g"), sink.term_blank(Some("r")));
        sink.emit_triple(s, p, o).unwrap();
        sink.emit_quad(s, p, o, g).unwrap();
        sink.emit_quad_list_item(s, p, o, g, 0).unwrap();
        sink.emit_quad_reified_triple(s, p, o, r, g).unwrap();
        sink.end_statement();

        let dataset = sink.into_dataset();
        assert_eq!(dataset.default.len(), 1);
        let named = &dataset.named[&Term::iri("http://ex/g")];
        assert_eq!(named.len(), 2);
        assert_eq!(named.reifications().len(), 1);
    }

    #[test]
    fn an_aborted_statement_leaves_named_graphs_as_they_were() {
        let mut sink = GraphCollectorSink::with_named_graphs();
        let (s, p, o) = (
            sink.term_iri("http://ex/s"),
            sink.term_iri("http://ex/p"),
            sink.term_iri("http://ex/o"),
        );
        let (kept, fresh) = (
            sink.term_iri("http://ex/kept"),
            sink.term_iri("http://ex/new"),
        );
        sink.emit_quad(s, p, o, kept).unwrap();
        sink.end_statement();

        let r = sink.term_blank(None);
        sink.emit_quad(s, p, s, kept).unwrap();
        sink.emit_quad_reified_triple(s, p, o, r, kept).unwrap();
        sink.emit_quad(s, p, o, fresh).unwrap();
        sink.abort_statement();

        let dataset = sink.into_dataset();
        assert_eq!(dataset.named.len(), 1, "the statement's new graph is gone");
        let kept = &dataset.named[&Term::iri("http://ex/kept")];
        assert_eq!(kept.len(), 1);
        assert!(kept.reifications().is_empty());
    }

    #[test]
    fn a_triple_only_collector_refuses_quads() {
        let mut sink = GraphCollectorSink::new();
        assert!(!sink.supports_quads());
        let s = sink.term_iri("http://ex/s");
        // Past the trait default's debug_assert: the override itself refuses.
        assert!(sink.named_graph(s).is_err());
    }

    // =====================================================================
    // Protocol: capability probes, fallible emission, lifecycle
    // =====================================================================

    /// A sink that claims quad support but never overrides `emit_quad`.
    ///
    /// Exists to reach the trait's default `emit_quad` body past its
    /// `debug_assert` — that body is the release-build backstop against a
    /// future quad producer silently folding graph names into the default
    /// graph, so it must be an error, not a no-op.
    #[derive(Default)]
    struct QuadClaimingSink {
        terms: u32,
    }

    impl GraphSink for QuadClaimingSink {
        fn on_base(&mut self, _base_iri: &str) {}
        fn on_prefix(&mut self, _prefix: &str, _namespace_iri: &str) {}
        fn term_iri(&mut self, _iri: &str) -> TermId {
            self.terms += 1;
            TermId::new(self.terms)
        }
        fn term_blank(&mut self, _label: Option<&str>) -> TermId {
            TermId::new(0)
        }
        fn term_literal(
            &mut self,
            _value: &str,
            _datatype: Datatype,
            _language: Option<&str>,
        ) -> TermId {
            TermId::new(0)
        }
        fn term_literal_value(&mut self, _value: LiteralValue, _datatype: Datatype) -> TermId {
            TermId::new(0)
        }
        fn emit_triple(&mut self, _s: TermId, _p: TermId, _o: TermId) -> SinkResult {
            Ok(())
        }
        fn supports_quads(&self) -> bool {
            true
        }
    }

    /// Claims reified-triple support but never overrides
    /// `emit_reified_triple` — reaches the trait default past its
    /// `debug_assert`, which is the release-build backstop under test.
    #[derive(Default)]
    struct ReifyClaimingSink {
        terms: u32,
    }

    impl GraphSink for ReifyClaimingSink {
        fn on_base(&mut self, _base_iri: &str) {}
        fn on_prefix(&mut self, _prefix: &str, _namespace_iri: &str) {}
        fn term_iri(&mut self, _iri: &str) -> TermId {
            self.terms += 1;
            TermId::new(self.terms)
        }
        fn term_blank(&mut self, _label: Option<&str>) -> TermId {
            TermId::new(0)
        }
        fn term_literal(
            &mut self,
            _value: &str,
            _datatype: Datatype,
            _language: Option<&str>,
        ) -> TermId {
            TermId::new(0)
        }
        fn term_literal_value(&mut self, _value: LiteralValue, _datatype: Datatype) -> TermId {
            TermId::new(0)
        }
        fn emit_triple(&mut self, _s: TermId, _p: TermId, _o: TermId) -> SinkResult {
            Ok(())
        }
        fn supports_reified_triples(&self) -> bool {
            true
        }
    }

    #[test]
    fn triple_only_sinks_do_not_claim_quad_support() {
        // The capability probe producers of N-Quads/TriG/`@graph` must
        // consult before emitting. Reified triples are a separate
        // capability: the collector records those as `Graph::reifications`.
        let sink = GraphCollectorSink::new();
        assert!(!sink.supports_quads());
        assert!(sink.supports_reified_triples());
    }

    #[test]
    fn collector_records_reifier_attachments_without_duplicating_the_base_triple() {
        let mut sink = GraphCollectorSink::new();
        let s = sink.term_iri("http://example.org/alice");
        let p = sink.term_iri("http://example.org/knows");
        let o = sink.term_iri("http://example.org/bob");
        let r = sink.term_iri("http://example.org/claim1");
        let conf_p = sink.term_iri("http://example.org/confidence");
        let conf_o = sink.term_literal_value(LiteralValue::Double(0.9), Datatype::xsd_double());

        // The producer emits the base triple, the attachment, then the
        // annotation body as ordinary triples about the reifier.
        sink.emit_triple(s, p, o).unwrap();
        sink.emit_reified_triple(s, p, o, r).unwrap();
        sink.emit_triple(r, conf_p, conf_o).unwrap();
        sink.end_statement();

        let graph = sink.into_graph();
        assert_eq!(graph.len(), 2, "base triple + one body triple");
        let reifs = graph.reifications();
        assert_eq!(reifs.len(), 1);
        assert_eq!(
            reifs[0].triple,
            Triple::new(
                Term::iri("http://example.org/alice"),
                Term::iri("http://example.org/knows"),
                Term::iri("http://example.org/bob"),
            )
        );
        assert_eq!(reifs[0].reifier, Term::iri("http://example.org/claim1"));
    }

    #[test]
    fn abort_statement_rewinds_reifier_attachments_with_the_triples() {
        let mut sink = GraphCollectorSink::new();
        let s = sink.term_iri("http://example.org/alice");
        let p = sink.term_iri("http://example.org/knows");
        let o = sink.term_iri("http://example.org/bob");
        let r1 = sink.term_iri("http://example.org/claim1");
        sink.emit_triple(s, p, o).unwrap();
        sink.emit_reified_triple(s, p, o, r1).unwrap();
        sink.end_statement();

        let carol = sink.term_iri("http://example.org/carol");
        let r2 = sink.term_iri("http://example.org/claim2");
        sink.emit_triple(s, p, carol).unwrap();
        sink.emit_reified_triple(s, p, carol, r2).unwrap();
        // The second statement fails mid-way: everything it emitted — the
        // triple AND the attachment — must vanish, and nothing else.
        sink.abort_statement();

        let graph = sink.into_graph();
        assert_eq!(graph.len(), 1);
        assert_eq!(graph.reifications().len(), 1);
        assert_eq!(
            graph.reifications()[0].reifier,
            Term::iri("http://example.org/claim1")
        );
    }

    /// Symmetric with quads: a sink that claims the capability but never
    /// overrides the method must be refused, not silently ignored. A dropped
    /// reification is data loss.
    #[test]
    fn default_emit_reified_triple_refuses_instead_of_dropping_the_reifier() {
        let mut sink = ReifyClaimingSink::default();
        let s = sink.term_iri("http://example.org/s");
        let p = sink.term_iri("http://example.org/p");
        let o = sink.term_iri("http://example.org/o");
        let r = sink.term_iri("http://example.org/r");

        let err = sink
            .emit_reified_triple(s, p, o, r)
            .expect_err("the default reified body must refuse");
        assert!(matches!(err, SinkError::Rejected(_)), "{err:?}");
        assert!(err.to_string().contains("reified triples"), "{err}");
    }

    #[test]
    fn default_emit_quad_refuses_instead_of_dropping_the_graph_name() {
        let mut sink = QuadClaimingSink::default();
        let g = sink.term_iri("http://example.org/g");
        let s = sink.term_iri("http://example.org/s");
        let p = sink.term_iri("http://example.org/p");
        let o = sink.term_iri("http://example.org/o");

        let err = sink
            .emit_quad(s, p, o, g)
            .expect_err("the default quad body must refuse, never silently fall back");
        assert!(matches!(err, SinkError::Rejected(_)), "{err:?}");
        assert!(err.to_string().contains("named graphs"), "{err}");

        let err = sink
            .emit_quad_list_item(s, p, o, g, 0)
            .expect_err("the default quad list-item body must refuse too");
        assert!(matches!(err, SinkError::Rejected(_)), "{err:?}");
        assert!(err.to_string().contains("named graphs"), "{err}");
    }

    #[test]
    fn protocol_finish_defaults_to_a_no_op_and_leaves_the_product_alone() {
        // `finish()` flushes; `into_graph()` produces. Calling the former
        // must not disturb the latter — the two are deliberately separate
        // methods so `finish()` can never mean "give me your contents".
        let mut sink = GraphCollectorSink::new();
        let s = sink.term_iri("http://example.org/s");
        let p = sink.term_iri("http://example.org/p");
        let o = sink.term_literal("v", Datatype::xsd_string(), None);
        sink.emit_triple(s, p, o).unwrap();

        sink.finish().expect("default finish is infallible");
        sink.finish().expect("and idempotent");

        assert_eq!(sink.into_graph().len(), 1);
    }

    #[test]
    fn broken_pipe_is_distinguishable_from_other_sink_failures() {
        // CLI drivers exit quietly on a closed downstream (`… | head -5`)
        // but must still report real failures.
        let pipe = SinkError::Io(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "closed",
        ));
        assert!(pipe.is_broken_pipe());

        let full = SinkError::Io(std::io::Error::other("no space left on device"));
        assert!(!full.is_broken_pipe());

        let rejected = SinkError::rejected("nope");
        assert!(!rejected.is_broken_pipe());
    }

    /// Minted anonymous labels must live in a namespace no user-written
    /// label can occupy. Turtle's BLANK_NODE_LABEL starts with
    /// PN_CHARS_U | [0-9], so a leading '-' is unlexable and therefore safe;
    /// a bare `b{N}` mint collides with a document's own `_:b1` and the two
    /// nodes MERGE.
    #[test]
    fn anonymous_mints_are_disjoint_from_user_written_labels() {
        let mut sink = GraphCollectorSink::new();
        let user = sink.term_blank(Some("b1"));
        let minted = sink.term_blank(None);
        assert_ne!(user, minted);

        let label_of = |sink: &GraphCollectorSink, id: TermId| match sink.get_term(id) {
            Term::BlankNode(b) => b.as_str().to_string(),
            other => panic!("expected blank, got {other:?}"),
        };
        assert_eq!(label_of(&sink, user), "b1");
        let minted_label = label_of(&sink, minted);
        assert_eq!(minted_label, "-b1");
        assert!(
            !minted_label.starts_with(|c: char| c.is_alphanumeric() || c == '_'),
            "a mint that can lex as BLANK_NODE_LABEL can collide: {minted_label}"
        );
    }

    /// `into_dataset` relabels every mint, wherever it sits, to a label a
    /// document can write, stepping past the labels the document used.
    #[test]
    fn a_dataset_labels_mints_apart_from_the_documents_labels() {
        let mut sink = GraphCollectorSink::with_named_graphs();
        let p = sink.term_iri("http://ex/p");
        let (b1, b1_1) = (sink.term_blank(Some("b1")), sink.term_blank(Some("b1_1")));
        let (m1, m2, m3) = (
            sink.term_blank(None),
            sink.term_blank(None),
            sink.term_blank(None),
        );
        let nested = sink.term_triple(m2, p, b1).unwrap();
        sink.emit_triple(m1, p, nested).unwrap();
        sink.emit_reified_triple(b1, p, b1_1, m2).unwrap();
        sink.emit_quad(m2, p, m1, m3).unwrap();
        sink.end_statement();

        let dataset = sink.into_dataset();
        let blank = Term::blank;
        let default: Vec<_> = dataset.default.iter().cloned().collect();
        assert_eq!(
            default,
            [Triple::new(
                blank("b1_2"),
                Term::iri("http://ex/p"),
                Term::triple(blank("b2"), Term::iri("http://ex/p"), blank("b1")),
            )]
        );
        assert_eq!(dataset.default.reifications()[0].reifier, blank("b2"));
        assert_eq!(dataset.default.reifications()[0].triple.o, blank("b1_1"));
        let named = &dataset.named[&blank("b3")];
        assert_eq!(named.iter().next().unwrap().s, blank("b2"));
    }

    /// A blank prefix names the mints, still apart from the document's own
    /// labels, which stay as written.
    #[test]
    fn a_blank_prefix_names_the_mints() {
        let mut sink = GraphCollectorSink::new().with_blank_prefix("doc");
        let p = sink.term_iri("http://ex/p");
        let (written, m1, m2) = (
            sink.term_blank(Some("doc2")),
            sink.term_blank(None),
            sink.term_blank(None),
        );
        sink.emit_triple(m1, p, written).unwrap();
        sink.emit_triple(m2, p, m1).unwrap();
        sink.end_statement();

        let graph = sink.into_dataset().default;
        let labels: Vec<_> = graph.iter().map(|t| (t.s.clone(), t.o.clone())).collect();
        let blank = Term::blank;
        assert_eq!(
            labels,
            [
                (blank("doc1"), blank("doc2")),
                (blank("doc2_1"), blank("doc1"))
            ]
        );
    }

    // =====================================================================
    // Statement-scoped literal term recycling
    // =====================================================================

    #[test]
    fn literal_slots_are_reused_after_a_statement_ends() {
        let mut sink = GraphCollectorSink::new();
        let a = sink.term_literal("a", Datatype::xsd_string(), None);
        let b = sink.term_literal("b", Datatype::xsd_string(), None);
        assert_ne!(a, b, "literals within one statement must stay distinct");

        sink.end_statement();

        let c = sink.term_literal("c", Datatype::xsd_string(), None);
        let d = sink.term_literal("d", Datatype::xsd_string(), None);
        assert_eq!((a, b), (c, d), "the next statement reuses the same slots");
    }

    #[test]
    fn recycling_does_not_disturb_already_emitted_triples() {
        // The soundness argument: `emit_*` clones into the graph, so
        // overwriting the slot afterwards cannot reach back into a triple
        // that was already collected.
        let mut sink = GraphCollectorSink::new();
        let s = sink.term_iri("http://example.org/s");
        let p = sink.term_iri("http://example.org/p");

        let first = sink.term_literal("first", Datatype::xsd_string(), None);
        sink.emit_triple(s, p, first).unwrap();
        sink.end_statement();

        let second = sink.term_literal("second", Datatype::xsd_string(), None);
        assert_eq!(first, second, "slot reused — the aliasing case under test");
        sink.emit_triple(s, p, second).unwrap();
        sink.end_statement();

        let graph = sink.into_graph();
        let objects: Vec<String> = graph
            .iter()
            .map(|t| match &t.o {
                Term::Literal { value, .. } => value.lexical(),
                other => panic!("expected literal, got {other:?}"),
            })
            .collect();
        assert_eq!(objects, vec!["first".to_string(), "second".to_string()]);
    }

    #[test]
    fn iri_and_blank_ids_survive_statement_boundaries() {
        // Producers cache these for the whole parse, so recycling them would
        // dangle. Only literals are statement-scoped.
        let mut sink = GraphCollectorSink::new();
        let iri = sink.term_iri("http://example.org/s");
        let labeled = sink.term_blank(Some("b0"));
        let anon = sink.term_blank(None);
        sink.end_statement();

        let literal = sink.term_literal("v", Datatype::xsd_string(), None);
        assert_ne!(literal, iri);
        assert_ne!(literal, labeled);
        assert_ne!(literal, anon);

        // And the originals still resolve to what they were.
        sink.emit_triple(iri, iri, literal).unwrap();
        let graph = sink.into_graph();
        let t = graph.iter().next().unwrap();
        assert_eq!(t.s.as_iri(), Some("http://example.org/s"));
    }

    #[test]
    fn the_term_table_tracks_the_widest_statement_not_the_document() {
        // The O(document) growth this exists to remove: 1000 statements of
        // two literals each must not leave 2000 live term slots behind.
        let mut sink = GraphCollectorSink::new();
        let s = sink.term_iri("http://example.org/s");
        let p = sink.term_iri("http://example.org/p");
        for i in 0..1000 {
            let a = sink.term_literal(&format!("a{i}"), Datatype::xsd_string(), None);
            let b = sink.term_literal(&format!("b{i}"), Datatype::xsd_string(), None);
            sink.emit_triple(s, p, a).unwrap();
            sink.emit_triple(s, p, b).unwrap();
            sink.end_statement();
        }
        // 2 IRIs + 2 recycled literal slots.
        assert_eq!(sink.terms.len(), 4);
        assert_eq!(sink.into_graph().len(), 2000);
    }
}
