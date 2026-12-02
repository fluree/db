//! Transaction Intermediate Representation (IR)
//!
//! This module defines the internal representation for transactions,
//! including transaction types, patterns, and templates.
//!
//! # Architecture
//!
//! Transactions reuse the query parser for WHERE clauses. This ensures
//! consistent semantics for pattern matching (OPTIONAL, UNION, FILTER, etc.)
//! between queries and transactions.
//!
//! - **WHERE clause**: Uses `UnresolvedPattern` from the query parser, which
//!   keeps IRIs as strings. These are lowered to `Pattern` (with encoded Sids)
//!   during transaction staging.
//!
//! - **INSERT/DELETE templates**: Uses `TripleTemplate` which resolves IRIs to
//!   Sids during parsing. This is appropriate because templates generate flakes,
//!   not match patterns.

use fluree_db_core::DatatypeConstraint;
use fluree_db_core::VerifiedIdentity;
use fluree_db_core::{FlakeValue, Sid};
use fluree_db_novelty::TxnMetaEntry;
use fluree_db_query::parse::UnresolvedPattern;
use fluree_db_query::{UnmatchedOptional, VarId, VarRegistry};
use fluree_db_sparql::ast::{GraphPattern as SparqlGraphPattern, Prologue as SparqlPrologue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Named graph spec for scoping JSON-LD UPDATE `where` evaluation.
#[derive(Debug, Clone)]
pub struct UpdateNamedGraph {
    /// Graph IRI (expanded)
    pub iri: String,
    /// Optional dataset-local alias that may be used in `["graph", <name>, ...]` patterns.
    pub alias: Option<String>,
}

/// SPARQL WHERE clause for Update operations (parsed from SPARQL UPDATE).
///
/// Stored in the transaction IR so staging can lower it using the current ledger
/// snapshot as the IRI encoder, reusing the same query engine as SELECT queries.
#[derive(Debug, Clone)]
pub struct SparqlWhereClause {
    pub prologue: SparqlPrologue,
    /// Optional WITH clause graph (expanded IRI) for SPARQL UPDATE Modify operations.
    ///
    /// Fluree uses this as the default graph for WHERE evaluation when no `USING` clause
    /// is provided, matching SPARQL Update semantics (WITH can be overridden by USING).
    pub with_graph_iri: Option<String>,
    /// Optional USING default graph(s) (expanded IRIs) for SPARQL UPDATE Modify operations.
    ///
    /// SPARQL Update semantics:
    /// - `USING <g>` scopes the dataset used to evaluate WHERE (default graph)
    /// - Multiple USING clauses are treated as a merged default graph for WHERE evaluation
    /// - When both are present, `USING` overrides `WITH` for WHERE evaluation
    pub using_default_graph_iris: Vec<String>,
    /// Optional USING NAMED graph IRI(s) (expanded IRIs) for SPARQL UPDATE Modify operations.
    ///
    /// When present, Fluree restricts the set of named graphs visible to WHERE evaluation
    /// (i.e., `GRAPH <iri> { ... }` patterns) to this set.
    pub using_named_graph_iris: Vec<String>,
    pub pattern: SparqlGraphPattern,
}

/// Type of transaction operation
///
/// Each type has different semantics for handling existing data:
///
/// - **Insert**: No lookups, just add triples (standard JSON-LD semantics, fastest path).
/// - **Upsert**: Replace mode. Deletes existing values for provided predicates, then inserts.
/// - **Update**: Pattern-based modification. Uses WHERE clause to find and modify data.
///
/// All types use the same underlying mechanism (DELETE/INSERT templates with WHERE bindings),
/// but differ in automatic template generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnType {
    /// Insert new data (no lookups, fastest path)
    ///
    /// Use this for standard JSON-LD insert semantics. Triples are added directly
    /// without any existence checks or deletions. If a subject already exists,
    /// new triples are simply added to it.
    Insert,

    /// Insert or update (delete old values for provided predicates, insert new)
    ///
    /// Use this when you want to set property values regardless of whether the
    /// subject exists. For each (subject, predicate) pair in the insert, any
    /// existing values are retracted before the new values are asserted.
    Upsert,

    /// Update existing data based on WHERE pattern matching
    ///
    /// Use this for SPARQL UPDATE-style modifications where DELETE and INSERT
    /// templates reference variables bound by WHERE patterns.
    ///
    /// **Unbound variable behavior**: When a variable in a template is unbound
    /// (no WHERE match) or poisoned (from OPTIONAL), that flake is silently
    /// skipped. This allows patterns like "delete if exists, then insert" to
    /// work without errors when no existing data matches.
    Update,
}

/// A complete parsed transaction
#[derive(Debug)]
pub struct Txn {
    /// Type of transaction
    pub txn_type: TxnType,

    /// WHERE patterns to match (may be empty for insert)
    ///
    /// Uses `UnresolvedPattern` from the query parser, which keeps IRIs as strings.
    /// These are lowered to `Pattern` (with encoded Sids) during staging.
    /// This reuses the query parser's full pattern support (OPTIONAL, UNION, etc.).
    pub where_patterns: Vec<UnresolvedPattern>,

    /// Optional SPARQL WHERE clause (for SPARQL UPDATE Modify operations).
    ///
    /// When present, staging executes this WHERE clause using the SPARQL lowering
    /// pipeline and the shared query engine. `where_patterns` is typically empty
    /// in this case.
    pub sparql_where: Option<SparqlWhereClause>,

    /// Templates for flakes to delete
    pub delete_templates: Vec<TripleTemplate>,

    /// Templates for flakes to insert
    pub insert_templates: Vec<TripleTemplate>,

    /// Optional inline VALUES bindings
    pub values: Option<InlineValues>,

    /// What an unmatched OPTIONAL in the WHERE binds its optional-only
    /// variables to. `Unbound` (SPARQL / JSON-LD) unless the transaction was
    /// lowered from Cypher, whose nulls match nothing (`Poisoned`).
    pub unmatched_optional: UnmatchedOptional,

    /// Optional default graph IRI(s) for JSON-LD update WHERE execution.
    ///
    /// When present, staging executes `where_patterns` against the merged default
    /// graph of these IRIs. An empty list means "use the implicit default graph".
    ///
    /// This is the JSON-LD UPDATE analog of SPARQL UPDATE `USING <iri>` scoping.
    ///
    /// Notes:
    /// - If JSON-LD update includes `from`, it populates this field.
    /// - If `from` is absent, JSON-LD update falls back to the top-level `graph`
    ///   (WITH equivalent) for WHERE default graph scoping.
    pub update_where_default_graph_iris: Option<Vec<String>>,

    /// Optional allowlist of named graphs visible to JSON-LD update WHERE evaluation.
    ///
    /// When present (parsed from the JSON-LD update top-level `fromNamed` key), staging
    /// restricts the runtime dataset's named graphs to this set. Any `alias` entries are
    /// added as additional named-graph keys, allowing `["graph", "<alias>", ...]` patterns.
    pub update_where_named_graphs: Option<Vec<UpdateNamedGraph>>,

    /// The JSON-LD update's where reads the ledger's default graph by name, as
    /// `GRAPH <urn:default>` (a `"@graph": "default"` while the WHERE reads
    /// another default graph, a top-level `graph` or `from`). Staging keeps
    /// `urn:default` in the WHERE dataset when `fromNamed` restricts its
    /// named graphs.
    pub update_where_names_ledger_default: bool,

    /// The variables the cells of a DELETE WHERE's collections lowered to.
    /// Staging reads the WHERE triples naming them in SPARQL's view of lists
    /// (`fluree_db_query::list_view::rewrite_cells`), so a collection matches
    /// a compact list as its owner edge and cells, and a list stored as its
    /// triples as those triples. A compact list a collection matched is
    /// deleted whole (`crate::matched_lists::MatchedLists`). Empty for every
    /// other transaction.
    pub collection_cells: Vec<VarId>,

    /// Transaction options
    pub opts: TxnOpts,

    /// Variable registry for this transaction
    pub vars: VarRegistry,

    /// User-provided transaction metadata (extracted from envelope-form JSON-LD).
    ///
    /// Only populated when the transaction uses envelope form (has `@graph`).
    /// Each entry becomes a triple in the txn-meta graph (`g_id=1`) with the
    /// commit as subject.
    pub txn_meta: Vec<TxnMetaEntry>,

    /// Named graphs this transaction writes to, by IRI: `GRAPH <iri>`
    /// template blocks, a `WITH <iri>` default, a sync target, a `CREATE
    /// GRAPH` or transfer destination. Graphs a `GRAPH ?g` template resolves
    /// to are only known once the WHERE runs; staging adds them.
    ///
    /// Staging resolves each in the ledger it writes, as it does the
    /// templates' graphs (the ledger's own address is its default graph, and
    /// `L#<g>` the graph `<g>`), reports the full set keyed by ledger graph
    /// id, and the commit registers any that are new.
    pub write_graphs: BTreeSet<String>,

    /// Namespace allocations made during lowering that the staging path must
    /// merge into its own registry before flake generation.
    ///
    /// Required when the producer of this `Txn` (e.g. `lower_sparql_update`)
    /// uses a `NamespaceRegistry` that is independent of the one
    /// `stage_transaction_from_txn` creates from the ledger snapshot. Without
    /// this hand-off, IRIs allocated during lowering (e.g. `ex:doc1` →
    /// `Sid{13, "doc1"}`) get baked into the templates but the staging
    /// registry never learns about them, so the commit's persisted
    /// namespace map omits the mapping and post-commit SELECT can't resolve
    /// the predicate IRI back to the same Sid.
    ///
    /// JSON-LD producers (`parse_transaction`) share the staging registry and
    /// leave this empty.
    pub namespace_delta: std::collections::HashMap<u16, String>,

    /// SPARQL graph-management directive (CLEAR/DROP/COPY/MOVE/ADD).
    ///
    /// When `Some`, this transaction retracts and/or re-homes whole graphs by
    /// scanning the ledger at staging time, rather than by instantiating the
    /// DELETE/INSERT templates above (which stay empty). `None` for every
    /// ordinary insert/upsert/update transaction — the hot path is untouched.
    ///
    /// See [`GraphMgmtOp`] and `stage_graph_mgmt`.
    pub graph_mgmt: Option<GraphMgmtOp>,

    /// Graph-synchronization directive: make the graph's contents exactly
    /// this transaction's insert templates, committing only the delta.
    ///
    /// When `Some(graph)`, staging adds a second wave after assertion
    /// generation (like the upsert wave): every currently-asserted flake in
    /// the target graph is pushed as a retraction, and the mixed
    /// [`FlakeAccumulator`](crate::generate::FlakeAccumulator) nets
    /// retract+assert of the same fact to nothing — so the staged set is
    /// exactly `A − B` retractions plus `B − A` assertions. An identical
    /// payload stages zero flakes (no commit).
    ///
    /// The transaction's insert templates must all target this graph (the
    /// parser homes them there): the default graph or a user named graph.
    /// Reserved system graphs are rejected at staging. `None` for every
    /// ordinary transaction.
    pub sync_graph: Option<GraphSel>,
}

/// A SPARQL graph-management operation (SPARQL 1.1 Update §3.2), executed at
/// staging time. Carried on [`Txn::graph_mgmt`].
///
/// `CREATE` and a `SILENT` `LOAD` of an unfetchable source lower to an ordinary
/// `Txn` that writes no flake (a `CREATE` registers its graph through
/// `write_graphs`), so they are **not** represented here.
#[derive(Debug, Clone)]
pub enum GraphMgmtOp {
    /// Retract every flake in the target graph(s) (`CLEAR`). The graphs
    /// remain, and so does their history: a query as of an earlier `t` still
    /// sees what they held.
    Clear(GraphTarget),

    /// Take the target graph(s) out of the ledger (`DROP`): nothing they held
    /// is queryable afterwards, at the head or as of any earlier `t`. The
    /// commits that wrote it keep it, so a rebuild that ignores the drop — a
    /// branch from before it, say — recovers it. The commit records the drop
    /// and retracts nothing (see `Commit::graph_drops`).
    ///
    /// A named graph no longer exists until something writes to it again; the
    /// default graph always exists, so `DROP DEFAULT` leaves it empty, without
    /// its history. The reserved system graphs cannot be dropped, and only an
    /// unrestricted identity may drop at all: the drop takes facts a policy
    /// may hide from the caller.
    Drop {
        /// The graph(s) to drop.
        target: GraphTarget,
        /// `SILENT`: dropping a graph that does not exist is a no-op rather
        /// than an error.
        silent: bool,
    },

    /// Copy all flakes from `from` into `to` (`ADD`), optionally clearing the
    /// destination first (`COPY`, `MOVE`) and/or dropping the source
    /// afterwards (`MOVE`). A `from == to` transfer is a no-op (staging
    /// short-circuits).
    Transfer {
        /// Source graph to scan.
        from: GraphSel,
        /// Destination graph to assert the copied flakes into.
        to: GraphSel,
        /// Retract the destination before copying (COPY / MOVE, not ADD).
        /// The destination lives on, so it is cleared, keeping its history.
        clear_dest: bool,
        /// Drop the source after copying (MOVE only): the source ceases to
        /// exist, as [`GraphMgmtOp::Drop`] — and needs an unrestricted
        /// identity for the same reason.
        drop_src: bool,
        /// `SILENT`: suppress the "source graph does not exist" error. Per
        /// SPARQL 1.1 Update §3.2, a transfer from a never-registered source
        /// graph errors unless `SILENT`; without the guard COPY/MOVE would
        /// clear the destination and copy nothing back in, silently emptying it
        /// (roadmap O3). An emptied-but-registered source is a legitimate empty
        /// source (registry is additive-only, D-6), not an error.
        silent: bool,
    },
}

/// Target of a `CLEAR`/`DROP` — one graph, or a registry-resolved scope.
///
/// `Named`/`All` are expanded against the ledger's `GraphRegistry` at staging
/// time (the set of populated named graphs is only known then).
#[derive(Debug, Clone)]
pub enum GraphTarget {
    /// The default graph (g_id 0).
    Default,
    /// A single named graph, by expanded IRI.
    Graph(String),
    /// Every populated named graph (not the default graph).
    Named,
    /// The default graph and every populated named graph.
    All,
}

/// A single-graph selector: the default graph or one named graph (expanded IRI).
/// Source/destination of a [`GraphMgmtOp::Transfer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphSel {
    /// The default graph.
    Default,
    /// A named graph, by expanded IRI.
    Graph(String),
}

impl Txn {
    /// Create a new empty insert transaction
    pub fn insert() -> Self {
        Self {
            txn_type: TxnType::Insert,
            where_patterns: Vec::new(),
            sparql_where: None,
            delete_templates: Vec::new(),
            insert_templates: Vec::new(),
            values: None,
            unmatched_optional: UnmatchedOptional::Unbound,
            update_where_default_graph_iris: None,
            update_where_named_graphs: None,
            update_where_names_ledger_default: false,
            collection_cells: Vec::new(),
            opts: TxnOpts::default(),
            vars: VarRegistry::new(),
            txn_meta: Vec::new(),
            write_graphs: BTreeSet::new(),
            namespace_delta: std::collections::HashMap::new(),
            graph_mgmt: None,
            sync_graph: None,
        }
    }

    /// Create a graph-management transaction (CLEAR/DROP/COPY/MOVE/ADD).
    ///
    /// The DELETE/INSERT templates and WHERE clause are empty; staging reads
    /// the directive from [`Txn::graph_mgmt`] and executes it by whole-graph
    /// scan. `write_graphs` still carries any newly-referenced destination
    /// graph IRI so the commit registers it.
    pub fn graph_mgmt(op: GraphMgmtOp) -> Self {
        Self {
            graph_mgmt: Some(op),
            ..Self::update()
        }
    }

    /// Retract every flake in a named graph (the non-SPARQL analog of
    /// `CLEAR GRAPH <iri>`). The graph and its history remain.
    pub fn clear_graph(iri: impl Into<String>) -> Self {
        Txn::graph_mgmt(GraphMgmtOp::Clear(GraphTarget::Graph(iri.into())))
    }

    /// Drop a named graph (the non-SPARQL analog of `DROP GRAPH <iri>`): it
    /// and its history are no longer queryable. See [`GraphMgmtOp::Drop`].
    pub fn drop_graph(iri: impl Into<String>) -> Self {
        Txn::graph_mgmt(GraphMgmtOp::Drop {
            target: GraphTarget::Graph(iri.into()),
            silent: false,
        })
    }

    /// Retract every flake in the default graph.
    pub fn clear_default_graph() -> Self {
        Txn::graph_mgmt(GraphMgmtOp::Clear(GraphTarget::Default))
    }

    /// Copy all flakes from one named graph into another, replacing the
    /// destination's prior contents (the non-SPARQL analog of `COPY <from> TO
    /// <to>`). A destination equal to the source is a no-op.
    pub fn copy_graph(from: impl Into<String>, to: impl Into<String>) -> Self {
        let to_iri = to.into();
        let mut txn = Txn::graph_mgmt(GraphMgmtOp::Transfer {
            from: GraphSel::Graph(from.into()),
            to: GraphSel::Graph(to_iri.clone()),
            clear_dest: true,
            drop_src: false,
            // Builder-API COPY errors on a never-registered source, matching
            // non-SILENT SPARQL COPY (roadmap O3).
            silent: false,
        });
        // Register the (possibly-new) destination graph so the commit envelope
        // persists its g_id; `apply_delta` skips already-registered IRIs.
        txn.write_graphs.insert(to_iri);
        txn
    }

    /// Move all flakes from one named graph into another — copy semantics, then
    /// the source is dropped (the non-SPARQL analog of `MOVE <from> TO <to>`).
    /// A destination equal to the source is a no-op.
    pub fn move_graph(from: impl Into<String>, to: impl Into<String>) -> Self {
        let to_iri = to.into();
        let mut txn = Txn::graph_mgmt(GraphMgmtOp::Transfer {
            from: GraphSel::Graph(from.into()),
            to: GraphSel::Graph(to_iri.clone()),
            clear_dest: true,
            drop_src: true,
            // Builder-API MOVE errors on a never-registered source, matching
            // non-SILENT SPARQL MOVE (roadmap O3).
            silent: false,
        });
        txn.write_graphs.insert(to_iri);
        txn
    }

    /// Merge all flakes from one named graph into another, keeping the
    /// destination's prior contents (the non-SPARQL analog of `ADD <from> TO
    /// <to>`). A destination equal to the source is a no-op.
    pub fn add_graph(from: impl Into<String>, to: impl Into<String>) -> Self {
        let to_iri = to.into();
        let mut txn = Txn::graph_mgmt(GraphMgmtOp::Transfer {
            from: GraphSel::Graph(from.into()),
            to: GraphSel::Graph(to_iri.clone()),
            clear_dest: false,
            drop_src: false,
            // Builder-API ADD errors on a never-registered source, matching
            // non-SILENT SPARQL ADD (roadmap O3).
            silent: false,
        });
        txn.write_graphs.insert(to_iri);
        txn
    }

    /// Create a new empty upsert transaction
    pub fn upsert() -> Self {
        Self {
            txn_type: TxnType::Upsert,
            ..Self::insert()
        }
    }

    /// Create a new empty update transaction
    pub fn update() -> Self {
        Self {
            txn_type: TxnType::Update,
            ..Self::insert()
        }
    }

    /// Set the graph-synchronization target (see [`Txn::sync_graph`]).
    pub fn with_sync_graph(mut self, graph: GraphSel) -> Self {
        self.sync_graph = Some(graph);
        self
    }

    /// Add a WHERE pattern
    pub fn with_where(mut self, pattern: UnresolvedPattern) -> Self {
        self.where_patterns.push(pattern);
        self
    }

    /// Add multiple WHERE patterns
    pub fn with_wheres(mut self, patterns: Vec<UnresolvedPattern>) -> Self {
        self.where_patterns.extend(patterns);
        self
    }

    /// Add a DELETE template
    pub fn with_delete(mut self, template: TripleTemplate) -> Self {
        self.delete_templates.push(template);
        self
    }

    /// Add multiple DELETE templates
    pub fn with_deletes(mut self, templates: Vec<TripleTemplate>) -> Self {
        self.delete_templates.extend(templates);
        self
    }

    /// Add an INSERT template
    pub fn with_insert(mut self, template: TripleTemplate) -> Self {
        self.insert_templates.push(template);
        self
    }

    /// Add multiple INSERT templates
    pub fn with_inserts(mut self, templates: Vec<TripleTemplate>) -> Self {
        self.insert_templates.extend(templates);
        self
    }

    /// Set transaction options
    pub fn with_opts(mut self, opts: TxnOpts) -> Self {
        self.opts = opts;
        self
    }

    /// Set variable registry
    pub fn with_vars(mut self, vars: VarRegistry) -> Self {
        self.vars = vars;
        self
    }

    /// Set inline VALUES bindings
    pub fn with_values(mut self, values: InlineValues) -> Self {
        self.values = Some(values);
        self
    }

    /// Set transaction metadata
    pub fn with_txn_meta(mut self, txn_meta: Vec<TxnMetaEntry>) -> Self {
        self.txn_meta = txn_meta;
        self
    }
}

/// A triple template with potential variables
///
/// Used in both WHERE patterns (for matching) and INSERT/DELETE (for generation).
///
/// # List support
///
/// The `list_index` field supports ordered lists (JSON-LD `@list`). When parsing
/// list-valued properties, each list item becomes a separate template with its
/// position stored in `list_index`. This maps directly to `FlakeMeta.i` in flakes.
///
/// - `list_index: None` - normal multi-valued predicate (unordered)
/// - `list_index: Some(i)` - list element at position `i` for this (subject, predicate)
#[derive(Debug, Clone)]
pub struct TripleTemplate {
    /// Subject term
    pub subject: TemplateTerm,

    /// Predicate term
    pub predicate: TemplateTerm,

    /// Object term
    pub object: TemplateTerm,

    /// Datatype constraint for the object (resolved during parsing, None if not yet known)
    pub dtc: Option<DatatypeConstraint>,

    /// List index for ordered collections (maps to FlakeMeta.i)
    ///
    /// - `None`: normal triple (unordered multi-value)
    /// - `Some(i)`: list element at position `i`
    pub list_index: Option<i32>,

    /// The list a member belongs to, unique among a transaction's insert
    /// templates. A position names no list, so this is what tells two lists
    /// on one subject and predicate apart (see [`crate::lists`]).
    pub list_id: Option<u32>,

    /// Whether the list holds lists: `list_index` is then a leaf's position
    /// in its tree ([`fluree_db_core::list_index::Leaf`]).
    pub list_nested: bool,

    /// The graph this template writes to.
    pub graph: TemplateGraph,
}

impl TripleTemplate {
    /// Create a new triple template
    pub fn new(subject: TemplateTerm, predicate: TemplateTerm, object: TemplateTerm) -> Self {
        Self {
            subject,
            predicate,
            object,
            dtc: None,
            list_index: None,
            list_id: None,
            list_nested: false,
            graph: TemplateGraph::Default,
        }
    }

    /// Set the datatype constraint
    pub fn with_dtc(mut self, dtc: DatatypeConstraint) -> Self {
        self.dtc = Some(dtc);
        self
    }

    /// Set the list index (for ordered collections / @list support)
    pub fn with_list_index(mut self, index: i32) -> Self {
        self.list_index = Some(index);
        self
    }

    /// Make this template member `index` of list `list` (see
    /// [`Self::list_id`]).
    pub fn in_list(mut self, list: u32, index: i32) -> Self {
        self.list_index = Some(index);
        self.list_id = Some(list);
        self
    }

    /// Write to the named graph `iri`. The transaction must also list it in
    /// [`Txn::write_graphs`]. Staging resolves `iri` in the ledger it writes
    /// (the ledger's own address is its default graph).
    pub fn in_graph(mut self, iri: impl Into<Arc<str>>) -> Self {
        self.graph = TemplateGraph::Iri(iri.into());
        self
    }

    /// Write to the graph named by `var`'s binding in each WHERE solution.
    pub fn with_graph_var(mut self, var: VarId) -> Self {
        self.graph = TemplateGraph::Var(var);
        self
    }
}

/// The graph a [`TripleTemplate`] writes to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum TemplateGraph {
    /// The default graph.
    #[default]
    Default,
    /// A named graph, by IRI.
    Iri(Arc<str>),
    /// `GRAPH ?g`: the graph named by this variable's binding in each WHERE
    /// solution, resolved at staging time.
    Var(VarId),
}

/// A write-side graph name after resolution: the default graph, a named
/// graph by absolute IRI (the ledger's config graph included), a ledger
/// address, or a WHERE variable (`GRAPH ?g`, update templates only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphName {
    /// The default graph.
    Default,
    /// A named graph.
    Iri(fluree_db_core::dataset_ref::GraphIri),
    /// An address of the ledger being written that expands to no absolute IRI.
    Address(AddressName),
    /// The graph a WHERE variable binds.
    Var(VarId),
}

/// A graph name written as an address of the ledger being written that
/// expands to no absolute IRI: `mydb#config` or a bare `mydb` (no scheme), or
/// `mydb:main` under strict compact-IRI checking with no `mydb` prefix in the
/// `@context`. It is kept as written, as a `from` source is, and staging reads
/// it through the ledger's graph-position table like any graph IRI (the
/// ledger's own address writes its default graph, `L#config` the config
/// graph, `L#<g>` the graph `<g>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressName(Arc<str>);

impl AddressName {
    /// `written`, if it is an address of the ledger `ledger_id`, in any
    /// spelling. Another ledger's address is not one: it stays the name it
    /// is, which expands to no absolute IRI.
    pub fn parse(written: &str, ledger_id: &str) -> Option<Self> {
        let ledger = fluree_db_core::LedgerId::parse(ledger_id).ok()?;
        let no_graphs = |_: &str| None;
        fluree_db_core::TargetLedger::new(&ledger, &no_graphs)
            .names_this_ledger(written)
            .then(|| Self(written.into()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The graph every template of one lexical scope is written to.
///
/// A JSON-LD node's statements, and those of every node nested in it, are
/// written to the node's scope: its own graph selector if it has one, else
/// its parent's. The parser passes the scope down the recursion by
/// reference, so a nested node cannot be emitted without one.
///
/// Built only by [`WriteGraphs::scope`] or [`GraphScope::default_graph`], so
/// a named graph a scope can carry is always registered in
/// [`Txn::write_graphs`]. Every scope's IRI, the update `graph` key's
/// included, is read by staging through the ledger's graph-position table
/// ([`TargetLedger::graph_position`](fluree_db_core::TargetLedger::graph_position)),
/// so the ledger's own address writes its default graph in every scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphScope {
    graph: TemplateGraph,
}

impl GraphScope {
    /// The default graph.
    pub fn default_graph() -> Self {
        GraphScope {
            graph: TemplateGraph::Default,
        }
    }

    /// The graph this scope writes to.
    pub fn graph(&self) -> &TemplateGraph {
        &self.graph
    }

    /// Emit one template in this scope.
    ///
    /// This is the one template-level emitter of `f:reifiesGraph`: a
    /// reifier's `f:reifiesSubject` statement emitted in a named scope is
    /// accompanied by `(reifier, f:reifiesGraph, <the scope's graph>)` in the
    /// same scope, so a reifier bundle always names the graph of the edge it
    /// reifies, which is the graph the bundle itself is written to. Nothing
    /// else writes the anchor into templates.
    #[allow(clippy::too_many_arguments)]
    pub fn emit(
        &self,
        out: &mut Vec<TripleTemplate>,
        ns: &mut crate::namespace::NamespaceRegistry,
        subject: TemplateTerm,
        predicate: TemplateTerm,
        object: TemplateTerm,
        dtc: Option<DatatypeConstraint>,
        list_index: Option<i32>,
        list_id: Option<u32>,
        list_nested: bool,
    ) {
        let anchor = match (&self.graph, &predicate) {
            (TemplateGraph::Default, _) => None,
            (graph, TemplateTerm::Sid(p)) if is_reifies_subject(p) => Some(match graph {
                TemplateGraph::Iri(iri) => TemplateTerm::Sid(ns.sid_for_iri(iri)),
                TemplateGraph::Var(var) => TemplateTerm::Var(*var),
                TemplateGraph::Default => unreachable!("matched above"),
            }),
            _ => None,
        };
        let anchor_subject = anchor.as_ref().map(|_| subject.clone());
        out.push(TripleTemplate {
            subject,
            predicate,
            object,
            dtc,
            list_index,
            list_id,
            list_nested,
            graph: self.graph.clone(),
        });
        if let (Some(reifier), Some(graph)) = (anchor_subject, anchor) {
            out.push(TripleTemplate {
                subject: reifier,
                predicate: TemplateTerm::Sid(Sid::new(
                    fluree_vocab::namespaces::FLUREE_DB,
                    fluree_vocab::db::REIFIES_GRAPH,
                )),
                object: graph,
                dtc: None,
                list_index: None,
                list_id: None,
                list_nested: false,
                graph: self.graph.clone(),
            });
        }
    }
}

/// Whether `p` is `f:reifiesSubject`, compared without allocating.
pub(crate) fn is_reifies_subject(p: &Sid) -> bool {
    p.namespace_code == fluree_vocab::namespaces::FLUREE_DB
        && &*p.name == fluree_vocab::db::REIFIES_SUBJECT
}

/// The named graphs one transaction writes to, interned so every template of
/// a graph shares its IRI. The only way to obtain a named [`GraphScope`].
#[derive(Debug, Default)]
pub struct WriteGraphs {
    interned: std::collections::HashMap<String, Arc<str>>,
}

impl WriteGraphs {
    /// No graphs yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The scope for `name`, registering a named graph as a write target.
    pub fn scope(&mut self, name: GraphName) -> GraphScope {
        match name {
            GraphName::Default => GraphScope::default_graph(),
            GraphName::Var(var) => GraphScope {
                graph: TemplateGraph::Var(var),
            },
            GraphName::Iri(iri) => GraphScope {
                graph: TemplateGraph::Iri(self.intern(iri.as_arc())),
            },
            GraphName::Address(address) => GraphScope {
                graph: TemplateGraph::Iri(self.intern(&address.0)),
            },
        }
    }

    /// `name`, registered as a write target, shared with every scope of it.
    fn intern(&mut self, name: &Arc<str>) -> Arc<str> {
        match self.interned.get(&**name) {
            Some(interned) => Arc::clone(interned),
            None => {
                self.interned.insert(name.to_string(), Arc::clone(name));
                Arc::clone(name)
            }
        }
    }

    /// The registered named-graph IRIs, for [`Txn::write_graphs`].
    pub fn into_iris(self) -> BTreeSet<String> {
        self.interned.into_keys().collect()
    }
}

/// A term in a triple template
#[derive(Debug, Clone)]
pub enum TemplateTerm {
    /// Variable reference (will be substituted from bindings)
    Var(VarId),

    /// Constant IRI/node (already resolved to a Sid)
    Sid(Sid),

    /// Constant literal value
    Value(FlakeValue),

    /// Blank node (will be skolemized to a Sid during flake generation)
    BlankNode(String),

    /// An RDF 1.2 triple term, its positions resolved per solution; only an
    /// object position takes one.
    TripleTerm(Box<TemplateTripleTerm>),
}

/// The positions of a [`TemplateTerm::TripleTerm`], with the object's
/// datatype or language tag when the template declares one.
#[derive(Debug, Clone)]
pub struct TemplateTripleTerm {
    pub s: TemplateTerm,
    pub p: TemplateTerm,
    pub o: TemplateTerm,
    pub dtc: Option<fluree_db_core::DatatypeConstraint>,
}

impl TemplateTerm {
    /// Check if this term is a variable
    pub fn is_var(&self) -> bool {
        matches!(self, TemplateTerm::Var(_))
    }

    /// Check if this term is a blank node
    pub fn is_blank_node(&self) -> bool {
        matches!(self, TemplateTerm::BlankNode(_))
    }

    /// Check if this term is bound (not a variable)
    pub fn is_bound(&self) -> bool {
        !self.is_var()
    }

    /// This term, or each position of a triple term, recursively.
    pub fn for_each_leaf<'a>(&'a self, f: &mut impl FnMut(&'a TemplateTerm)) {
        match self {
            TemplateTerm::TripleTerm(t) => {
                for term in [&t.s, &t.p, &t.o] {
                    term.for_each_leaf(f);
                }
            }
            leaf => f(leaf),
        }
    }
}

/// Inline VALUES bindings for initial solutions
#[derive(Debug, Clone)]
pub struct InlineValues {
    /// Variables that are bound by this VALUES clause
    pub vars: Vec<VarId>,

    /// Rows of values (each row has same length as vars)
    pub rows: Vec<Vec<ValuesCell>>,
}

impl InlineValues {
    /// Create new inline values
    pub fn new(vars: Vec<VarId>, rows: Vec<Vec<ValuesCell>>) -> Self {
        Self { vars, rows }
    }
}

/// A VALUES cell: its term, and the datatype or language tag its value
/// object names, which the term's value alone cannot carry.
#[derive(Debug, Clone)]
pub struct ValuesCell {
    pub term: TemplateTerm,
    pub dtc: Option<DatatypeConstraint>,
}

impl From<TemplateTerm> for ValuesCell {
    fn from(term: TemplateTerm) -> Self {
        Self { term, dtc: None }
    }
}

/// A Cypher relationship variable's `DELETE`: the delete template that
/// retracts the edge the relationship was matched on (see
/// [`TxnOpts::relationship_deletes`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationshipDelete {
    /// The relationship variable, which a refusal names.
    pub var: String,
    /// The template's index in [`Txn::delete_templates`].
    pub template: usize,
}

/// Transaction options
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TxnOpts {
    /// Branch to commit to (defaults to main branch)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,

    /// JSON-LD context for IRI expansion
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<serde_json::Value>,

    /// Whether to parse bare "?var" object strings as variables in update transactions.
    ///
    /// When false, bare "?x" object values are treated as literal strings unless
    /// explicitly wrapped as {"@variable": "?x"}.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_var_parsing: Option<bool>,

    /// Whether to store the original transaction payload for audit/history.
    ///
    /// When `Some(true)`, the API layer may persist the raw transaction JSON
    /// alongside the commit record (so it can be retrieved via history with
    /// `txn: true`). When `None`/`Some(false)`, the raw transaction is not stored
    /// unless explicitly provided (e.g., signed credential envelope).
    ///
    /// Note: This flag is intentionally *opt-in* to avoid large memory and
    /// storage overhead for bulk ingest (e.g., Turtle expanded to huge JSON-LD).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_raw_txn: Option<bool>,

    /// Override the strict compact-IRI guard for this transaction.
    ///
    /// When `Some(false)`, unresolved compact-looking IRIs (e.g. `ex:Person`
    /// without `ex` in `@context`) pass through silently instead of being
    /// rejected. When `None`, the guard reads `opts.strictCompactIri` from
    /// the transaction JSON, defaulting to `true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strict_compact_iri: Option<bool>,

    /// Require well-formed JSON-LD IRIs, resolved datatypes and language tags.
    /// Reject unmapped properties and classes and string contexts.
    /// Overrides the transaction body's `opts.rejectUnmappedTerms` (default false).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reject_unmapped_terms: Option<bool>,

    /// LPG-style edge-annotation lifecycle: when `Some(true)`, the
    /// cascade that fires on a base-edge retract also retracts the
    /// body metadata of **every** annotation pointing at that edge,
    /// including ones with explicit user-supplied `@id`s. Matches
    /// Cypher / LPG semantics where deleting a relationship deletes
    /// its property metadata.
    ///
    /// Default (`None` or `Some(false)`): RDF mode — only anonymous
    /// (blank-node) annotation metadata is cleaned up, since the
    /// synthetic SID is unaddressable. Explicit-IRI annotations are
    /// preserved as ordinary RDF on the named subject.
    ///
    /// Read from the transaction JSON's `opts.lpgEdgeLifecycle` field
    /// (camelCase) when `None` here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lpg_edge_lifecycle: Option<bool>,

    /// The delete templates of a Cypher `DELETE r` (or several), each of which
    /// retracts the edge relationship `r` was matched on. An edge one of them
    /// retracts must carry at most one relationship: retracting the edge takes
    /// every relationship on it with it (the `f:reifies*` cascade), so staging
    /// refuses an edge that carries others, naming the variable. Deleting one
    /// of several parallel relationships isn't supported.
    ///
    /// An edge another delete template retracts too is exempt: that is a
    /// `DETACH DELETE` of an endpoint, which takes every relationship on the
    /// node. Edges no relationship's DELETE retracts aren't checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relationship_deletes: Option<Vec<RelationshipDelete>>,

    /// Skolemization id override for blank-node minting in this transaction.
    ///
    /// When set, staging uses this id instead of a generated timestamp in the
    /// `fdb-{txn_id}-{solution}-{label}` skolem key, making created-entity
    /// Sids reconstructible by the caller (Cypher `CREATE … RETURN n`
    /// resolves the created node from the id it supplied). Must be unique per
    /// committed transaction — reuse would collide freshly minted subjects
    /// with an earlier commit's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skolem_txn_id: Option<String>,

    /// Inline SHACL shape definitions for *this transaction only*.
    ///
    /// JSON-LD document carrying SHACL shapes (sh:NodeShape /
    /// sh:targetClass / sh:property / ...). When set, the shapes are
    /// parsed at SHACL validation time against the staged namespace
    /// registry and added to the engine's shape source list — they
    /// enforce additively alongside any same-ledger or cross-ledger
    /// shapes configured via `f:shapesSource`. The shapes themselves
    /// are not staged into the data ledger; they exist only for this
    /// transaction's validation pass.
    ///
    /// Use cases: ad-hoc shape testing before committing to `#config`,
    /// per-tenant validation layers, application-level shape governance
    /// that should not live in the ledger's permanent state.
    ///
    /// Trade-off vs same-ledger shapes: inline shapes leave no audit
    /// trail in the ledger ("which shapes validated which commit?"
    /// can't be reconstructed from history). If auditability matters,
    /// prefer `f:shapesSource`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shapes: Option<serde_json::Value>,

    /// Requested SHACL validation mode for *this transaction only*.
    ///
    /// `Some(Warn)` asks to soften a `Reject` posture to warn-and-commit;
    /// `Some(Reject)` asks to harden a `Warn` posture. Read from the
    /// transaction JSON's `opts.validationMode` (`"warn"` / `"reject"`)
    /// when unset here.
    ///
    /// This is a *request*, not a command: strengthening is always
    /// honored, but softening is granted only when the ledger config's
    /// SHACL `f:overrideControl` permits it for the request's verified
    /// identity (`f:OverrideAll`, the default, permits everyone; an
    /// `f:overrideControl` of `f:OverrideNone` or an identity-restricted
    /// list gates it). A denied softening request keeps the configured
    /// posture and logs a warning — it does not fail the transaction.
    ///
    /// Use case: a remediation agent whose corrective writes transiently
    /// violate shapes gets per-write softening without flipping the
    /// graph's standing validation posture for every other writer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub validation_mode: Option<fluree_db_core::ledger_config::ValidationMode>,

    /// Auth-layer-verified identity of the caller, the value the SHACL
    /// group's `f:overrideControl` gates `validation_mode` on.
    ///
    /// This is *context*, not a request: it is never read from the
    /// transaction JSON (`#[serde(skip)]`, and `parse_transaction` does not
    /// look for it), so a caller cannot satisfy an `f:IdentityRestricted`
    /// allow-list by writing a DID into `opts`. The stage builders' `server_identity`
    /// setter is the intended way to set it; the server does so from the
    /// verified bearer / credential DID, and an embedding application that
    /// runs its own auth may do the same. `None` is anonymous, which an
    /// identity-restricted list denies. It rides `TxnOpts` because that is
    /// what already reaches the validation gate alongside `validation_mode`.
    #[serde(skip)]
    pub server_identity: Option<VerifiedIdentity>,

    /// Inline `f:enforceUnique` declarations for *this transaction only*.
    ///
    /// Each entry is a property IRI (full IRI; not compact prefix
    /// form) that the uniqueness enforcer should treat as
    /// `f:enforceUnique true` for the duration of this transaction.
    /// IRIs the data ledger's namespace map has never seen are
    /// dropped silently — no instance of the property exists on D,
    /// so no constraint can be violated. The list is unioned with
    /// whatever `f:constraintsSource` resolves to (same-ledger or
    /// cross-ledger) and never replaces it.
    ///
    /// Inline constraints do not persist into the ledger. The next
    /// transaction without `opts.uniqueProperties` runs without
    /// them (same trade-off as `opts.shapes`).
    ///
    /// Use cases: enforce a constraint for an ad-hoc bulk-load
    /// without committing the annotation to `#config`; per-tenant
    /// uniqueness layered on top of operator-set baselines.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unique_properties: Option<Vec<String>>,
}

impl TxnOpts {
    /// Set the branch
    pub fn branch(mut self, branch: impl Into<String>) -> Self {
        self.branch = Some(branch.into());
        self
    }

    /// Set the context
    pub fn context(mut self, ctx: serde_json::Value) -> Self {
        self.context = Some(ctx);
        self
    }

    /// Opt in/out of storing raw transaction payload for audit/history.
    pub fn store_raw_txn(mut self, enabled: bool) -> Self {
        self.store_raw_txn = Some(enabled);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_txn_builder() {
        let mut vars = VarRegistry::new();
        let s_var = vars.get_or_insert("?s");
        let p_var = vars.get_or_insert("?p");

        // Note: WHERE patterns are now parsed by the query parser (UnresolvedPattern),
        // so this test focuses on the DELETE/INSERT template builder methods.
        let txn = Txn::update()
            .with_delete(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(Sid::new(1, "ex:name")),
                TemplateTerm::Var(p_var),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(Sid::new(1, "ex:name")),
                TemplateTerm::Value(FlakeValue::String("New Name".to_string())),
            ))
            .with_vars(vars)
            .with_opts(TxnOpts::default().branch("main"));

        assert_eq!(txn.txn_type, TxnType::Update);
        assert!(txn.where_patterns.is_empty()); // No WHERE patterns added in this test
        assert_eq!(txn.delete_templates.len(), 1);
        assert_eq!(txn.insert_templates.len(), 1);
        assert_eq!(txn.opts.branch, Some("main".to_string()));
    }

    #[test]
    fn test_template_term_checks() {
        let var_term = TemplateTerm::Var(VarId(0));
        let sid_term = TemplateTerm::Sid(Sid::new(1, "ex:test"));
        let blank_term = TemplateTerm::BlankNode("_:b1".to_string());

        assert!(var_term.is_var());
        assert!(!var_term.is_bound());

        assert!(!sid_term.is_var());
        assert!(sid_term.is_bound());

        assert!(!blank_term.is_var());
        assert!(blank_term.is_blank_node());
        assert!(blank_term.is_bound());
    }
}
