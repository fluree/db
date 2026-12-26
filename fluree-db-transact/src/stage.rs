//! Transaction staging
//!
//! This module provides the `stage` function that executes a parsed transaction
//! against a ledger and produces a staged view with the resulting flakes.
//!
//! ## SHACL Validation
//!
//! When the `shacl` feature is enabled, [`validate_view_with_shacl`] validates a
//! staged view against SHACL shapes.

use crate::current_facts::{
    graph_id_in, CurrentFacts, DeleteResolver, FactIdentity, FactTerm, ListFree, ResolveStats,
    Retraction, Slot, StoredFact,
};
use crate::delete_witness::{only_deleted, witnessed_templates, WitnessContext};
use crate::error::{Result, TransactError};
use crate::generate::{infer_datatype, FlakeAccumulator, FlakeGenerator, WriteGraph};
use crate::ir::InlineValues;
use crate::ir::{
    GraphMgmtOp, GraphSel, GraphTarget, TemplateGraph, TemplateTerm, TripleTemplate, Txn, TxnType,
};
use crate::namespace::NamespaceRegistry;
use fluree_db_binary_index::{BinaryIndexStore, HeadGraphNames};
use fluree_db_core::graph_registry::{DEFAULT_GRAPH_ID, FIRST_USER_GRAPH_ID, TXN_META_GRAPH_ID};
use fluree_db_core::ledger_config::ListStorage;
use fluree_db_core::tracking::schedule::TXN_BASELINE_MICRO_FUEL;
use fluree_db_core::DatatypeConstraint;
use fluree_db_core::OverlayProvider;
use fluree_db_core::Tracker;
use fluree_db_core::{
    Flake, FlakeValue, GraphId, GraphPosition, MemberRef, Sid, TargetError, TargetLedger,
};
use fluree_db_ledger::{IndexConfig, LedgerState, StagedLedger};
use fluree_db_policy::{
    lookup_subject_classes, PolicyContext, PolicyDecision, PolicyError, PolicyWrapper,
    WriteFlakeInfo, WriteVerb,
};
use fluree_db_query::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use fluree_db_query::lookup::LiveGraphs;
use fluree_db_query::parse::{lower_unresolved_patterns, UnresolvedPattern};
use fluree_db_query::{
    Batch, Binding, Pattern, QueryPolicyEnforcer, QueryPolicyExecutor, VarId, VarRegistry,
};
use fluree_db_sparql::ast::{
    QueryBody as SparqlQueryBody, SelectClause, SelectQuery, SolutionModifiers, SparqlAst,
    WhereClause as SparqlWhereClauseAst,
};
use fluree_db_sparql::lower_sparql;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::Instrument;

#[cfg(feature = "shacl")]
use fluree_db_shacl::{ShaclCache, ShaclEngine, ValidationReport};

/// Routing stamp site for a DELETE whose templates a WHERE triple
/// witnesses: `proceed` when the witnessed rows retract with no read (the
/// ledger holds no `@list` position), `fallback:gate_declined` when they read
/// their slots for list positions.
pub const DELETE_WITNESSED_SITE: &str = "delete_witnessed";

/// Build a reverse lookup from graph Sid → GraphId.
///
/// Given `graph_sids` (ledger GraphId → Sid), returns the
/// inverse mapping. Used by SHACL/policy to determine which graph a flake
/// belongs to based on its `Flake.g` field.
/// In LPG mode (`opts.lpgEdgeLifecycle`, which Cypher `DELETE` sets), deleting
/// a relationship's edge deletes the relationship:
///
/// 1. A retracted triple retracts every link naming it.
/// 2. A reifier left with no link loses its body.
///
/// RDF 1.2 entails neither, so outside LPG mode a transaction retracts only
/// what it names: a reifier and its link outlive the triple they reify, and
/// the annotation syntax, which joins the triple, stops matching them.
///
/// Links derived from legacy `f:reifies*` bundles read like any other link;
/// retracting one leaves the bundle, whose derived assert the retract cancels
/// in novelty and at the next index build alike.
async fn cascade_attachment_retracts(
    flakes: &[Flake],
    ledger: &LedgerState,
    reverse_graph: &HashMap<Sid, GraphId>,
    new_t: i64,
    lpg_edge_lifecycle: bool,
    relationship_edges: &HashMap<EdgeId, Vec<String>>,
) -> Result<Vec<Flake>> {
    use fluree_db_core::comparator::IndexType;
    use fluree_db_core::range::{RangeMatch, RangeOptions, RangeTest};
    use fluree_db_core::{is_annotation_predicate, is_rdf_reifies, FlakeValue, TripleTermValue};
    use std::collections::BTreeMap;

    let mut cascade = Vec::new();
    if !lpg_edge_lifecycle
        || (!ledger.snapshot.has_annotations && !ledger.novelty.has_annotations())
    {
        return Ok(cascade);
    }

    let span = tracing::debug_span!(
        "cascade_reifies_bundle",
        retract_input_count = flakes.iter().filter(|f| !f.op).count(),
        lpg_edge_lifecycle,
        cascade_count = tracing::field::Empty,
    );
    async {
        let to_t = ledger.t();
        let scan = |g_id: GraphId, index: IndexType, rm: RangeMatch| {
            fluree_db_core::range_with_overlay(
                &ledger.snapshot,
                g_id,
                ledger.novelty.as_ref(),
                index,
                RangeTest::Eq,
                rm,
                RangeOptions::new().with_to_t(to_t),
            )
        };
        let reifies = fluree_db_core::rdf_reifies_sid().clone();
        let retract = |f: &Flake, g: Option<&Sid>| {
            let mut r = f.clone();
            r.g = g.cloned();
            r.t = new_t;
            r.op = false;
            r
        };

        // This transaction's own link ops, by (graph, reifier).
        let mut txn_link_retracts: HashSet<(GraphId, Sid, FlakeValue)> = HashSet::new();
        let mut txn_linked: HashSet<(GraphId, Sid)> = HashSet::new();
        let mut explicit: BTreeMap<(GraphId, Sid), Option<Sid>> = BTreeMap::new();
        for f in flakes.iter().filter(|f| is_rdf_reifies(&f.p)) {
            let g_id = resolve_flake_graph_id(f, reverse_graph)?;
            if f.op {
                txn_linked.insert((g_id, f.s.clone()));
            } else {
                txn_link_retracts.insert((g_id, f.s.clone(), f.o.clone()));
                explicit.insert((g_id, f.s.clone()), f.g.clone());
            }
        }

        // Links this cascade retracts, by (graph, reifier), with the graph
        // they are retracted in.
        let mut unlinked: BTreeMap<(GraphId, Sid), (Option<Sid>, Vec<FlakeValue>)> =
            BTreeMap::new();

        // 1. Retracted triples.
        for flake in flakes {
            if flake.op || is_annotation_predicate(&flake.p) {
                continue;
            }
            // A list element is never reified.
            if flake.m.as_ref().is_some_and(|m| m.i.is_some()) {
                continue;
            }
            let g_id = resolve_flake_graph_id(flake, reverse_graph)?;
            let term = FlakeValue::TripleTerm(Box::new(TripleTermValue {
                s: flake.s.clone(),
                p: flake.p.clone(),
                o: flake.o.clone(),
                dt: flake.dt.clone(),
                lang: flake.m.as_ref().and_then(|m| m.lang.clone()),
            }));
            let links = scan(
                g_id,
                IndexType::Post,
                RangeMatch::new()
                    .with_predicate(reifies.clone())
                    .with_object(term.clone()),
            )
            .await?;
            // A Cypher `DELETE r` means one relationship, but retracting the
            // edge takes every relationship on it: refuse an edge that
            // carries others, whatever the statement's MATCH kept.
            if let Some(rels) = relationship_edges.get(&edge_id(flake)) {
                let on_edge = links
                    .iter()
                    .filter(|l| !txn_link_retracts.contains(&(g_id, l.s.clone(), term.clone())))
                    .count();
                if on_edge > 1 {
                    return Err(TransactError::UnsupportedFeature(format!(
                        "DELETE of relationship `{}` failed: parallel relationships share its \
                         underlying edge, so deleting one would affect the others. \
                         Per-occurrence DELETE of a parallel relationship is not yet supported.",
                        rels.join("`, `")
                    )));
                }
            }
            for link in links {
                if txn_link_retracts.contains(&(g_id, link.s.clone(), term.clone())) {
                    continue;
                }
                cascade.push(retract(&link, flake.g.as_ref()));
                let entry = unlinked
                    .entry((g_id, link.s))
                    .or_insert_with(|| (flake.g.clone(), Vec::new()));
                entry.1.push(term.clone());
            }
        }

        // 2. Bodies of reifiers left with no link.
        for (key, g_sid) in explicit {
            unlinked.entry(key).or_insert((g_sid, Vec::new()));
        }
        for ((g_id, ann), (g_sid, terms)) in unlinked {
            if txn_linked.contains(&(g_id, ann.clone())) {
                continue;
            }
            let current = scan(
                g_id,
                IndexType::Spot,
                RangeMatch::new().with_subject(ann.clone()),
            )
            .await?;
            let keeps_link = current.iter().any(|f| {
                is_rdf_reifies(&f.p)
                    && !terms.contains(&f.o)
                    && !txn_link_retracts.contains(&(g_id, ann.clone(), f.o.clone()))
            });
            if keeps_link {
                continue;
            }
            let body: Vec<Flake> = current
                .iter()
                .filter(|f| !is_annotation_predicate(&f.p))
                .map(|f| retract(f, g_sid.as_ref()))
                .collect();
            cascade.extend(body);
        }

        tracing::Span::current().record("cascade_count", cascade.len());
        Ok(cascade)
    }
    .instrument(span)
    .await
}

/// Build a reverse lookup from graph Sid → GraphId.
///
/// Given `graph_sids` (ledger GraphId → Sid), returns the
/// inverse mapping. Used by SHACL/policy to determine which graph a flake
/// belongs to based on its `Flake.g` field.
fn build_reverse_graph_lookup(graph_sids: &HashMap<GraphId, Sid>) -> HashMap<Sid, GraphId> {
    graph_sids
        .iter()
        .map(|(&g_id, sid)| (sid.clone(), g_id))
        .collect()
}

/// Resolve a flake's graph ID from its `Flake.g` field.
///
/// - `None` → default graph (g_id = 0)
/// - `Some(sid)` → looked up in `reverse_graph`; returns error if unknown
fn resolve_flake_graph_id(flake: &Flake, reverse_graph: &HashMap<Sid, GraphId>) -> Result<GraphId> {
    match &flake.g {
        None => Ok(0),
        Some(g_sid) => reverse_graph.get(g_sid).copied().ok_or_else(|| {
            TransactError::FlakeGeneration(format!(
                "staged flake references unknown graph Sid: {g_sid}"
            ))
        }),
    }
}

/// Options for transaction staging
///
/// This struct groups optional configuration parameters for the [`stage`] function,
/// reducing the number of function parameters and making call sites cleaner.
#[derive(Default, Clone)]
pub struct StageOptions<'a> {
    /// Index configuration for backpressure checks.
    /// If provided, staging will fail with `NoveltyAtMax` when novelty is at capacity.
    pub index_config: Option<&'a IndexConfig>,

    /// Policy context for authorization.
    /// If provided (and not root), modify policies will be enforced on staged flakes.
    pub policy_ctx: Option<&'a PolicyContext>,

    /// Tracker for fuel accounting.
    /// If provided, fuel will be consumed for each staged flake.
    pub tracker: Option<&'a Tracker>,

    /// Graph routing map for named-graph flakes.
    ///
    /// Maps each flake's `Flake.g` to its `GraphId` for per-graph policy
    /// enforcement and SHACL validation. Several Sids can name one graph: any
    /// ledger's config graph IRI is the config graph.
    ///
    /// **Required** when any flake has `g != None`. If `None` is provided and
    /// named-graph flakes are present, `stage_flakes` will return an error.
    ///
    /// The normal `stage()` path builds this internally from `txn.write_graphs`.
    pub graph_ids: Option<&'a HashMap<Sid, GraphId>>,

    /// How the ledger stores lists, read from its config before the
    /// transaction. Under [`ListStorage::Rdf`] a list is written as the
    /// `rdf:first`/`rdf:rest` cells it denotes, a chain written out is stored
    /// as written, and a `DELETE WHERE` collection matches stored cells.
    pub list_storage: ListStorage,

    /// Namespaces pre-built flakes use that the ledger's snapshot has no
    /// code for yet (code → prefix): the registry delta they were encoded
    /// with, or the deltas of the commits being replayed.
    ///
    /// **Required** by `stage_flakes` whenever there are any: policy is
    /// judged against the table the flakes were encoded with
    /// ([`policy_in_staged_terms`]). The normal `stage()` path reads its own
    /// registry.
    pub new_namespaces: Option<&'a HashMap<u16, String>>,

    /// What is attached to the ledger's graphs, which the WHERE of an update cannot
    /// read ([`fluree_db_query::lookup::refuse_live`]).
    pub live: Option<&'a LiveGraphs>,
}

impl<'a> StageOptions<'a> {
    /// Create new stage options with all fields set to None
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the index configuration for backpressure checks
    pub fn with_index_config(mut self, config: &'a IndexConfig) -> Self {
        self.index_config = Some(config);
        self
    }

    /// Set the policy context for authorization
    pub fn with_policy(mut self, policy: &'a PolicyContext) -> Self {
        self.policy_ctx = Some(policy);
        self
    }

    /// Set the tracker for fuel accounting
    pub fn with_tracker(mut self, tracker: &'a Tracker) -> Self {
        self.tracker = Some(tracker);
        self
    }

    /// Set what is attached to the ledger's graphs
    pub fn with_live(mut self, live: Option<&'a LiveGraphs>) -> Self {
        self.live = live;
        self
    }

    /// Set the graph routing map for named-graph flakes
    pub fn with_graph_ids(mut self, graph_ids: &'a HashMap<Sid, GraphId>) -> Self {
        self.graph_ids = Some(graph_ids);
        self
    }

    /// Set the namespaces pre-built flakes use beyond the ledger's snapshot
    pub fn with_new_namespaces(mut self, new_namespaces: &'a HashMap<u16, String>) -> Self {
        self.new_namespaces = Some(new_namespaces);
        self
    }

    /// Set how the ledger stores lists
    pub fn with_list_storage(mut self, list_storage: ListStorage) -> Self {
        self.list_storage = list_storage;
        self
    }
}

/// Stage a transaction against a ledger
///
/// This function:
/// 1. Checks backpressure (rejects if novelty at max)
/// 2. Executes WHERE patterns against the ledger to get bindings
/// 3. Generates retractions from DELETE templates with those bindings
/// 4. Generates assertions from INSERT templates with those bindings
/// 5. Applies cancellation (matching assertion/retraction pairs cancel out)
/// 6. Returns a StagedLedger with the staged flakes
///
/// # Arguments
///
/// * `ledger` - The ledger state (consumed by value)
/// * `txn` - The parsed transaction IR
/// * `ns_registry` - Namespace registry for IRI resolution
/// * `options` - Optional configuration for backpressure, policy, and tracking
///
/// # Unbound Variable Behavior
///
/// When a variable in a template is unbound (no matching WHERE result) or poisoned
/// (from an OPTIONAL that didn't match), the flake is **silently skipped**. This
/// follows SPARQL UPDATE semantics where:
///
/// - `DELETE { ?s :name ?name }` with unbound `?name` produces no retractions
/// - `INSERT { ?s :name ?name }` with unbound `?name` produces no assertions
///
/// This is intentional: it allows patterns like "delete all existing values before
/// inserting new ones" to work correctly when there are no existing values.
///
/// If you need to require that all variables are bound, validate the WHERE results
/// before calling stage.
///
/// # Errors
///
/// Returns `TransactError::NoveltyAtMax` if novelty is at the maximum size and
/// reindexing is required before new transactions can be processed.
///
///
/// # Example
///
/// ```ignore
/// let options = StageOptions::new().with_index_config(&config);
/// let view = stage(ledger, txn, ns_registry, options).await?;
/// // Query the view to see staged changes
/// // Or commit the view to persist changes
/// ```
pub async fn stage(
    ledger: LedgerState,
    txn: Txn,
    ns_registry: NamespaceRegistry,
    options: StageOptions<'_>,
) -> Result<(StagedLedger, NamespaceRegistry)> {
    let (view, ns_registry, _) = stage_with_graph_delta(ledger, txn, ns_registry, options).await?;
    Ok((view, ns_registry))
}

/// [`stage`], also returning the named graphs the transaction writes, keyed
/// by ledger graph id. Graphs not yet registered carry the id the commit will
/// give them. The map covers the `Txn`'s `write_graphs`, every graph a
/// `GRAPH ?g` template resolved to, and every graph a graph-management
/// operation touches, so per-graph governance and commit registration can
/// use it directly.
pub async fn stage_with_graph_delta(
    ledger: LedgerState,
    mut txn: Txn,
    mut ns_registry: NamespaceRegistry,
    options: StageOptions<'_>,
) -> Result<(
    StagedLedger,
    NamespaceRegistry,
    rustc_hash::FxHashMap<fluree_db_core::GraphId, String>,
)> {
    // Staging reads the ledger's index (WHERE, upsert, graph management), so
    // refuse before the first read if this process has not loaded it.
    crate::check_index_loaded(&ledger.snapshot)?;

    // SPARQL graph-management verbs (CLEAR/DROP/COPY/MOVE/ADD) execute by a
    // whole-graph scan + retract/re-home at staging time rather than by the
    // template/WHERE pipeline below. Dispatch before any hot-path setup so the
    // ordinary insert/upsert/update path is byte-identical.
    if txn.graph_mgmt.is_some() {
        return stage_graph_mgmt(ledger, txn, ns_registry, options).await;
    }

    let span = tracing::debug_span!("txn_stage",
        current_t = ledger.t(),
        txn_type = ?txn.txn_type,
        insert_count = txn.insert_templates.len(),
        delete_count = txn.delete_templates.len()
    );
    async move {
        tracing::info!("starting transaction staging");

        // 1. Check backpressure - reject early if novelty is at max
        if let Some(config) = options.index_config {
            if ledger.at_max_novelty(config) {
                tracing::warn!("novelty at max, rejecting transaction");
                return Err(TransactError::NoveltyAtMax);
            }
        }

        // Per-transaction baseline (10 fuel) covering parse, validation,
        // commit log write, and indexing overhead. Per-flake cost (1 micro-fuel)
        // is charged later against the staged flake set.
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel(TXN_BASELINE_MICRO_FUEL)?;
        }

        let new_t = ledger.t() + 1;
        tracing::debug!(new_t = new_t, "computed new transaction t");

        // Pure-DELETE fast path: no INSERT templates and not an Upsert. Skips
        // assertion generation and the assertion/retraction cancellation hashmap;
        // a sort-and-dedup pass over retractions is sufficient since all
        // retractions share `t` and `op=false`.
        let pure_delete = txn.insert_templates.is_empty() && txn.txn_type != TxnType::Upsert;

        // Project WHERE results down to only template-used vars before materialization.
        // For pure delete, only delete-template vars matter; otherwise both groups.
        let template_vars: Vec<VarId> = if pure_delete {
            collect_template_vars(&[txn.delete_templates.as_slice()])
        } else {
            collect_template_vars(&[
                txn.delete_templates.as_slice(),
                txn.insert_templates.as_slice(),
            ])
        };

        // Transaction ID for blank node skolemization — caller-supplied when
        // created-entity Sids must be reconstructible (Cypher write RETURN),
        // otherwise generated.
        let txn_id = txn
            .opts
            .skolem_txn_id
            .clone()
            .unwrap_or_else(generate_txn_id);

        // A write can state a list as a chain of the blank nodes it mints,
        // which a ledger of compact lists stores as the list it spells
        // (`crate::list_edits`); one of RDF lists stores it as written.
        let compact_lists = options.list_storage == ListStorage::Compact;
        // A `@list` in a delete names a compact list by its members; RDF
        // lists are deleted by their cells, which it does not name.
        if !compact_lists && txn.delete_templates.iter().any(|t| t.list_index.is_some()) {
            return Err(TransactError::Parse(
                "a @list in a delete names a list as a ledger of compact lists stores it; this \
                 ledger stores RDF lists, so delete a list's cells: match them in a where, or \
                 use a SPARQL DELETE WHERE collection"
                    .to_string(),
            ));
        }
        let mut list_edits = (compact_lists
            && crate::list_edits::ListEdits::writes_chain(&txn.insert_templates))
        .then(|| crate::list_edits::ListEdits::new(&txn_id));
        let pure_retract = pure_delete && list_edits.is_none();

        // Every graph the update writes, fixed or bound per solution, resolves
        // in this ledger through the one graph-position table: its own
        // address writes the default graph and registers nothing, and `L#<g>`
        // writes the graph `<g>`.
        let binary_store = ledger_binary_store(&ledger);
        let graph_names =
            HeadGraphNames::new(&ledger.snapshot.graph_registry, binary_store.as_deref());
        let write_table = |iri: &str| {
            write_graph(
                &TargetLedger::new(&ledger.snapshot.ledger_id, &graph_names),
                iri,
            )
        };
        resolve_write_graphs(&mut txn, &write_table, &mut ns_registry)?;

        // B2 (data writes): `#txn-meta` is never a write target (see
        // `refuse_txn_meta_write`). `txn.write_graphs` holds the fixed write
        // targets — a `GRAPH <iri>` block, a `WITH <iri>` default, a sync
        // target, a `CREATE GRAPH <iri>`; WHERE-side graph references live on
        // the where clause, so this refuses writes without touching reads.
        // `GRAPH ?g` targets are checked as the WHERE resolves them
        // (`route_var_graphs`).
        for iri in &txn.write_graphs {
            refuse_default_graph_name(iri)?;
            refuse_txn_meta_write(&ledger, iri)?;
        }

        // Graph Sid of each named graph written, by IRI.
        let mut graph_sids: HashMap<String, Sid> = txn
            .write_graphs
            .iter()
            .map(|iri| (iri.clone(), ns_registry.sid_for_iri(iri)))
            .collect();
        let mut reverse_graph = txn_reverse_graph(&ledger, &graph_sids);
        // Fixed write targets, which `GRAPH ?g` targets must not collide with
        // when assigned provisional graph ids mid-stream.
        let fixed_graph_iris: Vec<String> = txn.write_graphs.iter().cloned().collect();

        // Graph-sync target: resolve the g_id + graph Sid now, before the
        // generator takes `ns_registry` mutably. An unregistered target is a
        // first population — nothing to retract (`None` scan). Reserved
        // system graphs are refused the same way CLEAR refuses them. The
        // default graph is g_id 0, whose flakes carry no graph Sid.
        let sync_scan: Option<(GraphId, Option<Sid>)> = match &txn.sync_graph {
            Some(GraphSel::Default) => Some((0, None)),
            Some(GraphSel::Graph(iri)) => {
                // Guard the target by shape, independent of registration:
                // every entry point (builder, consensus applier, HTTP) meets
                // this check, so a malformed IRI can't be registered as a
                // graph and the ledger's own system-graph IRIs are refused
                // even on a ledger whose registry never seeded them.
                fluree_db_core::graph_registry::validate_absolute_graph_iri(iri)
                    .map_err(|msg| TransactError::Parse(format!("sync target: {msg}")))?;
                refuse_default_graph_name(iri)?;
                let ledger_id = ledger.snapshot.ledger_id.as_ref();
                if *iri == fluree_db_core::graph_registry::txn_meta_graph_iri(ledger_id)
                    || *iri == fluree_db_core::graph_registry::config_graph_iri(ledger_id)
                {
                    return Err(TransactError::ReservedGraphTarget {
                        graph_iri: iri.clone(),
                    });
                }
                match ledger.snapshot.graph_registry.assigned_graph_id(iri) {
                    Some(g_id) if g_id < FIRST_USER_GRAPH_ID => {
                        return Err(TransactError::ReservedGraphTarget {
                            graph_iri: iri.clone(),
                        });
                    }
                    Some(g_id) => Some((g_id, Some(ns_registry.sid_for_iri(iri)))),
                    None => None,
                }
            }
            None => None,
        };

        let list_txn_id = txn_id.clone();
        let mut generator = FlakeGenerator::new(new_t, &mut ns_registry, txn_id);
        generator.set_graph_table(&write_table);

        // Stream the WHERE result into a single accumulator per-batch,
        // projecting / materializing / hydrating in the same step. This keeps
        // peak memory bounded by one batch (plus the accumulator's survivor
        // set) rather than by the total WHERE cardinality.
        let mut acc = if pure_retract {
            FlakeAccumulator::pure_delete(64)
        } else {
            FlakeAccumulator::mixed(64)
        };
        // An operation that retracts and asserts tells its facts apart the
        // way storage does: a DELETE of a stored value and an INSERT of the
        // same value written with more detail than the index keeps are one
        // fact, and cancel rather than commit both at one `t`.
        if !pure_delete
            && (!txn.delete_templates.is_empty()
                || txn.sync_graph.is_some()
                || txn.txn_type == TxnType::Upsert)
        {
            acc = acc.with_identity(crate::current_facts::FactIdentity::new(&ledger));
        }

        let where_span = tracing::debug_span!(
            "where_exec",
            pattern_count = txn.where_patterns.len(),
            binding_rows = tracing::field::Empty,
            retraction_count = tracing::field::Empty,
            assertion_count = tracing::field::Empty,
        );
        let mut stream_stats = async {
            let stats = stream_where_into_accumulator(
                &ledger,
                &mut txn,
                &template_vars,
                &mut generator,
                pure_delete,
                &fixed_graph_iris,
                &mut reverse_graph,
                &mut acc,
                options.policy_ctx,
                options.live,
                list_edits.as_mut(),
                compact_lists,
            )
            .await?;
            let span = tracing::Span::current();
            span.record("binding_rows", stats.total_binding_rows);
            span.record("retraction_count", stats.retraction_count as u64);
            span.record("assertion_count", stats.assertion_count as u64);
            Ok::<_, TransactError>(stats)
        }
        .instrument(where_span)
        .await?;

        // Graphs a `GRAPH ?g` template resolved to join the fixed targets.
        let mut resolved_new_graph = false;
        for (iri, sid) in generator.written_graphs() {
            if !graph_sids.contains_key(iri) {
                txn.write_graphs.insert(iri.clone());
                graph_sids.insert(iri.clone(), sid.clone());
                resolved_new_graph = true;
            }
        }
        if resolved_new_graph {
            reverse_graph = txn_reverse_graph(&ledger, &graph_sids);
        }
        // Per SPARQL 1.1 Update §3.1.3: INSERT/DELETE templates are instantiated
        // once per WHERE solution, so a WHERE that matches zero solutions is a
        // no-op. The no-WHERE case (no patterns, no VALUES) is handled inside
        // `stream_where_into_accumulator`: the cursor's SingleEmpty variant emits
        // one empty-schema-empty batch, which generators interpret as a single
        // empty solution, firing all-literal templates exactly once. A present
        // WHERE that yields no rows therefore correctly inserts nothing — we do
        // NOT fall back to a synthetic empty solution here.

        // Upsert second wave: retract the current values of every slot the
        // payload names. `CurrentFacts` reads them from storage, so each
        // retraction is a stored fact with its `m` (language tag, list
        // position) intact.
        if txn.txn_type == TxnType::Upsert {
            tracing::debug!("generating upsert deletions");
            let upsert_retractions =
                generate_upsert_deletions(&ledger, &txn, new_t, &graph_sids, &mut generator)
                    .await?;
            tracing::debug!(
                upsert_retraction_count = upsert_retractions.len(),
                "upsert deletions generated"
            );
            acc.push_retractions(upsert_retractions);
        }
        // Every graph is resolved, and the upsert wave has read its slots:
        // release the table's borrow of the ledger.
        let mut lists = generator.take_lists();
        drop(generator);
        // A ledger of RDF lists stores each list as the cells it denotes.
        if !compact_lists {
            acc.push_assertions(
                std::mem::take(&mut lists)
                    .into_iter()
                    .flat_map(crate::lists::PendingList::into_chain),
            );
        }

        if let Some(edits) = list_edits.take() {
            let routing = &reverse_graph;
            let stored = edits.store(
                &ledger,
                |f| resolve_flake_graph_id(f, routing),
                new_t,
                lists,
            )?;
            acc.push_assertions(stored.assertions);
            lists = stored.lists;
        }

        if let Some(lists) = stream_stats.matched_lists.take() {
            acc.push_retractions(lists.resolve(new_t));
        }

        // Graph-sync wave: retract every current fact of the target graph
        // (see [`Txn::sync_graph`]). The accumulator nets retract+assert of
        // the same fact to nothing, so what survives `finalize()` is exactly
        // `current − payload` retractions plus `payload − current`
        // assertions — the delta.
        //
        // Policy model follows CLEAR (roadmap O4): the scan is not
        // view-policy filtered — sync is an authoritative whole-graph
        // replacement, and a view-filtered scan would leave rows the caller
        // cannot see in place, breaking "the graph now equals the payload".
        // Modify-policy is still enforced on the resulting flakes below.
        //
        // Scale note: like CLEAR/COPY/MOVE, this materializes the whole
        // graph's flakes at staging time; backpressure is the pre-check
        // above plus `NoveltyWouldExceed` sizing at commit (which sees only
        // the surviving delta). Chunked staging for whole-graph ops is the
        // known follow-up flagged on `whole_graph_facts`.
        if let Some((sync_g_id, sync_graph_sid)) = &sync_scan {
            // Every fact comes back attributed to the graph Sid, matching the
            // payload's assertions — both sides must agree on `flake.g` for
            // the accumulator's unchanged-fact cancellation to fire.
            let current = whole_graph_facts(
                &ledger,
                *sync_g_id,
                sync_graph_sid.as_ref(),
                options.tracker,
            )
            .await?;
            tracing::debug!(
                graph_id = sync_g_id,
                scanned = current.len(),
                "graph-sync retractions generated"
            );
            acc.push_retractions(current.into_iter().map(|f| f.retract(new_t)));
        }

        // The asserted lists, each compact or a chain (see `crate::lists`).
        // Decided once every retraction is in and before any cancels: list
        // members an upsert or sync restates are retracted here, so the list
        // stays compact and cancels to nothing.
        if !lists.is_empty() {
            let stored =
                crate::lists::store_lists(&ledger, lists, &list_txn_id, |fact| acc.retracts(fact))
                    .await?;
            acc.push_assertions(stored);
        }

        let retraction_count = stream_stats.retraction_count;
        let assertion_count = stream_stats.assertion_count;
        let total_inputs = acc.input_count();
        // Under a policy, the stored facts the write restates as they are
        // (retracted and asserted again, so they cancel) go to the modify
        // check below. Without one, cancellation keeps nothing.
        let restricted = options.policy_ctx.is_some_and(|p| !p.wrapper().is_root());
        let mut restated: Vec<(Flake, Flake)> = Vec::new();
        let mut flakes = if pure_retract {
            let _span =
                tracing::debug_span!("dedup_retractions", retraction_count = retraction_count)
                    .entered();
            let f = acc.finalize();
            if f.len() as u64 != total_inputs {
                tracing::debug!(
                    before = total_inputs,
                    after = f.len(),
                    cancelled = total_inputs - f.len() as u64,
                    "duplicate retractions collapsed"
                );
            }
            f
        } else {
            let _span = tracing::debug_span!(
                "cancellation",
                retraction_count = retraction_count,
                assertion_count = assertion_count,
            )
            .entered();
            let f = if restricted {
                let (f, pairs) = acc.finalize_with_restated();
                restated = pairs;
                f
            } else {
                acc.finalize()
            };
            if f.len() as u64 != total_inputs {
                tracing::debug!(
                    before = total_inputs,
                    after = f.len(),
                    cancelled = total_inputs - f.len() as u64,
                    "cancellation applied"
                );
            }
            f
        };

        // LPG relationship lifecycle: deleting an edge deletes its
        // relationships (see `cascade_attachment_retracts`).
        let lpg_edge_lifecycle = txn.opts.lpg_edge_lifecycle.unwrap_or(false);
        let cascade = cascade_attachment_retracts(
            &flakes,
            &ledger,
            &reverse_graph,
            new_t,
            lpg_edge_lifecycle,
            &stream_stats.relationship_edges,
        )
        .await?;
        if !cascade.is_empty() {
            // Dedup cascade retracts against retracts already in
            // `flakes` (e.g. a same-txn by-id annotation retract that
            // targets the same bundle the cascade is producing) and
            // against itself.
            //
            // `Flake`'s `Eq`/`Hash` ignore `g` (and `t`/`op`), so a
            // plain `HashSet<Flake>` would collapse two retracts
            // targeting the same `(s, p, o, dt, m)` in different
            // named graphs — losing one of them and leaving the
            // other graph's annotation bundle live. Key explicitly
            // on the graph-bearing flake identity tuple instead.
            //
            // Seed from existing retracts ONLY (not asserts):
            // otherwise an in-set assertion of the same fact would
            // suppress a legitimate cascade retract via the
            // `Eq`-ignores-`op` collapse. The reserved-predicate
            // firewall makes this currently impossible for
            // `f:reifies*`, but the gate stays correct either way.
            type CascadeKey = (
                Option<Sid>,
                Sid,
                Sid,
                FlakeValue,
                Sid,
                Option<fluree_db_core::FlakeMeta>,
            );
            let key_of = |f: &Flake| -> CascadeKey {
                (
                    f.g.clone(),
                    f.s.clone(),
                    f.p.clone(),
                    f.o.clone(),
                    f.dt.clone(),
                    f.m.clone(),
                )
            };
            let cascade_in = cascade.len();
            let mut seen: HashSet<CascadeKey> =
                HashSet::with_capacity(flakes.len() / 2 + cascade_in);
            for f in flakes.iter().filter(|f| !f.op) {
                seen.insert(key_of(f));
            }
            let mut deduped: Vec<Flake> = Vec::with_capacity(cascade_in);
            for f in cascade {
                debug_assert!(!f.op, "cascade output must be pure-retract");
                if seen.insert(key_of(&f)) {
                    deduped.push(f);
                }
            }
            let dropped = cascade_in - deduped.len();
            if dropped > 0 {
                tracing::debug!(
                    cascade_in,
                    cascade_out = deduped.len(),
                    duplicates_dropped = dropped,
                    "deduped overlapping cascade retracts"
                );
            }
            if !deduped.is_empty() {
                tracing::debug!(
                    cascade_count = deduped.len(),
                    "cascading f:reifies* retracts for retracted base edges"
                );
                flakes.extend(deduped);
            }
        }

        // Over an earlier release's index this commit is staged by value: its
        // retraction of a big integer stands for every subtype of the value
        // at that slot. That index holds a value's subtypes as one fact, but
        // novelty keeps a value the index doesn't hold under each subtype, so
        // the others' retractions are staged here, as that release staged
        // them, for policy and the staged view to see.
        if crate::current_facts::num_big_typing(&ledger) == fluree_db_core::NumBigTyping::ByValue {
            let extras =
                crate::current_facts::by_value_retractions(&ledger, &flakes, new_t).await?;
            flakes.extend(extras);
        }

        // A nested list a delete takes values from keeps its other lists: the
        // leaf after each run of deleted leaves is restated in its new shape.
        // The repair changes no value, only the shape of a leaf the delete
        // moved, so modify policy does not judge it: whether a permitted
        // delete commits must not depend on a value the identity can't see.
        let repairs = crate::lists::repair_trees(&ledger, &flakes, new_t).await?;

        // Charge 1 micro-fuel per staged flake. Matches query-side scan fuel,
        // which also charges per flake without filtering schema flakes.
        // Fuel exhaustion returns an error so transactions exceeding fuel
        // limits fail before policy enforcement runs.
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel((flakes.len() + repairs.len()) as u64)?;
        }

        // Enforce modify policies (if policy context provided and not root).
        //
        // Modify policy judges every delete the transaction asked for,
        // including DELETE intents that named no stored fact and stage
        // nothing: a delete the identity may not perform is refused the same
        // way whether or not its target is stored. Likewise a stored value
        // the write restates as it is, which stages nothing, is judged on
        // both sides when the identity cannot view it, so whether restating
        // a value it cannot see succeeds does not depend on what is stored.
        if let Some(policy) = options.policy_ctx {
            if !policy.wrapper().is_root() {
                let hidden =
                    hidden_restatements(&ledger, policy, restated, &reverse_graph, options.tracker)
                        .await?;
                let all: std::borrow::Cow<'_, [Flake]> =
                    if stream_stats.unmatched_intents.is_empty() && hidden.is_empty() {
                        std::borrow::Cow::Borrowed(&flakes)
                    } else {
                        let mut all = flakes.clone();
                        all.extend(stream_stats.unmatched_intents.iter().cloned());
                        all.extend(hidden);
                        std::borrow::Cow::Owned(all)
                    };
                let policy_span = tracing::debug_span!("policy_enforce");
                async {
                    enforce_modify_policies(
                        &all,
                        policy,
                        &ledger,
                        options.tracker,
                        &reverse_graph,
                        ns_registry.table(),
                    )
                    .await
                }
                .instrument(policy_span)
                .await?;
            }
        }
        flakes.extend(repairs);

        let total_flakes = flakes.len();
        let assertions = flakes.iter().filter(|f| f.op).count();
        let retractions = total_flakes - assertions;

        tracing::info!(
            flake_count = total_flakes,
            assertions = assertions,
            retractions = retractions,
            "transaction staging completed"
        );

        let mut graph_delta = ledger_graph_delta(&ledger, &txn.write_graphs);
        // A new graph that only a DELETE names is not registered when no
        // staged fact lands in it, so a delete of facts the graph cannot hold
        // commits nothing, as it does in the default graph. A dropped graph is
        // no more there, and a delete does not bring it back. A graph an
        // INSERT template names stays registered even when the WHERE matched
        // nothing; CREATE GRAPH and a sync target register one on purpose.
        if !txn.delete_templates.is_empty() && txn.sync_graph.is_none() {
            let registry = &ledger.snapshot.graph_registry;
            let landed: HashSet<&Sid> = flakes.iter().filter_map(|f| f.g.as_ref()).collect();
            let inserted: HashSet<&str> = txn
                .insert_templates
                .iter()
                .filter_map(|t| match &t.graph {
                    TemplateGraph::Iri(iri) => Some(iri.as_ref()),
                    TemplateGraph::Default | TemplateGraph::Var(_) => None,
                })
                .collect();
            graph_delta.retain(|_, iri| {
                registry
                    .assigned_graph_id(iri)
                    .is_some_and(|g_id| !registry.is_dropped(g_id))
                    || inserted.contains(iri.as_str())
                    || graph_sids
                        .get(iri.as_str())
                        .is_some_and(|sid| landed.contains(sid))
            });
        }
        Ok((
            StagedLedger::new(ledger, flakes, &reverse_graph)?,
            ns_registry,
            graph_delta,
        ))
    }
    .instrument(span)
    .await
}

/// Refuse a write that targets `#txn-meta`.
///
/// `#txn-meta` (g_id 1) holds commit provenance, and `resolve_commit_prefix`
/// / `commit_to_t` resolve a user-typed commit prefix by scanning exactly
/// those indexed `fluree:commit:sha256:<hex>` subjects. They trust what they
/// find, so a forged record sharing a real commit's prefix permanently
/// shadows that commit for `fluree show`, `--at`, `@commit:`, `history` and
/// `branch create --at` — reachable with ordinary write access and persistent
/// through indexing.
///
/// Checked by IRI shape *and* by what the IRI actually routes to: the shape
/// check refuses the ledger's own system-graph IRI even on a ledger whose
/// registry never seeded it, and the registry check refuses any other
/// spelling that resolves to g_id 1.
///
/// `#config` (g_id 2) is DELIBERATELY not covered here.
/// `docs/ledger-config/README.md` and `docs/ledger-config/writing-config.md`
/// document maintaining ledger configuration through an ordinary transaction,
/// so refusing config writes at this site would contradict shipped
/// documentation. The asymmetry is intentional — it is not an oversight to
/// tidy up. Graph management (CLEAR/DROP/COPY/MOVE/ADD) and graph sync refuse
/// BOTH reserved graphs; those paths have their own guards
/// (`stage_graph_mgmt`; `sync_scan` in [`stage_with_graph_delta`]) because
/// they destroy or re-home a whole graph rather than adding facts to one.
fn refuse_txn_meta_write(ledger: &LedgerState, iri: &str) -> Result<()> {
    let ledger_id = ledger.snapshot.ledger_id.as_ref();
    let routes_to_txn_meta = ledger
        .snapshot
        .graph_registry
        .assigned_graph_id(iri)
        .is_some_and(|g_id| g_id == TXN_META_GRAPH_ID);
    if iri == fluree_db_core::graph_registry::txn_meta_graph_iri(ledger_id) || routes_to_txn_meta {
        return Err(TransactError::ReservedGraphTarget {
            graph_iri: iri.to_string(),
        });
    }
    Ok(())
}

/// Refuse `urn:default` as a named graph a write targets: it names the default
/// graph (see [`TransactError::DefaultGraphNameAsGraph`]).
pub(crate) fn refuse_default_graph_name(iri: &str) -> Result<()> {
    if iri == fluree_db_core::DEFAULT_GRAPH_IRI {
        return Err(TransactError::DefaultGraphNameAsGraph);
    }
    Ok(())
}

/// The refusal of `graph`, the system graph IRI of another ledger, or of
/// another branch, that a write names: [`TransactError::OtherLedgersConfigGraph`]
/// or [`TransactError::OtherLedgersTxnMetaGraph`].
pub(crate) fn other_ledgers_system_graph(
    ledger_id: &fluree_db_core::LedgerId,
    graph: &str,
) -> TransactError {
    use fluree_db_core::graph_registry::{config_graph_ledger, txn_meta_graph_ledger};
    match config_graph_ledger(graph) {
        Some(named) => TransactError::OtherLedgersConfigGraph {
            graph_iri: graph.to_string(),
            named: named.to_string(),
            own: fluree_db_core::graph_registry::config_graph_iri(ledger_id),
        },
        None => TransactError::OtherLedgersTxnMetaGraph {
            graph_iri: graph.to_string(),
            named: txn_meta_graph_ledger(graph)
                .map_or_else(|| graph.to_string(), |named| named.to_string()),
        },
    }
}

/// The ledger's binary index store, when it has one. Its graph dictionary can
/// hold an entry the snapshot's registry has not caught up with, so graph
/// names are read through both ([`HeadGraphNames`]), as on the query path.
fn ledger_binary_store(ledger: &LedgerState) -> Option<Arc<BinaryIndexStore>> {
    ledger
        .binary_store
        .as_ref()
        .and_then(|te| Arc::clone(&te.0).downcast::<BinaryIndexStore>().ok())
}

/// Where a write to the graph IRI `iri` goes in the ledger `target` reads.
/// This is the one table every write position shares
/// ([`TargetLedger::graph_position`]): a template's `GRAPH <iri>`, a data
/// quad, a TriG block, `WITH`, a JSON-LD `@graph` or top-level `graph`,
/// `CREATE GRAPH`, a sync target, and each `GRAPH ?g` binding. The ledger's
/// own address writes its default graph, `L#<g>` the graph `<g>`, and any other
/// IRI the graph of that IRI, which the commit registers when it is new.
/// `urn:default` names no graph a write can name ([`refuse_default_graph_name`]);
/// `WITH <urn:default>` and a JSON-LD top-level `"graph": "urn:default"` write
/// the default graph, since lowering never makes them a template's graph.
fn write_graph(target: &TargetLedger<'_>, iri: &str) -> Result<WriteGraph> {
    refuse_default_graph_name(iri)?;
    match target.graph_position(iri) {
        GraphPosition::Default => Ok(WriteGraph::Default),
        GraphPosition::Registered { iri, .. } | GraphPosition::New(iri) => {
            Ok(WriteGraph::Named(iri.into()))
        }
        GraphPosition::OtherLedgersSystemGraph(graph) => {
            Err(other_ledgers_system_graph(target.id(), &graph))
        }
        GraphPosition::NotAGraph => Err(TransactError::Parse(format!(
            "<{iri}> names no graph a write can go to: an address of this ledger ('{}') \
             names its default graph, or one of its graphs through '#', and carries no time",
            target.id()
        ))),
    }
}

/// Resolve the graphs a transaction writes by name, through `table`
/// ([`write_graph`]): template graphs, [`Txn::write_graphs`] (`CREATE GRAPH`
/// among them) and a sync target. `GRAPH ?g` templates resolve each binding
/// through the same table as the WHERE streams (see
/// [`FlakeGenerator::set_graph_table`]).
///
/// An annotated edge's reifier anchor, `(reifier, f:reifiesGraph, <iri>)`,
/// names its scope's graph as written ([`GraphScope::emit`]). It follows the
/// edge to the graph the table reads the scope as: dropped when that is the
/// default graph (a default-graph bundle has no anchor), and naming `<g>`
/// when the scope was written `L#<g>`.
///
/// [`GraphScope::emit`]: crate::ir::GraphScope::emit
fn resolve_write_graphs(
    txn: &mut Txn,
    table: &(dyn Fn(&str) -> Result<WriteGraph> + Sync),
    ns: &mut NamespaceRegistry,
) -> Result<()> {
    let mut resolved: HashMap<Arc<str>, WriteGraph> = HashMap::new();
    let mut resolve = |iri: &str| -> Result<WriteGraph> {
        if let Some(graph) = resolved.get(iri) {
            return Ok(graph.clone());
        }
        let graph = table(iri)?;
        resolved.insert(iri.into(), graph.clone());
        Ok(graph)
    };
    for templates in [&mut txn.insert_templates, &mut txn.delete_templates] {
        let mut kept = Vec::with_capacity(templates.len());
        for mut template in templates.drain(..) {
            if let TemplateGraph::Iri(written) = &template.graph {
                let written = Arc::clone(written);
                let anchor = matches!(&template.predicate, TemplateTerm::Sid(p) if fluree_db_core::is_reifies_graph(p))
                    && matches!(&template.object, TemplateTerm::Sid(o) if ns.lookup_sid_for_iri(&written).as_ref() == Some(o));
                match resolve(&written)? {
                    WriteGraph::Default => {
                        if anchor {
                            continue;
                        }
                        template.graph = TemplateGraph::Default;
                    }
                    WriteGraph::Named(graph) => {
                        if anchor && *graph != *written {
                            template.object = TemplateTerm::Sid(ns.sid_for_iri(&graph));
                        }
                        template.graph = TemplateGraph::Iri(graph);
                    }
                }
            }
            kept.push(template);
        }
        *templates = kept;
    }
    for iri in std::mem::take(&mut txn.write_graphs) {
        if let WriteGraph::Named(graph) = resolve(&iri)? {
            txn.write_graphs.insert(graph.to_string());
        }
    }
    if let Some(GraphSel::Graph(iri)) = &txn.sync_graph {
        let graph = resolve(iri)?;
        txn.sync_graph = Some(match graph {
            WriteGraph::Default => GraphSel::Default,
            WriteGraph::Named(iri) => GraphSel::Graph(iri.to_string()),
        });
    }
    Ok(())
}

/// Ledger graph id → IRI for the named graphs `iris`. Unregistered graphs get
/// `GraphRegistry::provisional_ids()`, the id the commit's `apply_delta` will
/// assign.
fn ledger_graph_delta<'a>(
    ledger: &LedgerState,
    iris: impl IntoIterator<Item = &'a String>,
) -> rustc_hash::FxHashMap<fluree_db_core::GraphId, String> {
    let iris: Vec<String> = iris.into_iter().cloned().collect();
    let ids = ledger.snapshot.graph_registry.provisional_ids(&iris);
    iris.into_iter()
        .filter_map(|iri| Some((*ids.get(iri.as_str())?, iri)))
        .collect()
}

/// Graph Sid → ledger graph id for the named graphs in `graph_sids`, numbered
/// as in [`ledger_graph_delta`].
fn txn_reverse_graph(
    ledger: &LedgerState,
    graph_sids: &HashMap<String, Sid>,
) -> HashMap<Sid, GraphId> {
    ledger_graph_delta(ledger, graph_sids.keys())
        .into_iter()
        .filter_map(|(g_id, iri)| Some((graph_sids.get(&iri)?.clone(), g_id)))
        .collect()
}

/// Route graphs first reached through a `GRAPH ?g` template during the WHERE
/// stream, so retraction hydration can resolve them, and refuse `#txn-meta`.
///
/// Ids given to new graphs here are provisional for the stream only: the
/// final routing is rebuilt from the full delta once the stream ends, because
/// `provisional_ids` numbers new graphs in sorted-IRI order and a later batch
/// can introduce one that sorts first. New graphs hold no data yet, so the
/// interim ids never select existing rows.
fn route_var_graphs(
    ledger: &LedgerState,
    written_graphs: &HashMap<String, Sid>,
    fixed_graph_iris: &[String],
    reverse_graph: &mut HashMap<Sid, GraphId>,
) -> Result<()> {
    if written_graphs
        .values()
        .all(|sid| reverse_graph.contains_key(sid))
    {
        return Ok(());
    }
    let all_iris: Vec<String> = fixed_graph_iris
        .iter()
        .cloned()
        .chain(written_graphs.keys().cloned())
        .collect();
    let provisional = ledger.snapshot.graph_registry.provisional_ids(&all_iris);
    for (iri, sid) in written_graphs {
        if reverse_graph.contains_key(sid) {
            continue;
        }
        refuse_default_graph_name(iri)?;
        refuse_txn_meta_write(ledger, iri)?;
        let g_id = provisional.get(iri.as_str()).copied().ok_or_else(|| {
            TransactError::FlakeGeneration(format!("no provisional graph id for <{iri}>"))
        })?;
        reverse_graph.insert(sid.clone(), g_id);
    }
    Ok(())
}

/// A fact as a graph-transfer destination tells it apart, ignoring the graph
/// it was read from, transaction time and assertion flag: subject, predicate
/// and the object's identity in the destination ([`FactIdentity`]). A fact
/// the source and destination share, whatever term each holds it under, is
/// left in place, so the destination's retraction and the source's
/// assertion never land at one `t`, which a commit may not hold.
type FlakeContent = (Sid, Sid, FactTerm);

/// Default for [`whole_graph_scan_limit`]: ~2 GB peak at the accumulator's
/// two-copies-per-fact profile. Any graph that worked before the limit
/// existed still works — whole-graph verbs errored outright on
/// index-resident graphs, and novelty-resident graphs are already bounded
/// well below this by `reindex_max_bytes`.
const DEFAULT_MAX_GRAPH_SCAN_FLAKES: usize = 10_000_000;

/// Memory backstop for whole-graph scans (graph sync, CLEAR, DROP, COPY,
/// MOVE): staging materializes the target graph's currently-asserted
/// flakes, so peak memory scales with the graph, not the delta — an
/// identical resync of a huge graph is the worst case, and no other guard
/// sees it (`NoveltyWouldExceed` measures only the surviving delta, after
/// materialization). `FLUREE_MAX_GRAPH_SCAN_FLAKES` overrides; `0`
/// disables. Read per call — once per graph-management op, never per
/// flake — so tests and embedders can change it at runtime.
fn whole_graph_scan_limit() -> Option<usize> {
    match std::env::var("FLUREE_MAX_GRAPH_SCAN_FLAKES") {
        Ok(v) => match v.trim().parse::<usize>() {
            Ok(0) => None,
            Ok(n) => Some(n),
            Err(_) => Some(DEFAULT_MAX_GRAPH_SCAN_FLAKES),
        },
        Err(_) => Some(DEFAULT_MAX_GRAPH_SCAN_FLAKES),
    }
}

/// Every current fact of graph `g_id`, attributed to `g_sid`, under the
/// [`whole_graph_scan_limit`] backstop. The graph-management verbs
/// (CLEAR/DROP/COPY/MOVE/ADD) and graph sync read through this.
///
/// O4 (by design): this scan is NOT view-policy filtered — unlike the
/// DELETE-WHERE path, which reads through a `QueryPolicyEnforcer`. So the set a
/// graph-management op (CLEAR/DROP/COPY/MOVE/ADD) acts on is the *modifiable*
/// set, not *viewable ∩ modifiable*. That is deliberate: `CLEAR`/`DROP` are
/// unconditional whole-graph operations per SPARQL 1.1 Update §3.2 (view-
/// filtering them would leave a "cleared" graph non-empty). Modify-policy is
/// still enforced on the resulting flakes (see `stage_graph_mgmt`), so this is
/// not a privilege escalation; it only means that under `default_allow` + a
/// view restriction, a `CLEAR` can retract flakes an equivalent DELETE-WHERE
/// (which only sees viewable rows) would not.
///
/// Scale note: a whole-graph operation (`CLEAR ALL`, a large COPY/MOVE)
/// materializes every scanned flake into a `Vec` and re-stages it, and
/// backpressure (`at_max_novelty`) is only checked at commit entry — so one
/// graph-management op can roughly double novelty in a single commit. That is
/// exactly the op class most likely to touch the whole store; chunked staging
/// for whole-graph ops is a known follow-up if this cliff is hit in practice.
async fn whole_graph_facts(
    ledger: &LedgerState,
    g_id: GraphId,
    g_sid: Option<&Sid>,
    tracker: Option<&Tracker>,
) -> Result<Vec<StoredFact>> {
    let mut facts = CurrentFacts::new(ledger)
        .whole_graph(g_id, g_sid, whole_graph_scan_limit(), tracker)
        .await?;
    // A legacy attachment bundle is inert: its link reads and moves as a link.
    facts.retain(|f| !fluree_db_core::is_reserved_reifies_predicate(&f.flake().p));
    Ok(facts)
}

/// Resolve the ledger `GraphId` and graph `Sid` for a named graph IRI, if it
/// exists in the ledger: registered, and not dropped since it was last
/// written. Returns `None` for a graph that does not exist, which holds no
/// flakes.
fn resolve_named_graph(
    ledger: &LedgerState,
    ns_registry: &mut NamespaceRegistry,
    iri: &str,
) -> Option<(GraphId, Sid)> {
    let registry = &ledger.snapshot.graph_registry;
    registry
        .assigned_graph_id(iri)
        .filter(|g_id| !registry.is_dropped(*g_id))
        .map(|g_id| (g_id, ns_registry.sid_for_iri(iri)))
}

/// The graphs `op` drops on `ledger` (DROP's targets, MOVE's source),
/// resolved as staging resolves them, for a caller that reads their class
/// tables before taking the write lock
/// ([`fluree_db_core::LedgerSnapshot::read_class_tables`]). Staging resolves
/// them again and decides; a graph it refuses to drop is only read early.
pub fn graphs_dropped_by(ledger: &LedgerState, op: &GraphMgmtOp) -> Vec<GraphId> {
    let binary_store = ledger_binary_store(ledger);
    let graph_names = HeadGraphNames::new(&ledger.snapshot.graph_registry, binary_store.as_deref());
    let this_ledger = TargetLedger::new(&ledger.snapshot.ledger_id, &graph_names);
    let registry = &ledger.snapshot.graph_registry;
    let named = |iri: &str| {
        let iri = this_ledger
            .graph_management_iri(iri)
            .unwrap_or_else(|| iri.to_string());
        registry
            .assigned_graph_id(&iri)
            .filter(|g_id| *g_id >= FIRST_USER_GRAPH_ID && !registry.is_dropped(*g_id))
    };
    match op {
        GraphMgmtOp::Drop { target, .. } => match target {
            GraphTarget::Default => vec![0],
            GraphTarget::Graph(iri) => named(iri).into_iter().collect(),
            GraphTarget::Named | GraphTarget::All => {
                let user = registry
                    .iter_entries()
                    .map(|(g_id, _)| g_id)
                    .filter(|g_id| *g_id >= FIRST_USER_GRAPH_ID && !registry.is_dropped(*g_id));
                matches!(target, GraphTarget::All)
                    .then_some(0)
                    .into_iter()
                    .chain(user)
                    .collect()
            }
        },
        GraphMgmtOp::Transfer {
            from,
            to,
            drop_src: true,
            ..
        } if from != to => match from {
            GraphSel::Default => vec![0],
            GraphSel::Graph(iri) => named(iri).into_iter().collect(),
        },
        _ => Vec::new(),
    }
}

/// The refusal a policed (non-root) identity gets for an operation that
/// drops a graph: the drop takes facts and history the identity's policy may
/// not let it see, let alone modify. It leads with the standard modify
/// refusal, which clients match on. `verb` names what drops: `DROP`, `MOVE`,
/// or a pushed commit.
pub fn drop_needs_unrestricted_identity(verb: &str) -> TransactError {
    TransactError::PolicyViolation(fluree_db_policy::PolicyError::modify_denied(format!(
        "Policy enforcement prevents modification. {verb} drops a graph with its history, \
         which only an identity without a restricting policy may do; CLEAR retracts what a \
         graph holds, under policy"
    )))
}

/// Execute a SPARQL graph-management operation (CLEAR/DROP/COPY/MOVE/ADD).
///
/// Produces retraction and/or re-homed assertion flakes by scanning whole
/// graphs at staging time, then runs them through the same policy enforcement
/// and [`StagedLedger`] construction as any other transaction. CLEAR/DROP
/// retract every flake in the target graph(s); COPY/MOVE/ADD scan the source
/// and re-assert its facts into the destination (re-homing by rewriting only
/// the flake's `g`), clearing the destination first for COPY/MOVE and the
/// source afterward for MOVE. Because whole flakes are copied verbatim,
/// datatypes, language tags, and list-index metadata are preserved exactly.
async fn stage_graph_mgmt(
    ledger: LedgerState,
    mut txn: Txn,
    mut ns_registry: NamespaceRegistry,
    options: StageOptions<'_>,
) -> Result<(
    StagedLedger,
    NamespaceRegistry,
    rustc_hash::FxHashMap<fluree_db_core::GraphId, String>,
)> {
    // A graph named through this ledger's address reads as it does in every
    // other update position (`TargetLedger::graph_management_iri`): `L#<g>`
    // is the graph `<g>`, and the address with a reserved keyword is that
    // reserved graph, which the guards below refuse. Any other IRI, the
    // address itself included, keeps registry semantics.
    {
        let binary_store = ledger_binary_store(&ledger);
        let graph_names =
            HeadGraphNames::new(&ledger.snapshot.graph_registry, binary_store.as_deref());
        let this_ledger = TargetLedger::new(&ledger.snapshot.ledger_id, &graph_names);
        let registry_iri = |iri: &mut String| {
            if let Some(named) = this_ledger.graph_management_iri(iri) {
                *iri = named;
            }
        };
        match &mut txn.graph_mgmt {
            Some(
                GraphMgmtOp::Clear(GraphTarget::Graph(iri))
                | GraphMgmtOp::Drop {
                    target: GraphTarget::Graph(iri),
                    ..
                },
            ) => registry_iri(iri),
            Some(GraphMgmtOp::Transfer { from, to, .. }) => {
                for sel in [from, to] {
                    if let GraphSel::Graph(iri) = sel {
                        registry_iri(iri);
                    }
                }
            }
            _ => {}
        }
        txn.write_graphs = std::mem::take(&mut txn.write_graphs)
            .into_iter()
            .map(|mut iri| {
                registry_iri(&mut iri);
                iri
            })
            .collect();
    }
    let op = txn
        .graph_mgmt
        .as_ref()
        .expect("stage_graph_mgmt called without a graph_mgmt directive");
    let span = tracing::debug_span!("txn_stage_graph_mgmt", ?op);
    async move {
        // Backpressure + per-transaction baseline fuel, mirroring `stage`.
        if let Some(config) = options.index_config {
            if ledger.at_max_novelty(config) {
                return Err(TransactError::NoveltyAtMax);
            }
        }
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel(TXN_BASELINE_MICRO_FUEL)?;
        }

        // These verbs reach the default graph as DEFAULT; `urn:default` as a
        // named-graph operand is refused rather than read or created.
        match op {
            GraphMgmtOp::Clear(GraphTarget::Graph(iri))
            | GraphMgmtOp::Drop {
                target: GraphTarget::Graph(iri),
                ..
            } => refuse_default_graph_name(iri)?,
            GraphMgmtOp::Clear(_) | GraphMgmtOp::Drop { .. } => {}
            GraphMgmtOp::Transfer { from, to, .. } => {
                for sel in [from, to] {
                    if let GraphSel::Graph(iri) = sel {
                        refuse_default_graph_name(iri)?;
                    }
                }
            }
        }

        let new_t = ledger.t() + 1;
        let mut flakes: Vec<Flake> = Vec::new();
        // Ledger g_id -> graph Sid, for every named graph our flakes touch;
        // becomes the reverse routing map for novelty application / policy.
        let mut graph_sids: HashMap<GraphId, Sid> = HashMap::new();
        // Under a non-root policy, a re-homed fact the destination already
        // holds stages nothing but is judged as a restatement, as in `stage`
        // (`hidden_restatements`): (the stored fact's retraction, the assertion).
        let policed = options.policy_ctx.is_some_and(|p| !p.wrapper().is_root());
        let mut restated: Vec<(Flake, Flake)> = Vec::new();
        // The graphs the operation drops (DROP, and MOVE's source): recorded
        // on the commit, which retracts nothing of them.
        let mut drops: Vec<GraphId> = Vec::new();

        match op {
            GraphMgmtOp::Clear(target) => {
                // Resolve the target to a set of (g_id, Option<graph Sid>) —
                // `None` Sid = the default graph (g_id 0).
                //
                // N3 (documented footgun): CLEAR/DROP DEFAULT and CLEAR/DROP ALL
                // retract the WHOLE default graph, including schema flakes
                // (rdfs:Class, rdfs:subClassOf, …). That is spec-correct — CLEAR
                // is an unconditional whole-graph retraction — so a one-line
                // `CLEAR ALL` strips the ontology. Under a modify policy the
                // schema's retraction is judged like any other flake's.
                // `COPY/MOVE <g> TO DEFAULT` reach the same wholesale
                // default-graph retraction through their `clear_dest` pass.
                let mut targets: Vec<(GraphId, Option<Sid>)> = Vec::new();
                match target {
                    GraphTarget::Default => targets.push((0, None)),
                    GraphTarget::Graph(iri) => {
                        if let Some((g_id, sid)) =
                            resolve_named_graph(&ledger, &mut ns_registry, iri)
                        {
                            // B2: reserved system graphs (config = g_id 2,
                            // txn-meta = g_id 1) are Fluree-internal and never a
                            // valid CLEAR/DROP target. Reject by IRI here, the way
                            // the `Named | All` arm below filters them out by g_id.
                            if g_id < FIRST_USER_GRAPH_ID {
                                return Err(TransactError::ReservedGraphTarget {
                                    graph_iri: iri.clone(),
                                });
                            }
                            targets.push((g_id, Some(sid)));
                        }
                        // Nonexistent named graph: nothing to clear (a no-op).
                    }
                    GraphTarget::Named | GraphTarget::All => {
                        if matches!(target, GraphTarget::All) {
                            targets.push((0, None));
                        }
                        // Every *user* named graph (g_id >= 3); the reserved
                        // txn-meta (1) and config (2) graphs are Fluree-internal
                        // and never part of the W3C dataset.
                        let user_graphs: Vec<(GraphId, String)> = ledger
                            .snapshot
                            .graph_registry
                            .iter_visible_entries(ledger.t())
                            .filter(|(g_id, _)| *g_id >= FIRST_USER_GRAPH_ID)
                            .map(|(g_id, iri)| (g_id, iri.to_string()))
                            .collect();
                        for (g_id, iri) in user_graphs {
                            let sid = ns_registry.sid_for_iri(&iri);
                            targets.push((g_id, Some(sid)));
                        }
                    }
                }

                for (g_id, sid) in targets {
                    if let Some(sid) = &sid {
                        graph_sids.insert(g_id, sid.clone());
                    }
                    let current =
                        whole_graph_facts(&ledger, g_id, sid.as_ref(), options.tracker).await?;
                    flakes.extend(current.into_iter().map(|f| f.retract(new_t).into_flake()));
                }
            }

            GraphMgmtOp::Drop { target, silent } => {
                if policed {
                    return Err(drop_needs_unrestricted_identity("DROP"));
                }
                match target {
                    GraphTarget::Default => drops.push(0),
                    GraphTarget::Graph(iri) => {
                        match resolve_named_graph(&ledger, &mut ns_registry, iri) {
                            // B2: the reserved system graphs are never dropped.
                            Some((g_id, _)) if g_id < FIRST_USER_GRAPH_ID => {
                                return Err(TransactError::ReservedGraphTarget {
                                    graph_iri: iri.clone(),
                                });
                            }
                            Some((g_id, _)) => drops.push(g_id),
                            None if *silent => {}
                            None => {
                                return Err(TransactError::GraphNotFound {
                                    graph_iri: iri.clone(),
                                });
                            }
                        }
                    }
                    GraphTarget::Named | GraphTarget::All => {
                        if matches!(target, GraphTarget::All) {
                            drops.push(0);
                        }
                        let registry = &ledger.snapshot.graph_registry;
                        drops.extend(registry.iter_entries().map(|(g_id, _)| g_id).filter(
                            |g_id| *g_id >= FIRST_USER_GRAPH_ID && !registry.is_dropped(*g_id),
                        ));
                    }
                }
            }

            GraphMgmtOp::Transfer {
                from,
                to,
                clear_dest,
                drop_src,
                silent,
            } => {
                // B2: a reserved system graph is refused even when `from ==
                // to` — the same-graph no-op below must not read as accepting
                // `#config`/`#txn-meta` as a transfer target. (SILENT
                // deliberately does not suppress the reserved-graph guards,
                // here or below: safety over silence — the reserved graphs are
                // Fluree-internal, not part of the W3C dataset a SILENT verb
                // is scoped to.)
                if from == to {
                    if let GraphSel::Graph(iri) = from {
                        if matches!(
                            resolve_named_graph(&ledger, &mut ns_registry, iri),
                            Some((g_id, _)) if g_id < FIRST_USER_GRAPH_ID
                        ) {
                            return Err(TransactError::ReservedGraphTarget {
                                graph_iri: iri.clone(),
                            });
                        }
                    }
                }
                // `from == to` is a spec no-op for ADD/COPY/MOVE.
                if from != to {
                    if *drop_src && policed {
                        return Err(drop_needs_unrestricted_identity("MOVE"));
                    }
                    // Resolve the source (existing only) and destination.
                    let (src_g_id, src_sid): (Option<GraphId>, Option<Sid>) = match from {
                        GraphSel::Default => (Some(0), None),
                        GraphSel::Graph(iri) => {
                            match resolve_named_graph(&ledger, &mut ns_registry, iri) {
                                // B2: reserved system graphs are never a valid
                                // COPY/MOVE/ADD source.
                                Some((g_id, _)) if g_id < FIRST_USER_GRAPH_ID => {
                                    return Err(TransactError::ReservedGraphTarget {
                                        graph_iri: iri.clone(),
                                    });
                                }
                                Some((g_id, sid)) => (Some(g_id), Some(sid)),
                                // O3: a never-registered (typo'd) source IRI
                                // resolves to `None` here. Per SPARQL 1.1 Update
                                // §3.2, ADD/COPY/MOVE from a nonexistent source
                                // MUST error unless SILENT — otherwise COPY/MOVE
                                // clear the destination (below) and copy nothing
                                // back in, silently emptying it. The additive-only
                                // registry (D-6) keeps this distinguishable from an
                                // emptied-but-registered source, which resolves to
                                // `Some(g_id)` with zero flakes (a legitimate empty
                                // source that proceeds). SILENT opts into the
                                // clear-and-copy-nothing behavior — note that a
                                // SILENT transfer from a missing source therefore
                                // still CLEARS the destination (the spec's own
                                // shortcut equivalence: `DROP SILENT dest;
                                // INSERT ... WHERE source`), it is not a no-op.
                                //
                                // Source-EXISTENCE here deliberately uses REGISTRY
                                // semantics (a graph exists once registered, even
                                // when emptied) — distinct from the query
                                // surface's D-6 flake-carried model, where
                                // `GRAPH ?g` lists only graphs holding ≥1 flake.
                                // Only the registry can tell a typo'd IRI from a
                                // CLEARed graph, which is exactly the distinction
                                // O3 needs.
                                None if !*silent => {
                                    return Err(TransactError::SourceGraphNotFound {
                                        graph_iri: iri.clone(),
                                    });
                                }
                                None => (None, None),
                            }
                        }
                    };
                    // Destination may be brand new — provision its ledger g_id.
                    let (dest_g_id, dest_sid): (GraphId, Option<Sid>) = match to {
                        GraphSel::Default => (0, None),
                        GraphSel::Graph(iri) => {
                            // Graph management names registered graphs
                            // exactly, a graph registered under this ledger's
                            // own address included, but never creates one
                            // there: an address of this ledger names its
                            // default graph (`DEFAULT`) or, through `#`, one
                            // of its graphs.
                            let binary_store = ledger_binary_store(&ledger);
                            let graph_names = HeadGraphNames::new(
                                &ledger.snapshot.graph_registry,
                                binary_store.as_deref(),
                            );
                            let this_ledger =
                                TargetLedger::new(&ledger.snapshot.ledger_id, &graph_names);
                            if graph_names.graph_id(iri).is_none()
                                && this_ledger.names_this_ledger(iri)
                            {
                                return Err(TransactError::Parse(format!(
                                    "<{iri}> is an address of this ledger, not a graph to \
                                     create: name its default graph DEFAULT, and a named \
                                     graph by its own IRI"
                                )));
                            }
                            let g_id = ledger
                                .snapshot
                                .graph_registry
                                .provisional_ids(std::slice::from_ref(iri))
                                .get(iri.as_str())
                                .copied()
                                .expect("provisional_ids returns every requested IRI");
                            // B2: reserved system graphs are never a valid
                            // COPY/MOVE/ADD destination.
                            if g_id < FIRST_USER_GRAPH_ID {
                                return Err(TransactError::ReservedGraphTarget {
                                    graph_iri: iri.clone(),
                                });
                            }
                            let sid = ns_registry.sid_for_iri(iri);
                            (g_id, Some(sid))
                        }
                    };
                    if let Some(sid) = &dest_sid {
                        graph_sids.insert(dest_g_id, sid.clone());
                    }

                    let src_facts = match src_g_id {
                        Some(g) => {
                            whole_graph_facts(&ledger, g, src_sid.as_ref(), options.tracker).await?
                        }
                        None => Vec::new(),
                    };
                    let src_flakes: Vec<&Flake> = src_facts.iter().map(StoredFact::flake).collect();

                    let dest_facts =
                        whole_graph_facts(&ledger, dest_g_id, dest_sid.as_ref(), options.tracker)
                            .await?;

                    // Every fact compared below is told apart as the
                    // destination will hold it.
                    let ids = FactIdentity::new(&ledger);
                    let dest_in = graph_id_in(&ledger, &dest_sid);
                    let flake_content = |f: &Flake| -> FlakeContent {
                        (f.s.clone(), f.p.clone(), ids.in_graph(dest_in, f))
                    };
                    let dest_contents: HashSet<FlakeContent> = dest_facts
                        .iter()
                        .map(|f| flake_content(f.flake()))
                        .collect();
                    let dest_held: HashMap<FlakeContent, Flake> = if policed {
                        dest_facts
                            .iter()
                            .map(|f| {
                                (
                                    flake_content(f.flake()),
                                    f.clone().retract(new_t).into_flake(),
                                )
                            })
                            .collect()
                    } else {
                        HashMap::new()
                    };

                    // Build the source assertions, re-homed into the destination
                    // graph.
                    let mut rehomed: Vec<Flake> = src_flakes
                        .iter()
                        .map(|&f| {
                            let mut a = f.clone();
                            a.op = true;
                            a.t = new_t;
                            a.g = dest_sid.clone();
                            a
                        })
                        .collect();

                    // The source keeps its lists as they are. COPY and MOVE
                    // replace the destination, so each list lands there
                    // compact, in its own list; ADD keeps it, so each list
                    // lands as an ordinary write's does, under the next list
                    // id the destination's subject and property have free.
                    let is_member = |f: &Flake| f.m.as_ref().is_some_and(|m| m.i.is_some());
                    if !*clear_dest && rehomed.iter().any(is_member) {
                        let (members, mut kept): (Vec<Flake>, Vec<Flake>) =
                            rehomed.into_iter().partition(|f| is_member(f));
                        let mut owners: Vec<(Sid, Sid, u32)> = Vec::new();
                        let mut by_owner: HashMap<(Sid, Sid, u32), Vec<Flake>> = HashMap::new();
                        for f in members {
                            let list = f.m.as_ref().map_or(0, |m| m.list);
                            let owner = (f.s.clone(), f.p.clone(), list);
                            if !by_owner.contains_key(&owner) {
                                owners.push(owner.clone());
                            }
                            by_owner.entry(owner).or_default().push(f);
                        }
                        // A list the destination holds already, compact or as
                        // a chain, is restated (`crate::lists`), so ADD again
                        // changes nothing.
                        let txn_id = generate_txn_id();
                        let lists = owners
                            .into_iter()
                            .enumerate()
                            .map(|(i, owner)| {
                                let members = by_owner.remove(&owner).unwrap_or_default();
                                let cells = format!("{txn_id}--a{i}-");
                                crate::lists::PendingList::new(members, cells)
                            })
                            .collect();
                        kept.extend(
                            crate::lists::store_lists(&ledger, lists, &txn_id, |_| false).await?,
                        );
                        rehomed = kept;
                    }

                    // The content set the transfer will land in the destination —
                    // keyed on the RE-HOMED flakes so COPY/MOVE stay symmetric: a
                    // fact common to source and destination (including an anchor
                    // that already names the dest graph) is left in place rather
                    // than retracted-and-re-asserted at the same `new_t`.
                    let rehomed_contents: HashSet<FlakeContent> =
                        rehomed.iter().map(flake_content).collect();

                    // COPY/MOVE: retract destination facts the re-homed source lacks.
                    // (ADD keeps the destination intact.)
                    //
                    // O3: a never-registered (typo'd) source without SILENT already
                    // errored at source resolution above, so reaching here means the
                    // source is either the default graph, a registered graph
                    // (possibly emptied — a legitimate empty source), or a missing
                    // source the user marked SILENT. In every case clearing the
                    // destination against an empty source (retracting it wholesale)
                    // is the intended behavior, so this no longer silently loses data
                    // on a typo.
                    if *clear_dest {
                        for fact in dest_facts {
                            if !rehomed_contents.contains(&flake_content(fact.flake())) {
                                flakes.push(fact.retract(new_t).into_flake());
                            }
                        }
                    }

                    // Assert re-homed source facts not already present in the
                    // destination; a present one is a restatement.
                    for a in rehomed {
                        let content = flake_content(&a);
                        if !dest_contents.contains(&content) {
                            flakes.push(a);
                        } else if let Some(held) = dest_held.get(&content) {
                            restated.push((held.clone(), a));
                        }
                    }

                    // MOVE: the source is dropped afterward. The destination's
                    // assertions live in another graph, so the drop takes none
                    // of them.
                    if *drop_src {
                        if let Some(src_g) = src_g_id {
                            drops.push(src_g);
                        }
                    }
                }
            }
        }

        // Charge per-flake fuel, mirroring `stage`.
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel(flakes.len() as u64)?;
        }

        let reverse_graph = build_reverse_graph_lookup(&graph_sids);

        // Policy enforcement (skipped for root), identical to `stage`: so
        // whether a transfer into a graph the identity cannot view succeeds
        // does not depend on what that graph already holds.
        if let Some(policy) = options.policy_ctx {
            if !policy.wrapper().is_root() {
                let hidden =
                    hidden_restatements(&ledger, policy, restated, &reverse_graph, options.tracker)
                        .await?;
                let all: std::borrow::Cow<'_, [Flake]> = if hidden.is_empty() {
                    std::borrow::Cow::Borrowed(&flakes)
                } else {
                    let mut all = flakes.clone();
                    all.extend(hidden);
                    std::borrow::Cow::Owned(all)
                };
                enforce_modify_policies(
                    &all,
                    policy,
                    &ledger,
                    options.tracker,
                    &reverse_graph,
                    ns_registry.table(),
                )
                .await?;
            }
        }

        tracing::info!(
            flake_count = flakes.len(),
            retractions = flakes.iter().filter(|f| !f.op).count(),
            "graph-management staging completed"
        );

        // Every named graph the operation writes: the (possibly new)
        // destination, plus each registered graph it clears.
        let mut graph_delta = ledger_graph_delta(&ledger, &txn.write_graphs);
        for g_id in graph_sids.keys() {
            if let Some(iri) = ledger.snapshot.graph_registry.iri_for_graph_id(*g_id) {
                graph_delta.entry(*g_id).or_insert_with(|| iri.to_string());
            }
        }

        // The staged view reads as the commit will: without what the dropped
        // graphs held.
        let mut ledger = ledger;
        if !drops.is_empty() {
            ledger.apply_graph_drops(&drops, new_t).await;
            crate::staged_dicts::hide_dropped_graphs(&mut ledger);
        }
        Ok((
            StagedLedger::new(ledger, flakes, &reverse_graph)?.with_graph_drops(drops),
            ns_registry,
            graph_delta,
        ))
    }
    .instrument(span)
    .await
}

/// Whether the dictionary novelty settles that no novelty flake has subject
/// `subject`, with no read of novelty.
///
/// A dictionary novelty that covers the ledger's novelty
/// ([`DictNovelty::covers`](fluree_db_core::DictNovelty::covers)) holds every
/// subject of a novelty flake that the persisted dictionary does not, so a
/// subject in neither is in no novelty flake.
fn dictionary_rules_out(ledger: &LedgerState, subject: &Sid) -> bool {
    let dict = &ledger.dict_novelty;
    dict.covers(ledger.novelty.t)
        && dict
            .subjects
            .find_subject(subject.namespace_code, &subject.name)
            .is_none()
}

/// Whether a seek bounded to `subject` finds a flake of it in graph `g_id`'s
/// novelty: what decides when the dictionary doesn't (no coverage, or a hit,
/// since the dictionary novelty spans every graph and names ref objects too),
/// never a walk of the graph's novelty.
fn novelty_seek_finds_subject(ledger: &LedgerState, g_id: GraphId, subject: &Sid) -> bool {
    use fluree_db_core::comparator::IndexType;

    let lo = Flake::min_for_subject(subject.clone());
    let hi = Flake::max_for_subject(subject.clone());
    let mut found = false;
    ledger.novelty.for_each_overlay_flake(
        g_id,
        IndexType::Spot,
        Some(&lo),
        Some(&hi),
        false,
        ledger.t(),
        &mut |_| found = true,
    );
    found
}

/// Stage pre-built flakes against a ledger (bypass WHERE/template pipeline).
///
/// This is the fast path for bulk INSERT from Turtle where flakes are already
/// constructed by [`FlakeSink`](crate::flake_sink::FlakeSink). No WHERE
/// execution, template materialization, or cancellation is performed.
///
/// # Named Graph Support
///
/// When flakes include named-graph data (`Flake.g = Some(_)`), the caller
/// **must** provide `StageOptions.graph_ids` so that policy enforcement
/// and SHACL validation can resolve each flake's graph. If named-graph flakes
/// are present without a routing map, this function returns an error.
///
/// # Arguments
/// * `ledger` - The ledger state (consumed)
/// * `flakes` - Pre-built assertion flakes
/// * `options` - Optional backpressure / policy / tracking / graph routing configuration
pub async fn stage_flakes(
    ledger: LedgerState,
    flakes: Vec<Flake>,
    options: StageOptions<'_>,
) -> Result<StagedLedger> {
    let span = tracing::debug_span!("stage_flakes", flake_count = flakes.len());
    async move {
        // Policy and SHACL read the ledger's index; see `stage_with_graph_delta`.
        crate::check_index_loaded(&ledger.snapshot)?;

        // 1. Backpressure check
        if let Some(config) = options.index_config {
            if ledger.at_max_novelty(config) {
                tracing::warn!("novelty at max, rejecting transaction");
                return Err(TransactError::NoveltyAtMax);
            }
        }

        // Per-transaction baseline (10 fuel) covering parse, validation,
        // commit log write, and indexing overhead. Per-flake cost (1 micro-fuel)
        // is charged below.
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel(TXN_BASELINE_MICRO_FUEL)?;
        }

        // 2. Build graph routing map.
        //
        // If the caller provided graph_ids (push/import path), use it.
        // Otherwise, verify no named-graph flakes are present — stage_flakes
        // cannot correctly enforce policy/SHACL without a routing map.
        let reverse_graph: HashMap<Sid, GraphId> = match options.graph_ids {
            Some(ids) => ids.clone(),
            None => {
                if flakes.iter().any(|f| f.g.is_some()) {
                    return Err(TransactError::FlakeGeneration(
                        "stage_flakes received named-graph flakes but no graph_ids \
                         routing map was provided in StageOptions"
                            .to_string(),
                    ));
                }
                HashMap::new()
            }
        };

        // 4. Charge 1 micro-fuel per staged flake.
        if let Some(tracker) = options.tracker {
            tracker.consume_fuel(flakes.len() as u64)?;
        }

        // 5. Policy enforcement
        if let Some(policy) = options.policy_ctx {
            if !policy.wrapper().is_root() {
                tracing::debug!("enforcing modify policies on pre-built flakes");
                let staged_table = match options.new_namespaces {
                    Some(new) if !new.is_empty() => std::borrow::Cow::Owned(
                        ledger
                            .snapshot
                            .namespaces()
                            .extended(new)
                            .map_err(|e| TransactError::NamespaceConflict(e.to_string()))?,
                    ),
                    _ => std::borrow::Cow::Borrowed(ledger.snapshot.namespaces()),
                };
                enforce_modify_policies(
                    &flakes,
                    policy,
                    &ledger,
                    options.tracker,
                    &reverse_graph,
                    &staged_table,
                )
                .await?;
            }
        }

        tracing::info!(flake_count = flakes.len(), "stage_flakes completed");
        Ok(StagedLedger::new(ledger, flakes, &reverse_graph)?)
    }
    .instrument(span)
    .await
}

/// Per-(graph, subject) write-time state computed once per transaction for
/// policy enforcement: the class sets each policy flavor targets against and
/// the subject's lifecycle verb.
struct SubjectWriteState {
    /// Subject's classes in pre-transaction state (legacy `f:modify` class
    /// targeting).
    pre_classes: Vec<Sid>,
    /// pre_classes ∪ classes asserted via rdf:type in this transaction
    /// (write-verb class targeting).
    union_classes: Vec<Sid>,
    /// Lifecycle verb: create / update / delete (see [`WriteVerb`]).
    lifecycle: WriteVerb,
}

/// Per-(graph, subject) deltas gathered from the staged flake batch.
#[derive(Default)]
struct SubjectDelta {
    has_assert: bool,
    has_retract: bool,
    /// Classes asserted via rdf:type in this transaction.
    asserted_classes: Vec<Sid>,
    /// Predicate and fact identity ([`FactIdentity`]) of this subject's
    /// retractions, for full-removal detection.
    retracts: HashSet<(Sid, FactTerm)>,
}

/// Both sides of each restated pair (see
/// [`FlakeAccumulator::finalize_with_restated`]) whose stored fact `policy`
/// does not let the identity view, for the modify check. Builds a view
/// enforcer only when there is a pair to look at.
async fn hidden_restatements(
    ledger: &LedgerState,
    policy: &PolicyContext,
    restated: Vec<(Flake, Flake)>,
    reverse_graph: &HashMap<Sid, GraphId>,
    tracker: Option<&Tracker>,
) -> Result<Vec<Flake>> {
    if restated.is_empty() {
        return Ok(Vec::new());
    }
    let enforcer = QueryPolicyEnforcer::new(Arc::new(policy.clone()));
    let disabled;
    let tracker = match tracker {
        Some(tracker) => tracker,
        None => {
            disabled = Tracker::disabled();
            &disabled
        }
    };
    let mut by_graph: HashMap<GraphId, Vec<(Flake, Flake)>> = HashMap::new();
    for pair in restated {
        let g_id = resolve_flake_graph_id(&pair.0, reverse_graph)?;
        by_graph.entry(g_id).or_default().push(pair);
    }
    let mut hidden = Vec::new();
    for (g_id, pairs) in by_graph {
        let db = ledger.as_graph_db_ref(g_id);
        if policy.wrapper().has_class_policies() {
            let mut subjects: Vec<Sid> = pairs.iter().map(|(r, _)| r.s.clone()).collect();
            subjects.sort();
            subjects.dedup();
            enforcer
                .populate_class_cache_for_graph(db, &subjects)
                .await
                .map_err(TransactError::Query)?;
        }
        for (retraction, assertion) in pairs {
            let visible = enforcer
                .allow_flake_for_graph(db.snapshot, g_id, db.overlay, db.t, tracker, &retraction)
                .await
                .map_err(TransactError::Query)?;
            if !visible {
                hidden.push(retraction);
                hidden.push(assertion);
            }
        }
    }
    Ok(hidden)
}

/// Enforce `policy`'s modify rules on `flakes` against `ledger`, as staging
/// does for a transaction's own flakes. A root policy allows everything.
pub async fn enforce_modify_policy(
    flakes: &[Flake],
    policy: &PolicyContext,
    ledger: &LedgerState,
    tracker: Option<&Tracker>,
) -> Result<()> {
    if policy.wrapper().is_root() {
        return Ok(());
    }
    let reverse_graph = ledger.snapshot.build_reverse_graph()?;
    // `flakes` are the ledger's own: they use no namespace it lacks.
    enforce_modify_policies(
        flakes,
        policy,
        ledger,
        tracker,
        &reverse_graph,
        ledger.snapshot.namespaces(),
    )
    .await
}

/// `policy` with its modify rules' terms as the staged flakes carry them, or
/// `None` when they already are.
///
/// A context is built on a ledger's snapshot before the write is staged, so
/// a rule term in a namespace that snapshot lacks is held whole, as
/// `Sid(EMPTY, iri)`. The write may register the namespace itself, or stage
/// on a table that already holds it: an operation after the first in a
/// multi-operation request stages on a state holding the namespaces earlier
/// operations registered, while its context was built before any of them.
///
/// `staged` is the table the flakes were encoded against. A context that
/// does not record its own table is taken to be built on `snapshot`'s.
fn policy_in_staged_terms(
    policy: &PolicyContext,
    staged: &fluree_db_core::NamespaceTable,
    snapshot: &fluree_db_core::NamespaceTable,
) -> Option<PolicyContext> {
    let built_on = policy.terms_table().unwrap_or_else(|| snapshot.id());
    if built_on == staged.id() {
        return None;
    }
    policy.with_modify_terms(&|sid| {
        (sid.namespace_code == fluree_vocab::namespaces::EMPTY)
            .then(|| staged.encode_iri_strict(&sid.name))
            .flatten()
    })
}

/// A list's cells hold its owner's members, so a change to a stored cell's
/// `rdf:first` or `rdf:rest` among `flakes` is judged also as a change to
/// the owner's edge to the list, `owner p head`, as the pre-state holds it:
/// one assertion of that edge per owner. A cell the pre-state holds no edge
/// into adds nothing; a compact list's edits are its owner's members already
/// (`crate::list_edits`).
async fn list_owner_checks(
    ledger: &LedgerState,
    flakes: &[Flake],
    reverse_graph: &HashMap<Sid, GraphId>,
) -> Result<Vec<Flake>> {
    use fluree_db_core::{IndexType, RangeMatch};
    use fluree_vocab::namespaces::{BLANK_NODE, RDF};
    use fluree_vocab::predicates::{RDF_FIRST, RDF_REST};
    let (first, rest) = (Sid::new(RDF, RDF_FIRST), Sid::new(RDF, RDF_REST));
    let mut cells: Vec<(GraphId, &Flake)> = Vec::new();
    let mut seen: HashSet<(GraphId, Sid)> = HashSet::new();
    for f in flakes {
        if f.s.namespace_code == BLANK_NODE && (f.p == first || f.p == rest) {
            let g_id = resolve_flake_graph_id(f, reverse_graph)?;
            if seen.insert((g_id, f.s.clone())) {
                cells.push((g_id, f));
            }
        }
    }
    if cells.is_empty() {
        return Ok(Vec::new());
    }
    let read = |g_id: GraphId, index: IndexType, rm: RangeMatch| async move {
        let flakes = fluree_db_core::range_with_overlay(
            &ledger.snapshot,
            g_id,
            ledger.as_graph_db_ref(g_id).overlay,
            index,
            fluree_db_core::RangeTest::Eq,
            rm,
            fluree_db_core::RangeOptions::new().with_to_t(ledger.t()),
        )
        .await?;
        Ok::<_, TransactError>(flakes.into_iter().filter(|f| f.op))
    };
    let mut head_of: HashMap<(GraphId, Sid), Sid> = HashMap::new();
    let mut heads: HashSet<(GraphId, Sid)> = HashSet::new();
    let mut checks = Vec::new();
    for (g_id, cell) in cells {
        // Back along `rdf:rest` to the head, each cell walked once.
        let mut at = cell.s.clone();
        let mut walked: Vec<Sid> = Vec::new();
        let head = loop {
            if let Some(head) = head_of.get(&(g_id, at.clone())) {
                break head.clone();
            }
            walked.push(at.clone());
            let by_rest = RangeMatch::new()
                .with_predicate(rest.clone())
                .with_object(FlakeValue::Ref(at.clone()));
            match read(g_id, IndexType::Post, by_rest).await?.next() {
                Some(previous) if !walked.contains(&previous.s) => at = previous.s,
                _ => break at.clone(),
            }
        };
        for walked in walked {
            head_of.insert((g_id, walked), head.clone());
        }
        if !heads.insert((g_id, head.clone())) {
            continue;
        }
        let into_head = RangeMatch::new().with_object(FlakeValue::Ref(head));
        for edge in read(g_id, IndexType::Opst, into_head).await? {
            if edge.p != first && edge.p != rest {
                checks.push(Flake {
                    g: cell.g.clone(),
                    t: cell.t,
                    op: true,
                    m: None,
                    ..edge
                });
            }
        }
    }
    Ok(checks)
}

/// Judge `staged`, everything the write stages and the post-state a
/// condition reads, under `policy`. A change to a stored list cell is judged
/// also as a change to the list's owner ([`list_owner_checks`]).
/// `staged_table` is the namespace table `staged` was encoded against: the
/// ledger's snapshot's, with whatever the write registers. Rule terms are
/// re-keyed to it ([`policy_in_staged_terms`]), and conditions read the
/// snapshot as the write sees it, through it
/// ([`fluree_db_core::LedgerSnapshot::with_uncommitted_namespaces`]).
async fn enforce_modify_policies(
    staged: &[Flake],
    policy: &PolicyContext,
    ledger: &LedgerState,
    tracker: Option<&Tracker>,
    reverse_graph: &HashMap<Sid, GraphId>,
    staged_table: &fluree_db_core::NamespaceTable,
) -> Result<()> {
    let in_staged_terms =
        policy_in_staged_terms(policy, staged_table, ledger.snapshot.namespaces());
    let policy = in_staged_terms.as_ref().unwrap_or(policy);
    let owner_checks = list_owner_checks(ledger, staged, reverse_graph).await?;
    let flakes: std::borrow::Cow<'_, [Flake]> = if owner_checks.is_empty() {
        std::borrow::Cow::Borrowed(staged)
    } else {
        std::borrow::Cow::Owned(staged.iter().cloned().chain(owner_checks).collect())
    };
    let flakes: &[Flake] = &flakes;
    let needs_classes = policy.wrapper().has_class_policies();
    let needs_lifecycle = policy.wrapper().has_write_verb_policies();

    let mut states: HashMap<(GraphId, Sid), SubjectWriteState> = HashMap::new();
    if needs_classes || needs_lifecycle {
        // Gather per-subject deltas from the staged batch.
        let mut deltas: HashMap<(GraphId, Sid), SubjectDelta> = HashMap::new();
        let ids = FactIdentity::new(ledger);
        for flake in flakes {
            let g_id = resolve_flake_graph_id(flake, reverse_graph)?;
            let d = deltas.entry((g_id, flake.s.clone())).or_default();
            if flake.op {
                d.has_assert = true;
                if fluree_db_core::is_rdf_type(&flake.p) {
                    if let FlakeValue::Ref(c) = &flake.o {
                        if !d.asserted_classes.contains(c) {
                            d.asserted_classes.push(c.clone());
                        }
                    }
                }
            } else {
                d.has_retract = true;
                if needs_lifecycle {
                    d.retracts
                        .insert((flake.p.clone(), ids.in_graph(Some(g_id), flake)));
                }
            }
        }

        // Batched pre-state class lookup per graph.
        let mut subjects_by_graph: HashMap<GraphId, Vec<Sid>> = HashMap::new();
        for (g_id, s) in deltas.keys() {
            subjects_by_graph.entry(*g_id).or_default().push(s.clone());
        }
        let mut pre_classes_map: HashMap<(GraphId, Sid), Vec<Sid>> = HashMap::new();
        for (g_id, subjects) in &subjects_by_graph {
            let map = lookup_subject_classes(subjects, ledger.as_graph_db_ref(*g_id))
                .await
                .map_err(|e| {
                    TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                        "Failed to look up subject classes for policy: {e}"
                    )))
                })?;
            for (s, classes) in map {
                pre_classes_map.insert((*g_id, s), classes);
            }
        }

        for ((g_id, s), d) in deltas {
            let pre_classes = pre_classes_map
                .remove(&(g_id, s.clone()))
                .unwrap_or_default();
            let mut union_classes = pre_classes.clone();
            for c in &d.asserted_classes {
                if !union_classes.contains(c) {
                    union_classes.push(c.clone());
                }
            }
            let lifecycle = if needs_lifecycle {
                classify_subject_lifecycle(ledger, g_id, &s, &d, &pre_classes).await?
            } else {
                // Without write-verb policies the lifecycle is never read.
                WriteVerb::Update
            };
            states.insert(
                (g_id, s),
                SubjectWriteState {
                    pre_classes,
                    union_classes,
                    lifecycle,
                },
            );
        }
    }

    // f:queryState f:postState conditions read committed + staged state; the
    // StagedLedger overlay (the same view SHACL validates against) provides
    // it. Built only when such a condition is loaded.
    let staged_view = if policy.wrapper().has_post_state_conditions() {
        let mut view = StagedLedger::new(ledger.clone(), staged.to_vec(), reverse_graph)?;
        crate::staged_dicts::attach_staged_dicts(&mut view)?;
        Some(view)
    } else {
        None
    };

    // Enforce modify policies with full f:query support
    enforce_modify_policy_per_flake(
        flakes,
        policy,
        ledger,
        tracker,
        reverse_graph,
        &states,
        staged_view.as_ref(),
        staged_table,
    )
    .await
}

/// Classify a subject's lifecycle within this transaction:
/// `(exists pre, exists post)` → Create `(no, yes)`, Update `(yes, yes)`,
/// Delete `(yes, no)`.
///
/// Existence probes hit pre-state (snapshot + committed novelty) only when
/// the cheap signals are inconclusive: a subject with pre-state classes
/// exists; a subject with asserts exists post-state. The full pre-state
/// flake scan runs only for retract-only subjects, where full removal must
/// be distinguished from partial retraction.
async fn classify_subject_lifecycle(
    ledger: &LedgerState,
    g_id: GraphId,
    subject: &Sid,
    delta: &SubjectDelta,
    pre_classes: &[Sid],
) -> Result<WriteVerb> {
    // A legacy attachment bundle is never retracted by a transaction, so it
    // would make every full delete of a reifier look partial.
    let scan_pre_state = || async move {
        let rm = fluree_db_core::RangeMatch::new().with_subject(subject.clone());
        let opts = fluree_db_core::RangeOptions::new().with_to_t(ledger.t());
        fluree_db_core::range_with_overlay(
            &ledger.snapshot,
            g_id,
            ledger.novelty.as_ref(),
            fluree_db_core::IndexType::Spot,
            fluree_db_core::RangeTest::Eq,
            rm,
            opts,
        )
        .await
        .map(|mut flakes| {
            flakes.retain(|f| !fluree_db_core::is_reserved_reifies_predicate(&f.p));
            flakes
        })
    };

    if delta.has_assert {
        // Post-state existence is guaranteed by the assert; lifecycle is
        // decided by pre-state existence alone. Results can include
        // retraction flakes, so existence means at least one LIVE assert.
        let pre_exists = !pre_classes.is_empty() || scan_pre_state().await?.iter().any(|f| f.op);
        return Ok(if pre_exists {
            WriteVerb::Update
        } else {
            WriteVerb::Create
        });
    }

    // Retract-only subject: Delete iff every live pre-state flake is
    // retracted by this transaction; otherwise the subject persists (Update).
    let pre_flakes = scan_pre_state().await?;
    if !pre_flakes.iter().any(|f| f.op) {
        // Retracting from a nonexistent subject nets to nothing; classify as
        // Update so no create/delete grant is consumed by a no-op.
        return Ok(WriteVerb::Update);
    }
    // By fact identity: a retraction names a fact as the stored-fact read
    // resolves it, which can be another term of the fact than this read
    // returns (an indexed `x^^xsd:integer` read here, retracted as the
    // `x^^xsd:nonNegativeInteger` written since the build).
    let ids = FactIdentity::new(ledger);
    let fully_retracted = pre_flakes.iter().filter(|f| f.op).all(|pre| {
        delta
            .retracts
            .contains(&(pre.p.clone(), ids.in_graph(Some(g_id), pre)))
    });
    Ok(if fully_retracted {
        WriteVerb::Delete
    } else {
        WriteVerb::Update
    })
}

/// Enforce modify policies on each flake individually
///
/// Returns `Ok(())` if all flakes pass policy, or `Err(PolicyError)` with
/// the policy's f:exMessage if any flake is denied.
///
/// This function supports f:query policies by executing them against
/// the pre-transaction ledger view (db + novelty at current t); conditions
/// declaring `f:queryState f:postState` execute against `staged_view`
/// (committed + this transaction's staged flakes) instead.
#[allow(clippy::too_many_arguments)]
async fn enforce_modify_policy_per_flake(
    flakes: &[Flake],
    policy: &PolicyContext,
    ledger: &LedgerState,
    tracker: Option<&Tracker>,
    reverse_graph: &HashMap<Sid, GraphId>,
    states: &HashMap<(GraphId, Sid), SubjectWriteState>,
    staged_view: Option<&StagedLedger>,
    staged_table: &fluree_db_core::NamespaceTable,
) -> Result<()> {
    // Conditions read the pre- and post-state as the write sees them, through
    // the table its flakes are encoded against, so a condition lowers, binds
    // and reads (`STR()`) a term the write introduces as it does any other.
    let pre_state = ledger.snapshot.with_uncommitted_namespaces(staged_table)?;
    let post_state = match staged_view {
        Some(staged) => Some((
            staged,
            staged.db().with_uncommitted_namespaces(staged_table)?,
        )),
        None => None,
    };
    // Build per-graph QueryPolicyExecutors so f:query policies execute against
    // the correct graph. Cache executors to avoid rebuilding for every flake.
    let mut executors: HashMap<GraphId, QueryPolicyExecutor<'_>> = HashMap::new();

    // Fuel is now counted upstream in stage() after flake generation,
    // so we only use the tracker here for async policy query calls.
    let async_tracker = tracker.cloned().unwrap_or_else(Tracker::disabled);

    let empty_classes: Vec<Sid> = Vec::new();

    for flake in flakes {
        // Resolve the graph for this flake and get/create a cached executor.
        let g_id = resolve_flake_graph_id(flake, reverse_graph)?;
        let executor = executors.entry(g_id).or_insert_with(|| {
            // Modify policy queries see the state *before* this transaction
            // by default; f:postState conditions read through the staged
            // overlay when one was built.
            let mut ex =
                QueryPolicyExecutor::with_overlay(&pre_state, ledger.novelty.as_ref(), ledger.t())
                    .with_graph_id(g_id);
            if let Some((staged, post_snapshot)) = &post_state {
                ex = ex
                    .with_post_state(*staged, staged.staged_t())
                    .with_post_state_snapshot(post_snapshot);
            }
            ex
        });

        // Per-subject write state (absent when no class/verb policies are
        // loaded — the evaluator then never reads classes or lifecycle).
        let state = states.get(&(g_id, flake.s.clone()));
        let write = WriteFlakeInfo {
            lifecycle: state.map_or(WriteVerb::Update, |st| st.lifecycle),
            op: flake.op,
            pre_classes: state.map_or(&empty_classes, |st| &st.pre_classes),
            union_classes: state.map_or(&empty_classes, |st| &st.union_classes),
            type_object_class: if fluree_db_core::is_rdf_type(&flake.p) {
                match &flake.o {
                    FlakeValue::Ref(c) => Some(c),
                    _ => None,
                }
            } else {
                None
            },
        };

        // Evaluate modify policies with full f:query support using detailed API
        let decision = policy
            .allow_modify_flake_write_async_detailed(
                &flake.s,
                &flake.p,
                &flake.o,
                write,
                executor,
                &async_tracker,
            )
            .await?;

        if let PolicyDecision::Denied { .. } = &decision {
            // Extract error message from the candidate restrictions, or use default
            let message = decision
                .deny_message()
                .unwrap_or("Policy enforcement prevents modification.");
            return Err(PolicyError::modify_denied(message.to_string()).into());
        }
    }
    Ok(())
}

/// Collect the set of variables referenced by INSERT/DELETE templates.
///
/// Used to project the WHERE-result Batch down to only the columns flake
/// generation actually reads, before materialization or any further copies.
fn collect_template_vars(template_groups: &[&[TripleTemplate]]) -> Vec<VarId> {
    let mut seen: HashSet<VarId> = HashSet::new();
    let mut out: Vec<VarId> = Vec::new();
    for group in template_groups {
        for tmpl in *group {
            for term in [&tmpl.subject, &tmpl.predicate, &tmpl.object] {
                term.for_each_leaf(&mut |leaf| {
                    if let TemplateTerm::Var(v) = leaf {
                        if seen.insert(*v) {
                            out.push(*v);
                        }
                    }
                });
            }
            if let TemplateGraph::Var(v) = tmpl.graph {
                if seen.insert(v) {
                    out.push(v);
                }
            }
        }
    }
    out
}

/// Stats collected while streaming the WHERE result into the accumulator.
///
/// - `total_binding_rows` is the sum of row counts across all batches, recorded
///   on the `where_exec` span for tracing.
/// - `retraction_count` / `assertion_count` are the pre-dedup totals pushed
///   into the accumulator (for tracing).
struct WhereStreamStats {
    total_binding_rows: u64,
    retraction_count: usize,
    assertion_count: usize,
    /// DELETE intents that named no stored fact, as instantiated. Collected
    /// only under a non-root policy, for the modify-policy check.
    unmatched_intents: Vec<Flake>,
    /// The lists a DELETE WHERE's collections matched.
    matched_lists: Option<crate::matched_lists::MatchedLists>,
    /// The edges only a Cypher relationship's DELETE retracts, by edge, with
    /// the relationship variables that named it (see
    /// [`RelationshipEdges`]). Empty unless the transaction carries
    /// [`crate::ir::TxnOpts::relationship_deletes`].
    relationship_edges: HashMap<EdgeId, Vec<String>>,
}

/// An edge as a retraction names it: graph, subject, predicate, object.
type EdgeId = (Option<Sid>, Sid, Sid, FlakeValue);

fn edge_id(flake: &Flake) -> EdgeId {
    (
        flake.g.clone(),
        flake.s.clone(),
        flake.p.clone(),
        flake.o.clone(),
    )
}

/// The edges a Cypher relationship's DELETE retracts (see
/// [`crate::ir::TxnOpts::relationship_deletes`]), noted as the delete
/// templates are instantiated, so the parallel-relationship check covers
/// those edges and no others.
///
/// An edge another delete template retracts as well is left out: that is a
/// `DETACH DELETE` of one of its endpoints, which takes every relationship on
/// the node, so the edge's other relationships go as the statement asks.
struct RelationshipEdges {
    /// Each delete template's relationship variable, when it is a
    /// relationship's DELETE.
    vars: Vec<Option<String>>,
    /// The predicates those templates retract: another template's retraction
    /// can only name one of their edges with one of these.
    predicates: HashSet<Sid>,
    deleted: HashMap<EdgeId, Vec<String>>,
    also: HashSet<EdgeId>,
}

impl RelationshipEdges {
    fn new(txn: &Txn) -> Option<Self> {
        let deletes = txn.opts.relationship_deletes.as_ref()?;
        let mut vars = vec![None; txn.delete_templates.len()];
        let mut predicates = HashSet::new();
        for d in deletes {
            let Some(template) = txn.delete_templates.get(d.template) else {
                continue;
            };
            vars[d.template] = Some(d.var.clone());
            if let TemplateTerm::Sid(p) = &template.predicate {
                predicates.insert(p.clone());
            }
        }
        Some(Self {
            vars,
            predicates,
            deleted: HashMap::new(),
            also: HashSet::new(),
        })
    }

    /// Note one retraction intent, from delete template `template`.
    fn note(&mut self, template: usize, flake: &Flake) {
        match self.vars.get(template) {
            Some(Some(var)) => {
                let vars = self.deleted.entry(edge_id(flake)).or_default();
                if !vars.contains(var) {
                    vars.push(var.clone());
                }
            }
            _ => {
                if matches!(flake.o, FlakeValue::Ref(_)) && self.predicates.contains(&flake.p) {
                    self.also.insert(edge_id(flake));
                }
            }
        }
    }

    /// The edges only a relationship's DELETE retracts.
    fn finish(mut self) -> HashMap<EdgeId, Vec<String>> {
        self.deleted.retain(|edge, _| !self.also.contains(edge));
        self.deleted
    }
}

/// Refuse a `fromNamed` alias that a graph position of the ledger reads as
/// another listed graph (`{"graph": "http://ex.org/g1", "alias":
/// "L:main#http://ex.org/g2"}` beside `"http://ex.org/g2"`). Its text differs
/// from every listed name, so the parser's check passes it, but
/// `GRAPH <alias>` would read the aliased graph while every other name of the
/// same graph reads the listed one. An alias naming its own graph, or a graph
/// outside the list, names one graph and stays.
fn refuse_alias_naming_another_member(
    members: &[(String, Option<String>, GraphId)],
    target: &TargetLedger<'_>,
) -> Result<()> {
    for (iri, alias, g_id) in members {
        let Some(alias) = alias else {
            continue;
        };
        let spelled = match target.graph_position(alias) {
            GraphPosition::Default => DEFAULT_GRAPH_ID,
            GraphPosition::Registered { g_id, .. } => g_id,
            GraphPosition::New(_)
            | GraphPosition::NotAGraph
            | GraphPosition::OtherLedgersSystemGraph(_) => continue,
        };
        if spelled == *g_id {
            continue;
        }
        if let Some((other, ..)) = members.iter().find(|(_, _, g)| *g == spelled) {
            return Err(TransactError::Parse(format!(
                "fromNamed alias \"{alias}\" of <{iri}> is another name of <{other}>, \
                 which fromNamed also lists; give <{iri}> an alias that names no listed graph"
            )));
        }
    }
    Ok(())
}

/// Stream the WHERE result into `acc`, projecting → materializing encoded
/// bindings in place → instantiating DELETE templates as retraction intents
/// → resolving them to retractions of stored facts → pushing into the
/// accumulator, one batch at a time. Assertions are generated and pushed on
/// the same batch when not in pure-delete mode.
///
/// `template_vars` is the union of variables referenced by INSERT/DELETE
/// templates; WHERE-only helper columns are dropped before materialization
/// to keep per-batch memory tied to template width, not WHERE width.
///
/// **Resolution runs before push.** An intent that names no stored fact
/// stages nothing, so it cannot cancel a same-transaction assertion of that
/// fact; and `Flake` identity includes `m`, so each retraction must carry
/// its stored list position before the accumulator dedups, or N list
/// entries with the same `(s, p, o, dt)` would collapse to one.
#[allow(clippy::too_many_arguments)]
async fn stream_where_into_accumulator(
    ledger: &LedgerState,
    txn: &mut Txn,
    template_vars: &[VarId],
    generator: &mut FlakeGenerator<'_>,
    pure_delete: bool,
    fixed_graph_iris: &[String],
    reverse_graph: &mut HashMap<Sid, GraphId>,
    acc: &mut FlakeAccumulator<'_>,
    view_policy: Option<&PolicyContext>,
    live: Option<&LiveGraphs>,
    mut list_edits: Option<&mut crate::list_edits::ListEdits>,
    compact_lists: bool,
) -> Result<WhereStreamStats> {
    // Lower transaction WHERE clause to query patterns.
    //
    // - JSON-LD updates: `txn.where_patterns` is an UnresolvedPattern list, lowered here using the
    //   current ledger snapshot as the IRI encoder.
    // - SPARQL UPDATE (Modify): `txn.sparql_where` is lowered here using the SPARQL lowering
    //   pipeline + the shared query engine, also using the current ledger snapshot as the IRI encoder.
    let mut query_patterns = if let Some(sparql_where) = txn.sparql_where.as_ref() {
        lower_sparql_where_patterns(sparql_where, &ledger.snapshot, &mut txn.vars)?
    } else {
        // Lower UnresolvedPattern to Pattern using the ledger's LedgerSnapshot as the IRI encoder.
        // This also assigns VarIds to any variables referenced in WHERE patterns.
        lower_where_patterns(&txn.where_patterns, &ledger.snapshot, &mut txn.vars)?
    };

    // If VALUES clause present, prepend it as first pattern (seeds the join).
    //
    // The where reads every IRI in the ledger's encoding, the one a where
    // VALUES lowers to. The update encoded its top-level `values` as it
    // encodes its templates, with the transaction's registry, which gives a
    // namespace the ledger has not registered a new code the where cannot
    // decode; such an IRI enters the where in the ledger encoder's fallback
    // form, `Sid(EMPTY, iri)`, and a write stores it under its canonical
    // code (`FlakeGenerator`).
    if let Some(inline_values) = &txn.values {
        let in_ledger_encoding = |sid: &Sid| -> Sid {
            let code = sid.namespace_code;
            if fluree_vocab::namespaces::is_full_iri(code)
                || ledger.snapshot.namespaces().contains_code(code)
            {
                return sid.clone();
            }
            match generator.decode_sid(sid) {
                Some(iri) => Sid::new(fluree_vocab::namespaces::EMPTY, iri),
                None => sid.clone(),
            }
        };
        let values_pattern = inline_values_to_pattern(inline_values, in_ledger_encoding)?;
        query_patterns.insert(0, values_pattern);
    }

    // If no patterns at all (no WHERE, no VALUES), the streaming cursor's
    // SingleEmpty variant emits one empty batch (schema=[], len=0) so the
    // per-batch loop below still fires — `generate_retractions` /
    // `generate_assertions` interpret an empty-schema-empty batch as "single
    // empty solution", letting all-literal templates fire once.

    // Select the default graph(s) for WHERE execution.
    //
    // SPARQL Update semantics:
    // - `USING <g>` clauses scope WHERE evaluation (default graphs). Multiple USING clauses
    //   are evaluated as a merged default graph.
    // - `WITH <g>` scopes WHERE evaluation only when no USING is present
    //
    // JSON-LD Update semantics:
    // - top-level `graph` scopes WHERE evaluation (default graph)
    let desired_where_default_graph_iris: Vec<&str> =
        if let Some(sparql_where) = txn.sparql_where.as_ref() {
            if !sparql_where.using_default_graph_iris.is_empty() {
                sparql_where
                    .using_default_graph_iris
                    .iter()
                    .map(std::string::String::as_str)
                    .collect()
            } else if let Some(with) = sparql_where.with_graph_iri.as_deref() {
                vec![with]
            } else {
                Vec::new()
            }
        } else if let Some(iris) = txn.update_where_default_graph_iris.as_deref() {
            iris.iter().map(std::string::String::as_str).collect()
        } else {
            Vec::new()
        };

    // Resolve IRI -> graph id, preferring the snapshot registry with a binary-store fallback.
    let binary_store = ledger_binary_store(ledger);
    let graph_names = HeadGraphNames::new(&ledger.snapshot.graph_registry, binary_store.as_deref());

    // A WHERE-dataset reference (`USING`, `USING NAMED`, `WITH`, JSON-LD
    // `from` / `fromNamed` / `graph`) resolves in this ledger through the table
    // a query's FROM uses: the ledger's own address in any spelling names its
    // default graph, `L#config` or its URN the config graph, and a registered
    // IRI its graph. A graph the ledger does not have is `None`: it contributes
    // nothing (SPARQL 1.1 Update §3.1.3, Query §13.2), so a WHERE over it binds
    // nothing. That includes an IRI that also reads as another ledger's
    // address (`urn:g1`, `ex:g`): it is a graph IRI too, and one this ledger
    // has no graph under. Only a definite address of another ledger (`other`,
    // no scheme), or a time pin, is a caller error: the WHERE reads this
    // ledger as it stands.
    let target_ledger = &ledger.snapshot.ledger_id;
    let where_graph = |iri: &str| -> Result<Option<GraphId>> {
        let member = MemberRef::parse(iri)
            .map_err(|e| TransactError::Parse(format!("WHERE dataset graph <{iri}>: {e}")))?;
        if member.address().is_some_and(|a| a.at().is_some()) {
            return Err(TransactError::Parse(format!(
                "WHERE dataset graph <{iri}> pins a time, but an update reads the ledger \
                 as it stands; drop the pin"
            )));
        }
        match TargetLedger::new(target_ledger, &graph_names).resolve(iri, &member, false) {
            Ok(graph) => Ok(Some(graph.g_id)),
            Err(
                TargetError::GraphNotFound(_) | TargetError::CrossLedger { also_iri: true, .. },
            ) => Ok(None),
            Err(TargetError::CrossLedger { named, .. }) => Err(TransactError::Parse(format!(
                "WHERE dataset graph <{iri}> names ledger '{named}', but an update's WHERE \
                 reads only its own ledger ('{target_ledger}')"
            ))),
            Err(other @ TargetError::OtherLedgersSystemGraph { .. }) => Err(TransactError::Parse(
                format!("WHERE dataset graph: {other}"),
            )),
        }
    };
    let where_default_g_ids: Vec<Option<GraphId>> = desired_where_default_graph_iris
        .iter()
        .map(|iri| where_graph(iri))
        .collect::<Result<_>>()?;

    // Base GraphDbRef is used to provide snapshot/overlay/time; dataset controls
    // active graphs. A single resolved default graph is the base; otherwise
    // g_id 0 is the base reference.
    let base_db = match where_default_g_ids.as_slice() {
        [Some(g_id)] => ledger.as_graph_db_ref(*g_id),
        _ => ledger.as_graph_db_ref(0),
    };

    // View-policy enforcement for the WHERE read. The transaction WHERE is a
    // read: it must see only the flakes the requesting identity may VIEW, so a
    // conditional match cannot probe data the identity can't read (e.g.
    // `INSERT { ?s :flag 1 } WHERE { ?s :secret ?v }` must bind nothing when
    // `:secret` is hidden). Modify-policy enforcement is separate and runs later
    // on the staged flakes; a modify-only/no-view-rules identity therefore reads
    // exactly what a plain query would (same enforcer, same default_allow). Pure
    // inserts have no WHERE and so are unaffected. Root policies skip filtering.
    let view_enforcer: Option<Arc<QueryPolicyEnforcer>> = view_policy
        .filter(|p| !p.wrapper().is_root())
        .map(|p| Arc::new(QueryPolicyEnforcer::new(Arc::new(p.clone()))));

    let make_graph_ref = |g_id: GraphId| -> fluree_db_query::GraphRef {
        let attached = live.and_then(|live| live.get(&g_id)).map(|attached| {
            let policy = match &view_enforcer {
                Some(enforcer) => Arc::new(enforcer.policy().clone()),
                None => Arc::new(PolicyContext::new(PolicyWrapper::root(), None)),
            };
            let enforcer = QueryPolicyEnforcer::new(policy);
            Arc::new(enforcer.with_attached(Some(Arc::clone(attached))))
        });
        match attached.as_ref().or(view_enforcer.as_ref()) {
            Some(enforcer) => fluree_db_query::GraphRef::with_policy(
                base_db.snapshot,
                g_id,
                base_db.overlay,
                base_db.t,
                base_db.snapshot.ledger_id.as_str(),
                Arc::clone(enforcer),
            ),
            None => fluree_db_query::GraphRef::new(
                base_db.snapshot,
                g_id,
                base_db.overlay,
                base_db.t,
                base_db.snapshot.ledger_id.as_str(),
            ),
        }
    };

    let composite_graph_key =
        |iri: &str| -> Arc<str> { format!("{}#{}", base_db.snapshot.ledger_id, iri).into() };

    // SPARQL 1.1 §13.2.1 (via Update §3.1.3): when the operation carries one
    // or more `USING NAMED` clauses but no plain `USING`, the WHERE dataset's
    // default graph is EMPTY — "if there is no FROM clause, but there is one
    // or more FROM NAMED, then the dataset includes an empty graph for the
    // default graph". A `WITH` clause, if given, is likewise ignored for the
    // WHERE clause whenever any USING/USING NAMED is present (§3.1.3). Without
    // this, default-graph selection fell through to the ledger's REAL default
    // graph (g_id 0), so `DELETE { ?s ?p ?o } USING NAMED <h> WHERE
    // { ?s ?p ?o }` matched — and deleted — the entire default graph. An
    // empty default-graph list makes default-scope scans iterate zero members
    // (`ActiveGraphs::Many([])`) and bind nothing. Named-graph visibility is
    // unaffected (built below from the USING NAMED set).
    let where_default_is_empty = txn.sparql_where.as_ref().is_some_and(|w| {
        w.using_default_graph_iris.is_empty() && !w.using_named_graph_iris.is_empty()
    });

    // With no `USING`/`WITH`/`from`, the WHERE reads the ledger's default
    // graph. Otherwise the default graph is the union of the named graphs that
    // exist, so one that does not contributes nothing (SPARQL 1.1 Update
    // §3.1.3, Query §13.2) and a lone one leaves the default graph EMPTY.
    // Falling back to g_id 0 instead made `DELETE { ?s ?p ?o } USING <typo>
    // WHERE { ?s ?p ?o }` delete the ledger's whole default graph. The ledger's
    // own address is the default graph in either branch (a multi-USING used to
    // drop it).
    let mut runtime_dataset = if where_default_is_empty {
        fluree_db_query::DataSet::new()
    } else if desired_where_default_graph_iris.is_empty() {
        fluree_db_query::DataSet::new().with_default_graph(make_graph_ref(base_db.g_id))
    } else {
        where_default_g_ids
            .iter()
            .flatten()
            .fold(fluree_db_query::DataSet::new(), |ds, &g_id| {
                ds.with_default_graph(make_graph_ref(g_id))
            })
    };

    // Prefer snapshot GraphRegistry, but also include binary-store graph entries as a fallback.
    // This mirrors the query path's safety fallback when registry is temporarily missing entries.
    //
    // Named-graph visibility restrictions:
    // - SPARQL UPDATE `USING NAMED <iri>` restricts WHERE-visible named graphs to that one graph
    // - JSON-LD update `fromNamed` restricts WHERE-visible named graphs to the provided set,
    //   optionally providing dataset-local aliases for `["graph", "<alias>", ...]` patterns.
    let allowed_named_graphs: Option<Vec<(String, Option<String>)>> =
        if let Some(w) = txn.sparql_where.as_ref() {
            // SPARQL UPDATE dataset scoping. A `USING` / `USING NAMED` clause
            // defines the WHERE dataset EXACTLY (SPARQL 1.1 §3.1.3): the
            // WHERE-visible named graphs are precisely the `USING NAMED` set,
            // which is EMPTY when only a plain `USING <g>` is given. So an
            // explicit `GRAPH <g>` block inside the WHERE addresses a named
            // graph that is not in the dataset and matches nothing — "the GRAPH
            // clause does not override the USING clause" (W3C
            // dawg-delete-using-02a/06a; #1441). Selecting all registered named
            // graphs here (the `None` fallback below) is what over-deleted: the
            // `GRAPH <g2>` probe reached g2 despite `USING <g3>`.
            //
            // `None` is returned ONLY when there is no `USING`/`USING NAMED`
            // clause at all, so the ambient graph-store dataset (every
            // registered named graph) applies — the case a plain
            // `DELETE WHERE { GRAPH <g> { .. } }` (no USING) relies on. That
            // no-USING path stays byte-identical to before.
            if w.using_default_graph_iris.is_empty() && w.using_named_graph_iris.is_empty() {
                None
            } else {
                Some(
                    w.using_named_graph_iris
                        .iter()
                        .map(|iri| (iri.clone(), None))
                        .collect(),
                )
            }
        } else {
            txn.update_where_named_graphs
                .as_ref()
                .map(|v| v.iter().map(|g| (g.iri.clone(), g.alias.clone())).collect())
        };

    // Each graph is enumerable by `GRAPH ?g` under exactly one name. Its
    // composite `<ledger_id>#<graph_iri>` key (the syntax used to reference a
    // named graph as a queryable graph source) and any `fromNamed` alias are
    // addressable by `GRAPH <name>` only: were they enumerable, every match
    // would bind `?g` once per name, and a `GRAPH ?g` template would write to
    // a graph named after the alias.
    // (name, g_id, enumerable, canonical IRI), first entry per name wins.
    let mut named: Vec<(Arc<str>, GraphId, bool, Arc<str>)> = Vec::new();
    if let Some(allowlist) = allowed_named_graphs {
        let mut members: Vec<(String, Option<String>, GraphId)> = Vec::new();
        for (iri, alias) in allowlist {
            if let Some(g_id) = where_graph(&iri)? {
                members.push((iri, alias, g_id));
            }
        }
        refuse_alias_naming_another_member(
            &members,
            &TargetLedger::new(target_ledger, &graph_names),
        )?;
        // Two names of one graph (`USING NAMED <g> USING NAMED <L#g>`) are one
        // member: `GRAPH ?g` lists it once, under the first name, and the
        // second is one more name of it.
        let mut listed: HashSet<GraphId> = HashSet::new();
        for (iri, alias, g_id) in members {
            // Explicitly listed, so enumerable even when reserved.
            let enumerable = listed.insert(g_id);
            let composite = composite_graph_key(&iri);
            let iri: Arc<str> = iri.into();
            named.push((iri.clone(), g_id, enumerable, iri.clone()));
            named.push((composite, g_id, false, iri.clone()));
            if let Some(alias) = alias {
                named.push((alias.into(), g_id, false, iri));
            }
        }
        // A where node's `"@graph": "default"` reads the default graph as
        // `GRAPH <urn:default>`, which a restricting `fromNamed` does not
        // take away.
        if txn.update_where_names_ledger_default
            && !named
                .iter()
                .any(|(name, ..)| name.as_ref() == fluree_db_core::DEFAULT_GRAPH_IRI)
        {
            let name: Arc<str> = fluree_db_core::DEFAULT_GRAPH_IRI.into();
            named.push((name.clone(), 0, false, name));
        }
    } else {
        // The ambient graph store: every graph of the ledger, each listed by
        // `GRAPH ?g` under the name that reads it back in any graph position
        // (its IRI, or `L#<iri>` for a graph registered under the ledger's own
        // address, which a graph position reads as the default graph). Any
        // other `GRAPH <iri>` (the ledger's own address, `L#<g>`, in any
        // spelling) resolves through the ledger's graph-position table: see
        // the name resolver below. Reserved system graphs (txn-meta, config)
        // stay addressable by their full IRI — config maintenance reads
        // `GRAPH <…#config>` in an update's WHERE — but, as on the query side,
        // are never enumerated.
        let binary_entries = binary_store
            .as_ref()
            .map(|store| store.graph_entries())
            .unwrap_or_default();
        let target = TargetLedger::new(target_ledger, &graph_names);
        let registry = &ledger.snapshot.graph_registry;
        for (g_id, iri) in registry
            .iter_entries()
            .chain(binary_entries)
            .filter(|(g_id, _)| !registry.is_dropped(*g_id))
        {
            // A graph no name reads back is not listed.
            let Some(name) = target.enumeration_name(iri, g_id) else {
                continue;
            };
            let name: Arc<str> = name.as_ref().into();
            named.push((name.clone(), g_id, g_id >= FIRST_USER_GRAPH_ID, name));
        }
        // The default graph, under the ledger's own id.
        let default_name: Arc<str> = target_ledger.as_str().into();
        named.push((default_name.clone(), DEFAULT_GRAPH_ID, false, default_name));
    }
    let mut seen_named_keys: HashSet<Arc<str>> = HashSet::new();
    let mut graph_aliases: HashMap<Arc<str>, Arc<str>> = HashMap::new();
    let mut name_of_graph: HashMap<GraphId, Arc<str>> = HashMap::new();
    // The graph each `GRAPH <name>` reads, for the witness rule.
    let mut named_reads: HashMap<Arc<str>, GraphId> = HashMap::new();
    for (name, g_id, enumerable, canonical) in named {
        if !seen_named_keys.insert(name.clone()) {
            continue;
        }
        name_of_graph.entry(g_id).or_insert_with(|| name.clone());
        named_reads.insert(name.clone(), g_id);
        runtime_dataset = if enumerable {
            runtime_dataset.with_named_graph(name, make_graph_ref(g_id))
        } else {
            if name != canonical {
                graph_aliases.insert(name.clone(), canonical);
            }
            runtime_dataset.with_named_graph_alias(name, make_graph_ref(g_id))
        };
    }
    // `GRAPH <iri>` in the WHERE reads what the ledger's graph-position table
    // reads for `iri`, the table its templates write through, when the
    // dataset holds that graph: every graph of the ambient graph store, or the
    // `USING NAMED` / `fromNamed` graphs, whichever spelling named them
    // (`L#<g>` and `<g>`, `L` and `L:main`). A graph outside a restricted
    // dataset stays outside it: `name_of_graph` holds only the graphs above.
    {
        let graph_names = &graph_names;
        runtime_dataset = runtime_dataset.with_name_resolver(move |name: &str| {
            match TargetLedger::new(target_ledger, graph_names).graph_position(name) {
                GraphPosition::Default => name_of_graph.get(&DEFAULT_GRAPH_ID).cloned(),
                GraphPosition::Registered { g_id, .. } => name_of_graph.get(&g_id).cloned(),
                GraphPosition::New(_)
                | GraphPosition::NotAGraph
                | GraphPosition::OtherLedgersSystemGraph(_) => None,
            }
        });
    }
    // Each `GRAPH <name>` the WHERE spells reads its graph by the key the
    // dataset holds it under, resolved here once rather than at every lookup.
    fluree_db_query::ir::rename_pattern_graphs(&mut query_patterns, &mut |name| {
        runtime_dataset
            .member_name(name)
            .filter(|member| member.as_ref() != name)
    });
    // A DELETE WHERE's collections alone read compact lists as RDF, and the
    // lists they match are deleted whole (`crate::matched_lists::MatchedLists`).
    // A ledger of RDF lists stores the cells they match.
    let mut matched_lists = None;
    if compact_lists && !txn.collection_cells.is_empty() {
        if let Some(view) =
            fluree_db_query::list_view::view_for(base_db.snapshot, base_db.overlay, None)?
        {
            query_patterns = fluree_db_query::list_view::rewrite_cells(
                query_patterns,
                &txn.collection_cells,
                &view,
                &|iri| ledger.snapshot.encode_iri(iri),
            );
            matched_lists = Some(crate::matched_lists::MatchedLists::new(view));
        }
    }

    // Which DELETE templates a WHERE triple witnesses, and whether the
    // ledger can hold a list position at all: together they decide which
    // retractions need no read (see `DeleteResolver`).
    //
    // Graphs compare as the ledger graph ids the dataset above reads: its
    // default graph when that is one ledger graph, and `named_reads` for
    // `GRAPH <name>`. The default graph is the ledger's own with no
    // `USING`/`WITH`/`from`, and otherwise the one graph those name resolves
    // to (`resolve_where_default_graph`, where the ledger's own address is its
    // default graph). An empty default graph (`USING NAMED` alone, or a graph
    // that does not exist) or a union of several witnesses nothing.
    let where_default = if where_default_is_empty {
        None
    } else if desired_where_default_graph_iris.is_empty() {
        Some(base_db.g_id)
    } else {
        match where_default_g_ids.as_slice() {
            [Some(g_id)] => Some(*g_id),
            _ => None,
        }
    };
    let read = |iri: &str| named_reads.get(iri).copied();
    let written = |iri: &str| graph_names.graph_id(iri);
    let (witnessed, replaced) = {
        let (deletes, inserts) = (&txn.delete_templates, &txn.insert_templates);
        let cx = WitnessContext {
            default: where_default,
            read: &read,
            written: &written,
        };
        let witnessed = witnessed_templates(&query_patterns, deletes, &cx);
        let replaced = live.map(|_| only_deleted(&query_patterns, deletes, inserts, &cx));
        (witnessed, replaced)
    };
    if let Some(replaced) = replaced {
        fluree_db_query::lookup::refuse_live(
            &mut query_patterns,
            replaced,
            base_db,
            &runtime_dataset,
            txn.unmatched_optional,
        )
        .await
        .map_err(TransactError::Query)?;
    }
    let list_free = ListFree::check(ledger);
    if witnessed.iter().any(|w| *w) {
        stamp_fast_path(
            DELETE_WITNESSED_SITE,
            if list_free.is_some() {
                FastPathOutcome::Proceed
            } else {
                FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
            },
        );
    }
    let mut resolver = DeleteResolver::new(ledger, list_free);
    let mut resolve_stats = ResolveStats::default();
    // Under a non-root policy, intents that name no stored fact still go to
    // the modify-policy check (see `stage_with_graph_delta`).
    let collect_unmatched = view_policy.is_some_and(|p| !p.wrapper().is_root());
    let mut unmatched_intents: Vec<Flake> = Vec::new();
    generator.set_graph_aliases(graph_aliases);

    // Open the streaming WHERE cursor. For empty patterns it emits one
    // empty-schema/empty-len batch then EOF, mirroring the eager API's
    // `vec![Batch::empty(...)]` behavior.
    let mut cursor = fluree_db_query::execute_where_streaming(
        base_db,
        &txn.vars,
        &query_patterns,
        Some(&runtime_dataset),
        txn.unmatched_optional,
    )
    .await
    .map_err(TransactError::Query)?;

    let mut total_binding_rows: u64 = 0;
    let mut retraction_count: usize = 0;
    let mut assertion_count: usize = 0;
    let mut relationship_edges = RelationshipEdges::new(txn);

    while let Some(batch) = cursor.next_batch().await.map_err(TransactError::Query)? {
        // Blank nodes in INSERT templates are fresh per WHERE solution
        // (SPARQL 1.1 Update §3.1.3); give this batch its global solution
        // offset so retractions and assertions of the same row agree.
        generator.set_solution_base(total_binding_rows);
        total_binding_rows += batch.len() as u64;

        // Per-batch shape: project → materialize in place → generate →
        // hydrate (retractions only) → push. Batch drops at end of iter.
        let batch = batch.project_owned(template_vars);
        let batch = materialize_encoded_bindings_for_txn(ledger, base_db.g_id, batch)?;

        // Per-batch `delete_gen` span. Nested under `where_exec`. Fields:
        // `template_count` (stable per txn), `retraction_count` (per-batch
        // generated count, recorded deferred).
        let delete_span = tracing::debug_span!(
            "delete_gen",
            template_count = txn.delete_templates.len(),
            retraction_count = tracing::field::Empty,
        );
        let intents = {
            let _g = delete_span.enter();
            let intents = match relationship_edges.as_mut() {
                Some(edges) => generator.generate_retract_intents_noting(
                    &txn.delete_templates,
                    &witnessed,
                    &batch,
                    |template, flake| edges.note(template, flake),
                )?,
                None => {
                    generator.generate_retract_intents(&txn.delete_templates, &witnessed, &batch)?
                }
            };
            route_var_graphs(
                ledger,
                generator.written_graphs(),
                fixed_graph_iris,
                reverse_graph,
            )?;
            match matched_lists.as_mut() {
                Some(lists) => lists.take_deletes(intents),
                None => intents,
            }
        };
        // Resolve BEFORE push (see the doc comment above).
        let routing: &HashMap<Sid, GraphId> = reverse_graph;
        let (retractions, stats) = resolver
            .resolve(
                intents,
                |f| resolve_flake_graph_id(f, routing),
                collect_unmatched.then_some(&mut unmatched_intents),
            )
            .instrument(delete_span.clone())
            .await?;
        delete_span.record("retraction_count", retractions.len() as u64);
        resolve_stats.add(stats);
        retraction_count += retractions.len();
        acc.push_retractions(retractions);

        if !pure_delete {
            // Per-batch `insert_gen` span. Nested under `where_exec`.
            let insert_span = tracing::debug_span!(
                "insert_gen",
                template_count = txn.insert_templates.len(),
                assertion_count = tracing::field::Empty,
            );
            let assertions = {
                let _g = insert_span.enter();
                let mut a = generator.generate_assertions(&txn.insert_templates, &batch)?;
                route_var_graphs(
                    ledger,
                    generator.written_graphs(),
                    fixed_graph_iris,
                    reverse_graph,
                )?;
                if let Some(edits) = list_edits.as_deref_mut() {
                    a = edits.divert_assertions(a);
                }
                insert_span.record("assertion_count", a.len() as u64);
                a
            };
            assertion_count += assertions.len();
            acc.push_assertions(assertions);
        }
    }
    cursor.close();

    if !txn.delete_templates.is_empty() {
        tracing::debug!(
            witnessed = resolve_stats.witnessed,
            enriched = resolve_stats.enriched,
            matched = resolve_stats.matched,
            phantom_intents = resolve_stats.phantom_intents,
            slot_reads = resolve_stats.slot_reads,
            point_reads = resolve_stats.point_reads,
            "delete intent resolution"
        );
    }

    Ok(WhereStreamStats {
        total_binding_rows,
        retraction_count,
        assertion_count,
        unmatched_intents,
        matched_lists,
        relationship_edges: relationship_edges
            .map(RelationshipEdges::finish)
            .unwrap_or_default(),
    })
}

/// Lower a stored SPARQL WHERE clause (from SPARQL UPDATE) into query patterns.
///
/// This constructs a synthetic `SELECT * WHERE { ... }` query so we can reuse the
/// existing SPARQL lowering pipeline (which already supports subqueries + aggregates)
/// and keep one execution path in `fluree-db-query`.
fn lower_sparql_where_patterns(
    sparql_where: &crate::ir::SparqlWhereClause,
    encoder: &fluree_db_core::LedgerSnapshot,
    vars: &mut VarRegistry,
) -> Result<Vec<Pattern>> {
    // Propagate the original parsed span so lowering errors report helpful locations.
    let span = sparql_where.pattern.span();
    let where_clause = SparqlWhereClauseAst::new(sparql_where.pattern.clone(), true, span);
    let select = SelectClause::star(span);
    let modifiers = SolutionModifiers::new();
    let select_query = SelectQuery::new(select, where_clause, modifiers, span);
    let ast = SparqlAst::new(
        sparql_where.prologue.clone(),
        SparqlQueryBody::Select(select_query),
        span,
    );

    lower_sparql(&ast, encoder, vars)
        .map(|pq| pq.patterns)
        .map_err(Into::into)
}

/// Materialize any late-materialized (`Binding::Encoded*`) values in a WHERE-result batch.
///
/// Transaction flake generation (`FlakeGenerator`) expects concrete `Binding::Sid` and
/// `Binding::Lit` values, and will error on encoded bindings.
///
/// This consumes `batch` by value and rewrites encoded bindings in place. Two
/// short-circuits keep the steady state cheap:
///
/// - If no binary store is configured, encoded bindings cannot appear and the
///   batch is returned as-is.
/// - Per column: a one-pass scan checks whether the column contains any
///   `Encoded*` variant. Already-concrete columns are left untouched (no
///   per-binding clone, no Vec reallocation). Only columns that need it pay
///   for in-place rewriting.
///
/// `g_id` is the WHERE's default graph. NUM_BIG arena handles are numbered per
/// graph, so decoding a `USING <g>` row through graph 0 reads another value.
fn materialize_encoded_bindings_for_txn(
    ledger: &LedgerState,
    g_id: GraphId,
    batch: Batch,
) -> Result<Batch> {
    if batch.is_empty() {
        return Ok(batch);
    }

    // If no binary store is present, encoded bindings should not appear.
    let Some(te) = &ledger.binary_store else {
        return Ok(batch);
    };
    let Ok(store) = Arc::clone(&te.0).downcast::<fluree_db_binary_index::BinaryIndexStore>() else {
        return Ok(batch);
    };

    // The view the WHERE's scans bind ids from: a subject or string minted
    // since the last index is named by the dictionary novelty alone.
    let gv = fluree_db_binary_index::BinaryGraphView::with_novelty(
        Arc::clone(&store),
        g_id,
        Some(Arc::clone(&ledger.dict_novelty)),
    )
    .with_namespaces(ledger.snapshot.shared_namespaces());

    let (schema, mut columns, len) = batch.into_parts();

    for col in &mut columns {
        if !column_needs_materialization(col) {
            continue;
        }
        for b in col.iter_mut() {
            materialize_one_binding(b, ledger, &gv)?;
        }
    }

    // Use `from_parts` (not `Batch::new`) so the row count survives when
    // `columns` is empty — e.g. an `empty_schema_with_len(N)` batch produced
    // by `project_owned` against an all-literal template set must keep `N`
    // so flake generation fires once per WHERE solution row, not once total.
    Batch::from_parts(schema, columns, len).map_err(|e| TransactError::Query(e.into()))
}

/// True if any binding in `col` is an `Encoded*` variant requiring rewrite.
/// Tight loop with no allocation; `Encoded*` columns return early on first hit.
fn column_needs_materialization(col: &[Binding]) -> bool {
    col.iter().any(|b| {
        matches!(
            b,
            Binding::EncodedSid { .. } | Binding::EncodedPid { .. } | Binding::EncodedLit { .. }
        )
    })
}

/// Rewrite a single `Binding` in place if it is an `Encoded*` variant.
/// Already-concrete bindings are left untouched (no clone).
fn materialize_one_binding(
    b: &mut Binding,
    ledger: &LedgerState,
    gv: &fluree_db_binary_index::BinaryGraphView,
) -> Result<()> {
    let store_ref = gv.store();
    match b {
        Binding::EncodedSid { s_id, .. } => {
            // The Sid the subject is stored under: re-encoding its IRI would
            // give an OVERFLOW subject the EMPTY code, which names no stored
            // fact for a retraction to match.
            let sid = gv.resolve_subject_sid(*s_id).map_err(|e| {
                TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                    "resolve_subject_sid: {e}"
                )))
            })?;
            *b = Binding::sid(sid);
        }
        Binding::EncodedPid { p_id } => {
            let iri = store_ref.resolve_predicate_iri(*p_id).ok_or_else(|| {
                TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                    "unknown predicate id: {p_id}"
                )))
            })?;
            let sid = ledger.snapshot.encode_iri(iri).ok_or_else(|| {
                TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                    "encode_iri returned None for predicate IRI: {iri}"
                )))
            })?;
            *b = Binding::sid(sid);
        }
        Binding::EncodedLit {
            o_kind,
            o_key,
            p_id,
            dt_id,
            lang_id,
            i_val,
            t,
            arena_g_id,
        } => {
            let (o_kind, o_key, p_id, dt_id, lang_id, i_val, t) =
                (*o_kind, *o_key, *p_id, *dt_id, *lang_id, *i_val, *t);
            let val = gv
                .decode_value_from_kind(o_kind, o_key, p_id, dt_id, lang_id, *arena_g_id)
                .map_err(|e| {
                    TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                        "decode_value_from_kind: {e}"
                    )))
                })?;
            match val {
                FlakeValue::Ref(sid) => {
                    *b = Binding::sid(sid);
                }
                other => {
                    let dt_sid = store_ref
                        .resolve_dt_id_sid_for_value(dt_id, &other)
                        .unwrap_or_else(|| Sid::new(0, ""));
                    let dt_iri = store_ref.sid_to_iri(&dt_sid).ok_or_else(|| {
                        TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                            "sid_to_iri failed: unknown namespace code {} for datatype {:?}",
                            dt_sid.namespace_code, dt_sid.name
                        )))
                    })?;
                    let dt = ledger.snapshot.encode_iri(&dt_iri).ok_or_else(|| {
                        TransactError::Query(fluree_db_query::QueryError::Internal(format!(
                            "encode_iri returned None for datatype IRI: {dt_iri}"
                        )))
                    })?;
                    let meta = store_ref.decode_meta(lang_id, i_val);
                    let dtc = meta
                        .as_ref()
                        .and_then(|m| m.lang.as_ref())
                        .map(|s| {
                            fluree_db_core::DatatypeConstraint::LangTag(std::sync::Arc::from(
                                s.as_str(),
                            ))
                        })
                        .unwrap_or_else(|| fluree_db_core::DatatypeConstraint::Explicit(dt));
                    *b = Binding::Lit {
                        val: other,
                        dtc,
                        t: Some(t),
                        op: None,
                        p_id: Some(p_id),
                    };
                }
            }
        }
        // Already-concrete bindings need no rewrite.
        _ => {}
    }
    Ok(())
}

/// Lower UnresolvedPattern list to Pattern list
///
/// This converts string IRIs to encoded Sids using the database, and assigns
/// VarIds to variables using the provided VarRegistry (shared with INSERT/DELETE).
fn lower_where_patterns(
    patterns: &[UnresolvedPattern],
    db: &fluree_db_core::LedgerSnapshot,
    vars: &mut VarRegistry,
) -> Result<Vec<Pattern>> {
    let mut pp_counter: u32 = 0;
    lower_unresolved_patterns(patterns, db, vars, &mut pp_counter)
        .map_err(|e| TransactError::Parse(format!("WHERE pattern lowering: {e}")))
}

/// Generate a unique transaction ID for blank node skolemization
pub fn generate_txn_id() -> String {
    use fluree_db_core::clock::SystemTime;
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{now:x}")
}

/// Convert a TemplateTerm to a Binding for VALUES clause
fn template_term_to_binding(term: &TemplateTerm) -> Result<Binding> {
    match term {
        TemplateTerm::Sid(sid) => Ok(Binding::sid(sid.clone())),
        TemplateTerm::Value(val) => {
            let dt = infer_datatype(val);
            Ok(Binding::lit(val.clone(), dt))
        }
        TemplateTerm::Var(_) => Err(TransactError::InvalidTerm(
            "Variables not allowed in VALUES data rows".to_string(),
        )),
        TemplateTerm::BlankNode(_) => Err(TransactError::InvalidTerm(
            "Blank nodes not allowed in VALUES data rows".to_string(),
        )),
        TemplateTerm::TripleTerm(_) => Err(TransactError::InvalidTerm(
            "Triple terms not allowed in VALUES data rows".to_string(),
        )),
    }
}

/// Convert InlineValues to Pattern::Values
fn inline_values_to_pattern(
    values: &InlineValues,
    in_ledger_encoding: impl Fn(&Sid) -> Sid,
) -> Result<Pattern> {
    let vars = values.vars.clone();
    let rows: Result<Vec<Vec<Binding>>> = values
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| match (&cell.term, &cell.dtc) {
                    (TemplateTerm::Sid(sid), _) => Ok(Binding::sid(in_ledger_encoding(sid))),
                    // The language or datatype the value object named, which
                    // the value alone does not carry.
                    (TemplateTerm::Value(val), Some(DatatypeConstraint::LangTag(tag))) => {
                        Ok(Binding::lit_lang(val.clone(), tag.clone()))
                    }
                    (TemplateTerm::Value(val), Some(DatatypeConstraint::Explicit(dt))) => {
                        Ok(Binding::lit(val.clone(), in_ledger_encoding(dt)))
                    }
                    (other, _) => template_term_to_binding(other),
                })
                .collect()
        })
        .collect();
    Ok(Pattern::Values { vars, rows: rows? })
}

/// The slots an upsert replaces, grouped by `(subject, graph IRI)`.
///
/// **The replacement unit.** An upsert replaces every current value of each
/// `(graph, subject, predicate)` its payload names — all language tags and
/// all list positions together — with the payload's values. This is the
/// one place that decides that unit (`docs/transactions/upsert.md`).
///
/// Subjects are the payload's IRIs, plus its blank nodes when the skolem
/// scope is deterministic (`txn.opts.skolem_txn_id`: the upsert payload
/// scope, or a caller-supplied id). Such a blank node skolemizes to the same
/// Sid every time the same payload is upserted, so its stored values are
/// replaced like any other subject's and an identical refresh is a no-op. A
/// per-transaction scope mints fresh Sids that cannot have stored values,
/// so those are left out. Upsert has no WHERE, so its templates are
/// instantiated for exactly one solution, and `upsert_blank_subject` mints
/// the Sid that solution's assertions carry.
fn upsert_replacement_slots(
    txn: &Txn,
    generator: &mut FlakeGenerator<'_>,
) -> HashMap<(Sid, Option<Arc<str>>), Vec<Sid>> {
    let deterministic_blank_scope = txn.opts.skolem_txn_id.is_some();
    let mut subject_groups: HashMap<(Sid, Option<Arc<str>>), Vec<Sid>> = HashMap::new();
    for template in &txn.insert_templates {
        let graph = match &template.graph {
            TemplateGraph::Default => None,
            TemplateGraph::Iri(iri) => Some(Arc::clone(iri)),
            // Upsert payloads name their graphs; a graph variable has no
            // stored values to replace.
            TemplateGraph::Var(_) => continue,
        };
        let TemplateTerm::Sid(p) = &template.predicate else {
            continue;
        };
        let subject = match &template.subject {
            TemplateTerm::Sid(s) => s.clone(),
            TemplateTerm::BlankNode(label) if deterministic_blank_scope => {
                generator.upsert_blank_subject(label)
            }
            // Variables, and blank nodes minted fresh by this transaction.
            _ => continue,
        };
        subject_groups
            .entry((subject, graph))
            .or_default()
            .push(p.clone());
    }
    for predicates in subject_groups.values_mut() {
        predicates.sort_unstable();
        predicates.dedup();
    }
    subject_groups
}

/// The upsert wave: retract every current value of each slot the payload
/// names (see [`upsert_replacement_slots`]), read from storage by
/// [`CurrentFacts`] so each retraction is a stored fact — language tag,
/// list position and all. The payload's assertions cancel the retractions
/// of values it restates, so an identical refresh commits nothing.
///
/// Subjects absent from both the persisted subject dictionary and novelty
/// are skipped without any read: they cannot have values. Bulk upserts of
/// new entities are exactly that shape, and the check is two dictionary
/// probes per subject plus a dictionary-novelty probe (#1549).
///
/// Retractions carry the graph Sid of the payload's graph, so they cancel
/// the payload's assertions in that graph.
async fn generate_upsert_deletions(
    ledger: &LedgerState,
    txn: &Txn,
    new_t: i64,
    graph_sids: &HashMap<String, Sid>,
    generator: &mut FlakeGenerator<'_>,
) -> Result<Vec<Retraction>> {
    use fluree_db_query::BinaryRangeProvider;

    let subject_groups = upsert_replacement_slots(txn, generator);
    if subject_groups.is_empty() {
        return Ok(Vec::new());
    }

    let binary_store = ledger
        .snapshot
        .range_provider
        .as_ref()
        .and_then(|rp| rp.as_any().downcast_ref::<BinaryRangeProvider>())
        .map(|brp| Arc::clone(brp.store()));

    // Ledger graph id per graph IRI. None in the value position means the
    // graph is not yet in the ledger registry (new graph in this txn), so
    // there cannot be existing values.
    let ledger_g_for_txn_g: HashMap<Option<Arc<str>>, Option<fluree_db_core::GraphId>> =
        subject_groups
            .keys()
            .map(|(_, graph)| graph.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .map(|graph| {
                let ledger_g = match &graph {
                    None => Some(0),
                    Some(iri) => ledger.snapshot.graph_registry.assigned_graph_id(iri),
                };
                (graph, ledger_g)
            })
            .collect();

    // Novelty presence is decided per subject, and only for a subject that
    // misses the base dictionary (see the skip below): see
    // [`dictionary_rules_out`] and [`novelty_seek_finds_subject`].
    //
    // Genesis, or nothing indexed yet: novelty is the only place a subject
    // can exist, so the presence check below is authoritative on its own.
    //
    // The `t == 0` conjunct mirrors `fluree_db_core::range`, which treats a
    // missing range provider as an empty index only at genesis and errors
    // otherwise ("binary-only db has no range_provider attached"). A binary
    // store that fails to load is non-fatal in the ledger manager, which
    // leaves an indexed ledger (`t > 0`) with no provider attached; subjects
    // there DO have base rows we cannot see, so absence must stay
    // undecidable and the read must run — that path surfaces the load
    // failure instead of silently skipping every retraction.
    let base_index_absent = ledger.snapshot.range_provider.is_none() && ledger.snapshot.t == 0;
    let can_decide_absence = binary_store.is_some() || base_index_absent;

    // Persisted presence: the subject reverse dictionary is authoritative
    // under canonical namespace encoding (see `fluree_db_core::ns_encoding`)
    // — a miss on both the (ns_code, suffix) key and the full-IRI key means
    // the subject has no rows in the base index. Lookup errors fall back to
    // "present" so the read surfaces the real failure.
    let subject_in_base = |subject: &Sid| -> bool {
        let Some(store) = binary_store.as_deref() else {
            // Only reachable under `base_index_absent` (the caller gates on
            // `can_decide_absence`): there is no base index, so no subject has
            // rows in one. Novelty presence decides.
            return false;
        };
        if !matches!(
            store.find_subject_id_by_parts(subject.namespace_code, &subject.name),
            Ok(None)
        ) {
            return true;
        }
        // Resolve the subject IRI so the store's full-IRI lookup can run.
        //
        // A namespace code the pre-transaction snapshot cannot decode was
        // minted by this transaction, so it provably names no base-index row —
        // report absent rather than failing open. The store's own namespace
        // table is no help as a fallback: it is a subset of the snapshot's (the
        // index root is a materialized cache at `index_t`, and
        // `ns_helpers::sync_store_and_snapshot_ns` reconciles its codes back
        // into the snapshot on load), so it can never decode a code the
        // snapshot could not.
        //
        // Reporting "present" here instead defeats the skip for every IRI shape
        // that mints a namespace per subject — `MostGranular` splits
        // `urn:…:<id>:r:<sig>` at the last `:` — sending each one down a
        // per-(subject, predicate) read. Novelty presence is still checked by
        // the caller, so a subject that exists only in unindexed commits is
        // never wrongly skipped.
        match ledger.snapshot.decode_sid(subject) {
            Some(iri) => !matches!(
                store.find_subject_id_after_parts_miss(subject.namespace_code, &subject.name, &iri),
                Ok(None)
            ),
            None => false,
        }
    };

    let mut slots: Vec<Slot> = Vec::new();
    let mut skipped_subjects = 0usize;
    // Skipped with no read of novelty: what keeps an upsert of new subjects
    // flat in the novelty a ledger holds.
    let mut ruled_out_by_dictionary = 0usize;

    for ((subject, graph_id), predicates) in &subject_groups {
        let ledger_g_id: Option<fluree_db_core::GraphId> =
            ledger_g_for_txn_g.get(graph_id).copied().flatten();

        // Retraction flakes carry the graph Sid (flake.g). Resolved before any
        // skip so broken graph wiring still surfaces as an error.
        let graph_sid: Option<Sid> = match graph_id {
            None => None,
            Some(iri) => Some(graph_sids.get(&**iri).cloned().ok_or_else(|| {
                TransactError::FlakeGeneration(format!(
                    "upsert deletion generation references graph <{iri}> with no graph Sid; \
                     this indicates a bug in graph wiring"
                ))
            })?),
        };

        // Named graph not yet in the ledger registry: nothing to retract.
        if graph_id.is_some() && ledger_g_id.is_none() {
            continue;
        }
        let effective_g_id = ledger_g_id.unwrap_or(0);

        // Skip subjects with no persisted or novelty presence entirely. The
        // base dictionary is a point probe, so it is consulted first.
        if can_decide_absence && !subject_in_base(subject) {
            if dictionary_rules_out(ledger, subject) {
                ruled_out_by_dictionary += 1;
                skipped_subjects += 1;
                continue;
            }
            if !novelty_seek_finds_subject(ledger, effective_g_id, subject) {
                skipped_subjects += 1;
                continue;
            }
        }

        slots.extend(predicates.iter().map(|p| Slot {
            g_id: effective_g_id,
            g_sid: graph_sid.clone(),
            s: subject.clone(),
            p: p.clone(),
        }));
    }

    // `pattern_queries` keeps its name: it counts slot reads.
    tracing::debug!(
        subject_count = subject_groups.len(),
        skipped_subjects,
        ruled_out_by_dictionary,
        pattern_queries = slots.len(),
        "upsert deletion subject pre-check"
    );

    let facts = CurrentFacts::new(ledger).of_slots(&slots).await?;
    Ok(facts
        .into_iter()
        .flatten()
        .map(|fact| fact.retract(new_t))
        .collect())
}

/// Per-graph SHACL policy — how a specific graph's violations should be
/// treated at transaction time.
///
/// Absence from the policy map passed to [`validate_view_with_shacl`] means
/// the graph is **disabled** (shapes do not fire for subjects in that graph).
/// Presence with `mode = Reject` means violations cause the transaction to
/// fail; `mode = Warn` means violations are returned for the caller to log.
#[cfg(feature = "shacl")]
#[derive(Debug, Clone)]
pub struct ShaclGraphPolicy {
    pub mode: fluree_db_core::ledger_config::ValidationMode,
    /// The graph's `f:additionalDataSource` graphs, read with it when its
    /// nodes are checked.
    pub additional_data_g_ids: Vec<GraphId>,
}

/// Outcome of a staged SHACL validation, split by mode so the caller can
/// apply warn (log-and-continue) vs reject (propagate as error) per graph.
#[cfg(feature = "shacl")]
#[derive(Debug, Default)]
pub struct ShaclValidationOutcome {
    /// Violations from graphs in `Reject` mode. Non-empty → transaction fails.
    pub reject_violations: Vec<fluree_db_shacl::ValidationResult>,
    /// Violations from graphs in `Warn` mode. The caller should log these.
    pub warn_violations: Vec<fluree_db_shacl::ValidationResult>,
}

#[cfg(feature = "shacl")]
impl ShaclValidationOutcome {
    pub fn conforms(&self) -> bool {
        self.reject_violations.is_empty() && self.warn_violations.is_empty()
    }
}

/// Validate a staged [`StagedLedger`] against SHACL shapes, each focus node
/// in the graph staging routed its flakes to.
///
/// `per_graph_policy` names the graphs that participate: only graphs in the
/// map are validated, each in the mode the map gives it. Graphs absent from
/// the map are skipped, so an empty map validates nothing.
///
/// Returns a [`ShaclValidationOutcome`] split into reject / warn buckets.
/// The caller decides whether to propagate an error, log warnings, or both.
///
/// `staged_table` is the namespace table the staged flakes are encoded
/// against: the snapshot's, plus the namespaces the write registers. Every
/// focus node is validated through the snapshot as the write sees it
/// ([`fluree_db_core::LedgerSnapshot::with_uncommitted_namespaces`]), so a
/// constraint names a term the write introduces as it names any other.
#[cfg(feature = "shacl")]
#[allow(clippy::too_many_arguments)]
pub async fn validate_view_with_shacl(
    view: &StagedLedger,
    shacl_cache: std::sync::Arc<ShaclCache>,
    hierarchy: Option<fluree_db_core::SchemaHierarchy>,
    tracker: Option<&fluree_db_core::Tracker>,
    per_graph_policy: &HashMap<GraphId, ShaclGraphPolicy>,
    membership_g_ids: &[GraphId],
    cross_ledger: Option<fluree_db_shacl::CrossLedgerMembership<'_>>,
    staged_table: &fluree_db_core::NamespaceTable,
) -> Result<ShaclValidationOutcome> {
    // Fast path: no shapes or no participating graph, nothing to validate.
    if shacl_cache.is_empty() || per_graph_policy.is_empty() {
        return Ok(ShaclValidationOutcome::default());
    }

    // `membership_g_ids` (the `f:shapesSource` graph[s]) are unioned into
    // `sh:class` value-membership resolution so a shared value-set vocabulary
    // can live alongside the shapes rather than in each data graph.
    // `cross_ledger_db` is a live handle into a model ledger holding the
    // controlled vocabulary (cross-ledger `f:shapesSource`), consulted on
    // demand for `sh:class` membership.
    // An `sh:sparql` constraint that cannot run is recorded with its shape's
    // severity (the outermost reporting shape's, when its shape is checked as
    // a nested shape) rather than raised, so severity and the graph's mode
    // apply to it as they do to a result (below).
    let constraint_failures = std::sync::Arc::new(fluree_db_shacl::ConstraintFailures::default());
    let additional_data_g_ids = per_graph_policy
        .iter()
        .map(|(g_id, policy)| (*g_id, policy.additional_data_g_ids.clone()))
        .collect();
    let engine = ShaclEngine::from_shared_cache(shacl_cache, hierarchy)
        .with_membership_graphs(membership_g_ids.to_vec())
        .with_additional_data_graphs(additional_data_g_ids)
        .with_constraint_failures(std::sync::Arc::clone(&constraint_failures));
    let enabled_graphs: HashSet<GraphId> = per_graph_policy.keys().copied().collect();
    let report = validate_staged_nodes(
        view,
        &engine,
        tracker,
        &enabled_graphs,
        cross_ledger,
        staged_table,
    )
    .await?;

    // A graph's validation mode: the participating graph's, and Reject for a
    // result tagged with no graph.
    let mode_of = |g_id: Option<GraphId>| {
        g_id.and_then(|g_id| per_graph_policy.get(&g_id))
            .map_or(fluree_db_core::ledger_config::ValidationMode::Reject, |p| {
                p.mode
            })
    };

    // A constraint that cannot run, on a Violation shape in a Reject-mode
    // graph, fails the transaction with the constraint's error (fail closed);
    // on a Warning or Info shape, or in a Warn-mode graph, it is logged and
    // the transaction goes on, as a result there would.
    let failures = constraint_failures.take();
    if let Some((failure, _)) = failures.iter().find(|(failure, _)| {
        failure.severity == fluree_db_shacl::Severity::Violation
            && matches!(
                mode_of(Some(failure.graph_id)),
                fluree_db_core::ledger_config::ValidationMode::Reject
            )
    }) {
        return Err(failure.clone().into_error().into());
    }
    for (failure, focus_nodes) in failures {
        tracing::warn!(
            constraint = %failure.constraint,
            severity = ?failure.severity,
            graph = failure.graph_id,
            focus_nodes,
            message = %failure.message,
            "sh:sparql constraint could not run (non-violation severity or warn-mode graph, continuing)"
        );
    }

    // Split violations by the graph's configured mode. `graph_id` on each
    // result was tagged during the per-graph loop in validate_staged_nodes.
    let mut outcome = ShaclValidationOutcome::default();
    for r in report.results {
        if r.severity != fluree_db_shacl::Severity::Violation {
            continue;
        }
        let mode = mode_of(r.graph_id);
        match mode {
            fluree_db_core::ledger_config::ValidationMode::Reject => {
                outcome.reject_violations.push(r);
            }
            fluree_db_core::ledger_config::ValidationMode::Warn => {
                outcome.warn_violations.push(r);
            }
        }
    }
    Ok(outcome)
}

/// Validate staged nodes against SHACL shapes, per graph.
///
/// Groups staged subjects by their graph and validates each group with a
/// `GraphDbRef` targeting the correct `g_id`. Shape *compilation* graph is
/// chosen upstream by `f:shapesSource` (see `apply_shacl_policy_to_staged_view`)
/// — this loop only drives per-graph *validation*. `sh:class` value membership
/// additionally consults the engine's `membership_g_ids` (the `f:shapesSource`
/// vocabulary graph[s]) unioned with each focus node's own data graph.
#[cfg(feature = "shacl")]
async fn validate_staged_nodes(
    view: &StagedLedger,
    engine: &ShaclEngine,
    tracker: Option<&fluree_db_core::Tracker>,
    enabled_graphs: &HashSet<GraphId>,
    cross_ledger: Option<fluree_db_shacl::CrossLedgerMembership<'_>>,
    staged_table: &fluree_db_core::NamespaceTable,
) -> Result<ValidationReport> {
    use fluree_vocab::namespaces::RDF;
    use fluree_vocab::rdf_names;

    // Fast path: no shapes means no validation work.
    if engine.cache().all_shapes().is_empty() {
        return Ok(ValidationReport::conforming());
    }

    if !view.has_staged() {
        return Ok(ValidationReport::conforming());
    }

    // Group staged focus nodes by graph. A subject may appear in multiple
    // graphs.
    //
    // Ref-objects of assert flakes are pulled in as focus nodes too, so
    // `sh:targetObjectsOf` shapes targeting a newly-referenced node get
    // evaluated on the write path. Retractions do NOT expand the focus set
    // via their object — removing an inbound edge doesn't introduce
    // validation work at the target.
    //
    // Predicate-target applicability (`sh:targetSubjectsOf` / `ObjectsOf`)
    // is resolved inside `ShaclEngine::validate_node` by querying the
    // post-transaction view directly. We don't pre-compute hints here
    // because hints derived from staged flakes miss the "base edge persists,
    // node touched for an unrelated reason" case — e.g., alice already has
    // `ex:ssn` in the base DB, and this txn retracts `ex:name`.
    let mut subjects_by_graph: HashMap<GraphId, HashSet<Sid>> = HashMap::new();
    for (g_id, flake) in view.staged_flakes_by_graph() {
        // Subject is always a focus (including for retractions — validators
        // must still see retracted-on subjects so class/node-targeted shapes
        // can re-check cardinality, and so the engine's post-state check can
        // notice that a predicate-target no longer applies).
        subjects_by_graph
            .entry(g_id)
            .or_default()
            .insert(flake.s.clone());

        // Ref-objects of assert flakes become focus nodes in the flake's
        // graph. This is the only way a node that wasn't otherwise touched
        // by the transaction gets pulled in to be validated against
        // `sh:targetObjectsOf` shapes targeting the newly-introduced edge.
        if flake.op {
            if let fluree_db_core::FlakeValue::Ref(obj) = &flake.o {
                subjects_by_graph
                    .entry(g_id)
                    .or_default()
                    .insert(obj.clone());
            }
        }
    }

    // The snapshot as the write sees it: every staged term decodes through it.
    let snapshot = view.db().with_uncommitted_namespaces(staged_table)?;
    let snapshot: &fluree_db_core::LedgerSnapshot = &snapshot;
    let mut all_results = Vec::new();

    for (g_id, subjects) in &subjects_by_graph {
        // Per-graph enable/disable: graphs not in the enabled set are
        // skipped. Subjects staged in a disabled graph therefore receive no
        // shape validation from this transaction, which matches the
        // documented `shacl.enabled: false` semantics for that graph
        // (`override-control.md`).
        if !enabled_graphs.contains(g_id) {
            continue;
        }

        // Build GraphDbRef for this graph.
        // Use staged_t so GraphDbRef sees staged flakes (which have t > snapshot.t).
        let mut db = fluree_db_core::GraphDbRef::new(snapshot, *g_id, view, view.staged_t());
        if let Some(t) = tracker {
            db = db.with_tracker(t);
        }

        for subject in subjects {
            // Get the node's types for shape targeting
            let rdf_type = Sid::new(RDF, rdf_names::TYPE);
            let type_flakes = db
                .range(
                    fluree_db_core::IndexType::Spot,
                    fluree_db_core::RangeTest::Eq,
                    fluree_db_core::RangeMatch::subject_predicate(subject.clone(), rdf_type),
                )
                .await?;

            let node_types: Vec<Sid> = type_flakes
                .iter()
                .filter_map(|f| {
                    if let fluree_db_core::FlakeValue::Ref(type_sid) = &f.o {
                        Some(type_sid.clone())
                    } else {
                        None
                    }
                })
                .collect();

            // Validate this node. Predicate-target applicability is resolved
            // inside `validate_node` via post-state range queries — see the
            // SubjectsOf/ObjectsOf handling there for why hints can't be
            // reliably built from staged flakes alone.
            let report = engine
                .validate_node(db, subject, &node_types, cross_ledger)
                .await?;
            // Tag each result with the graph it was validated under so the
            // caller can route warn vs reject per-graph (see
            // `ShaclValidationOutcome`).
            all_results.extend(report.results.into_iter().map(|mut r| {
                r.graph_id = Some(*g_id);
                r
            }));
        }
    }

    // Spec semantics: `sh:conforms` is true iff there are NO results, matching
    // `ShaclEngine::validate_staged` so `ValidationReport.conforms` means the
    // same thing across crates. Enforcement gates here key off
    // `violation_count()` (warnings/info don't reject), not `conforms`.
    let conforms = all_results.is_empty();

    Ok(ValidationReport {
        conforms,
        results: all_results,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::{TemplateTerm, TripleTemplate, Txn};
    use fluree_db_core::{FlakeValue, LedgerSnapshot, MemoryStorage, Sid};
    use fluree_db_novelty::Novelty;
    use fluree_db_query::parse::{UnresolvedTerm, UnresolvedTriplePattern};

    /// Helper to create an UnresolvedPattern::Triple for WHERE clauses in tests
    fn where_triple(s: UnresolvedTerm, p: &str, o: UnresolvedTerm) -> UnresolvedPattern {
        UnresolvedPattern::Triple(UnresolvedTriplePattern::new(s, UnresolvedTerm::iri(p), o))
    }

    #[test]
    fn column_needs_materialization_detects_each_encoded_variant() {
        // Already-concrete bindings — must NOT trigger rewrite.
        let concrete = vec![
            Binding::sid(Sid::new(1, "a")),
            Binding::Unbound,
            Binding::Poisoned,
        ];
        assert!(!column_needs_materialization(&concrete));

        // Each Encoded* variant must trigger rewrite individually.
        assert!(column_needs_materialization(&[Binding::encoded_sid(7)]));
        assert!(column_needs_materialization(&[Binding::EncodedPid {
            p_id: 3
        }]));
        assert!(column_needs_materialization(&[Binding::EncodedLit {
            o_kind: 0,
            o_key: 0,
            p_id: 0,
            dt_id: 0,
            lang_id: 0,
            i_val: 0,
            t: 0,
            arena_g_id: fluree_db_core::NO_ARENA_GRAPH,
        }]));

        // A column with a single encoded entry among many concrete entries
        // must still trigger — early-exit on first hit.
        let mut mixed = vec![Binding::sid(Sid::new(1, "a")); 8];
        mixed.push(Binding::encoded_sid(1));
        mixed.extend(std::iter::repeat_n(Binding::Unbound, 4));
        assert!(column_needs_materialization(&mixed));
    }

    #[tokio::test]
    async fn test_stage_simple_insert() {
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        // Create a simple insert transaction
        let txn = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(Sid::new(1, "ex:alice")),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
        ));

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view, _ns_registry) = stage(ledger, txn, ns_registry, StageOptions::default())
            .await
            .unwrap();

        assert_eq!(view.staged_len(), 1);
    }

    #[tokio::test]
    async fn test_stage_insert_multiple_triples() {
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        // Insert multiple triples
        let txn = Txn::insert()
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(Sid::new(1, "ex:alice")),
                TemplateTerm::Sid(Sid::new(1, "ex:name")),
                TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(Sid::new(1, "ex:alice")),
                TemplateTerm::Sid(Sid::new(1, "ex:age")),
                TemplateTerm::Value(FlakeValue::Long(30)),
            ));

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view, _) = stage(ledger, txn, ns_registry, StageOptions::default())
            .await
            .unwrap();

        assert_eq!(view.staged_len(), 2);
    }

    #[tokio::test]
    async fn test_stage_with_blank_nodes() {
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        // Insert with blank node
        let txn = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::BlankNode("_:b1".to_string()),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Anonymous".to_string())),
        ));

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view, ns_registry) = stage(ledger, txn, ns_registry, StageOptions::default())
            .await
            .unwrap();

        assert_eq!(view.staged_len(), 1);
        // Blank nodes use the predefined _: prefix (BLANK_NODE code), no new namespace allocation needed
        assert!(ns_registry.has_prefix("_:"));
    }

    #[tokio::test]
    async fn test_stage_backpressure_at_max() {
        use fluree_db_core::Flake;

        let db = LedgerSnapshot::genesis("test:main");

        // Create novelty that's at max size
        let mut novelty = Novelty::new(0);
        // Add a lot of flakes to exceed the limit
        for i in 0..1000 {
            let flake = Flake::new(
                Sid::new(1, format!("s{i}")),
                Sid::new(1, "p"),
                FlakeValue::Long(i),
                Sid::new(2, "long"),
                1,
                true,
                None,
            );
            novelty
                .apply_commit(vec![flake], 1, &HashMap::new())
                .unwrap();
        }

        let ledger = LedgerState::new(db, novelty);

        // Use a very small config to trigger backpressure
        let config = IndexConfig {
            reindex_min_bytes: 100,
            reindex_max_bytes: 500, // Small limit
        };

        let txn = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(Sid::new(1, "ex:alice")),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
        ));

        // Stage should fail with NoveltyAtMax
        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let options = StageOptions::new().with_index_config(&config);
        let result = stage(ledger, txn, ns_registry, options).await;
        assert!(matches!(result, Err(TransactError::NoveltyAtMax)));
    }

    #[tokio::test]
    async fn test_insert_with_blank_node_always_succeeds() {
        // Blank nodes are always new, so insert should succeed even if
        // the blank node was used before (it gets a new skolemized ID)
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let txn = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::BlankNode("_:b1".to_string()),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Test".to_string())),
        ));

        // Should succeed - blank nodes don't trigger existence check
        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let result = stage(ledger, txn, ns_registry, StageOptions::default()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_upsert_replaces_existing_values() {
        use crate::commit::{commit, CommitOpts};
        use fluree_db_core::content_store_for;
        use fluree_db_nameservice::memory::MemoryNameService;

        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let nameservice = MemoryNameService::new();

        let ledger = crate::test_support::created(&nameservice, ledger).await;
        let config = IndexConfig {
            reindex_min_bytes: 100_000,
            reindex_max_bytes: 1_000_000_000,
        };
        let cs = content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
        );

        // First: insert ex:alice with name="Alice"
        let txn1 = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(Sid::new(1, "ex:alice")),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
        ));

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view1, ns_registry1) = stage(ledger, txn1, ns_registry, StageOptions::default())
            .await
            .unwrap();
        let (_receipt, state1) = commit(
            view1,
            ns_registry1,
            &cs,
            &nameservice,
            &config,
            CommitOpts::default(),
        )
        .await
        .unwrap();

        // Now: upsert ex:alice with name="Alicia" (should replace)
        let txn2 = Txn::upsert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(Sid::new(1, "ex:alice")),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Alicia".to_string())),
        ));

        let ns_registry2 = NamespaceRegistry::from_db(&state1.snapshot);
        let (view2, _ns_registry2) = stage(state1, txn2, ns_registry2, StageOptions::default())
            .await
            .unwrap();

        // Check that we have both a retraction and an assertion
        let (_base, staged) = view2.into_parts();

        // Should have 2 flakes: one retraction for "Alice", one assertion for "Alicia"
        assert_eq!(staged.len(), 2);

        // Find retraction
        let retraction = staged
            .iter()
            .find(|f| !f.op)
            .expect("should have retraction");
        assert_eq!(retraction.s.name.as_ref(), "ex:alice");
        assert_eq!(retraction.p.name.as_ref(), "ex:name");
        assert_eq!(retraction.o, FlakeValue::String("Alice".to_string()));

        // Find assertion
        let assertion = staged.iter().find(|f| f.op).expect("should have assertion");
        assert_eq!(assertion.s.name.as_ref(), "ex:alice");
        assert_eq!(assertion.p.name.as_ref(), "ex:name");
        assert_eq!(assertion.o, FlakeValue::String("Alicia".to_string()));
    }

    #[tokio::test]
    async fn test_upsert_on_nonexistent_subject() {
        // Upsert on a subject that doesn't exist should just insert
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let txn = Txn::upsert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(Sid::new(1, "ex:alice")),
            TemplateTerm::Sid(Sid::new(1, "ex:name")),
            TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
        ));

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view, _) = stage(ledger, txn, ns_registry, StageOptions::default())
            .await
            .unwrap();

        // Should have just one assertion (no retraction since nothing existed)
        assert_eq!(view.staged_len(), 1);
        let (_base, staged) = view.into_parts();
        assert!(staged[0].op); // assertion
    }

    #[tokio::test]
    async fn test_where_uses_ledger_t_not_db_t() {
        // Test that WHERE patterns see data in novelty (committed but not indexed),
        // not just data in the indexed db. This is the "time boundary" correctness test.
        use crate::commit::{commit, CommitOpts};
        use fluree_db_core::content_store_for;
        use fluree_db_nameservice::memory::MemoryNameService;

        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let nameservice = MemoryNameService::new();

        let ledger = crate::test_support::created(&nameservice, ledger).await;
        let config = IndexConfig {
            reindex_min_bytes: 100_000,
            reindex_max_bytes: 1_000_000_000,
        };
        let cs = content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
        );

        // Commit 1: Insert schema:alice with schema:name="Alice"
        // Do NOT rely on pre-registered SCHEMA_ORG codes — this build intentionally keeps
        // the default namespace table minimal. Allocate via NamespaceRegistry.
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let schema_alice = ns_registry.sid_for_iri("http://schema.org/alice");
        let schema_name = ns_registry.sid_for_iri("http://schema.org/name");
        let txn1 = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(schema_alice.clone()),
            TemplateTerm::Sid(schema_name.clone()),
            TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
        ));

        let (view1, ns1) = stage(ledger, txn1, ns_registry, StageOptions::default())
            .await
            .unwrap();
        let (_r1, state1) = commit(
            view1,
            ns1,
            &cs,
            &nameservice,
            &config,
            CommitOpts::default(),
        )
        .await
        .unwrap();

        // state1 now has t=1 with data in NOVELTY (not indexed)
        assert_eq!(state1.t(), 1);
        // Novelty includes 1 txn flake + commit metadata flakes
        assert!(
            !state1.novelty.is_empty(),
            "novelty should have at least 1 transaction flake (Alice's name)"
        );

        // Commit 2: Update with WHERE pattern that should match data in novelty
        // This UPDATE should find schema:alice's name (in novelty) and change it
        let mut vars = VarRegistry::new();
        let name_var = vars.get_or_insert("?name");

        // WHERE pattern uses UnresolvedPattern with string IRIs.
        // The variable "?name" will be assigned the same VarId during lowering
        // as was registered for DELETE/INSERT templates.
        let txn2 = Txn::update()
            .with_where(where_triple(
                UnresolvedTerm::iri("http://schema.org/alice"),
                "http://schema.org/name",
                UnresolvedTerm::var("?name"),
            ))
            .with_delete(TripleTemplate::new(
                TemplateTerm::Sid(schema_alice.clone()),
                TemplateTerm::Sid(schema_name.clone()),
                TemplateTerm::Var(name_var),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(schema_alice),
                TemplateTerm::Sid(schema_name),
                TemplateTerm::Value(FlakeValue::String("Alicia".to_string())),
            ))
            .with_vars(vars);

        let mut ns_registry2 = NamespaceRegistry::from_db(&state1.snapshot);
        // Ensure schema.org prefix is present in the registry used for lowering.
        // (Should already be in LedgerSnapshot.namespace_codes via commit delta, but this makes the test robust.)
        let _ = ns_registry2.sid_for_iri("http://schema.org/alice");
        let _ = ns_registry2.sid_for_iri("http://schema.org/name");
        let (view2, _ns2) = stage(state1, txn2, ns_registry2, StageOptions::default())
            .await
            .unwrap();

        // The WHERE should have found "Alice" (in novelty), so we should have:
        // - A retraction for "Alice"
        // - An assertion for "Alicia"
        let (_base2, staged2) = view2.into_parts();
        assert_eq!(staged2.len(), 2);

        // Verify we got the retraction (proving WHERE saw the novelty data)
        let retraction = staged2.iter().find(|f| !f.op);
        assert!(
            retraction.is_some(),
            "WHERE should have found data in novelty"
        );
        assert_eq!(
            retraction.unwrap().o,
            FlakeValue::String("Alice".to_string())
        );
    }

    #[tokio::test]
    async fn test_multi_pattern_where_join() {
        // Test that multiple WHERE patterns are joined correctly.
        // This verifies that execute_where_with_overlay_at handles joins.
        use crate::commit::{commit, CommitOpts};
        use fluree_db_core::content_store_for;
        use fluree_db_nameservice::memory::MemoryNameService;

        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let nameservice = MemoryNameService::new();

        let ledger = crate::test_support::created(&nameservice, ledger).await;
        let config = IndexConfig {
            reindex_min_bytes: 100_000,
            reindex_max_bytes: 1_000_000_000,
        };
        let cs = content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
        );

        // Commit 1: Insert schema:alice with name="Alice" and age=30
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let schema_alice = ns_registry.sid_for_iri("http://schema.org/alice");
        let schema_name = ns_registry.sid_for_iri("http://schema.org/name");
        let schema_age = ns_registry.sid_for_iri("http://schema.org/age");
        let txn1 = Txn::insert()
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(schema_alice.clone()),
                TemplateTerm::Sid(schema_name.clone()),
                TemplateTerm::Value(FlakeValue::String("Alice".to_string())),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(schema_alice.clone()),
                TemplateTerm::Sid(schema_age.clone()),
                TemplateTerm::Value(FlakeValue::Long(30)),
            ));

        let (view1, ns1) = stage(ledger, txn1, ns_registry, StageOptions::default())
            .await
            .unwrap();
        let (_r1, state1) = commit(
            view1,
            ns1,
            &cs,
            &nameservice,
            &config,
            CommitOpts::default(),
        )
        .await
        .unwrap();

        // Commit 2: Also insert schema:bob with only a name (no age)
        let mut ns_registry2 = NamespaceRegistry::from_db(&state1.snapshot);
        let schema_bob = ns_registry2.sid_for_iri("http://schema.org/bob");
        let schema_name2 = ns_registry2.sid_for_iri("http://schema.org/name");
        let txn2 = Txn::insert().with_insert(TripleTemplate::new(
            TemplateTerm::Sid(schema_bob.clone()),
            TemplateTerm::Sid(schema_name2.clone()),
            TemplateTerm::Value(FlakeValue::String("Bob".to_string())),
        ));

        let (view2, ns2) = stage(state1, txn2, ns_registry2, StageOptions::default())
            .await
            .unwrap();
        let (_r2, state2) = commit(
            view2,
            ns2,
            &cs,
            &nameservice,
            &config,
            CommitOpts::default(),
        )
        .await
        .unwrap();

        // Now: Multi-pattern UPDATE
        // WHERE { ?s schema:name ?name . ?s schema:age ?age }  <- requires BOTH patterns to match
        // DELETE { ?s schema:age ?age }
        // INSERT { ?s schema:age 31 }
        //
        // This should ONLY match schema:alice (who has both name and age).
        // schema:bob should NOT match (has name but no age).

        let mut vars = VarRegistry::new();
        let s_var = vars.get_or_insert("?s");
        let _name_var = vars.get_or_insert("?name");
        let age_var = vars.get_or_insert("?age");

        // WHERE patterns use UnresolvedPattern with string IRIs and variable names
        let txn3 = Txn::update()
            .with_where(where_triple(
                UnresolvedTerm::var("?s"),
                "http://schema.org/name",
                UnresolvedTerm::var("?name"),
            ))
            .with_where(where_triple(
                UnresolvedTerm::var("?s"),
                "http://schema.org/age",
                UnresolvedTerm::var("?age"),
            ))
            .with_delete(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(schema_age.clone()),
                TemplateTerm::Var(age_var),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(schema_age),
                TemplateTerm::Value(FlakeValue::Long(31)),
            ))
            .with_vars(vars);

        let mut ns_registry3 = NamespaceRegistry::from_db(&state2.snapshot);
        // Ensure schema.org prefix exists for lowering WHERE IRIs.
        let _ = ns_registry3.sid_for_iri("http://schema.org/age");
        let _ = ns_registry3.sid_for_iri("http://schema.org/name");
        let (view3, _ns3) = stage(state2, txn3, ns_registry3, StageOptions::default())
            .await
            .unwrap();

        // Should have exactly 2 flakes:
        // - Retraction of schema:alice schema:age 30
        // - Assertion of schema:alice schema:age 31
        let (_base3, staged3) = view3.into_parts();
        assert_eq!(
            staged3.len(),
            2,
            "Should have exactly 2 flakes (1 retraction + 1 assertion)"
        );

        // Verify the retraction is for alice's old age
        let retraction = staged3
            .iter()
            .find(|f| !f.op)
            .expect("should have retraction");
        assert_eq!(retraction.s.name.as_ref(), "alice");
        assert_eq!(retraction.p.name.as_ref(), "age");
        assert_eq!(retraction.o, FlakeValue::Long(30));

        // Verify the assertion is for alice's new age
        let assertion = staged3
            .iter()
            .find(|f| f.op)
            .expect("should have assertion");
        assert_eq!(assertion.s.name.as_ref(), "alice");
        assert_eq!(assertion.p.name.as_ref(), "age");
        assert_eq!(assertion.o, FlakeValue::Long(31));
    }

    #[tokio::test]
    async fn test_values_seeding_insert() {
        // Test that VALUES can seed bindings for INSERT templates.
        // This supports transactions like:
        //   VALUES ?s ?name { (ex:alice "Alice") (ex:bob "Bob") }
        //   INSERT { ?s ex:name ?name }
        // Which should create two triples with different subjects and names.
        use crate::ir::InlineValues;

        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        // Create a transaction with VALUES seeding - using named subjects
        let mut vars = VarRegistry::new();
        let s_var = vars.get_or_insert("?s");
        let name_var = vars.get_or_insert("?name");

        let values = InlineValues::new(
            vec![s_var, name_var],
            vec![
                vec![
                    TemplateTerm::Sid(Sid::new(1, "ex:alice")).into(),
                    TemplateTerm::Value(FlakeValue::String("Alice".to_string())).into(),
                ],
                vec![
                    TemplateTerm::Sid(Sid::new(1, "ex:bob")).into(),
                    TemplateTerm::Value(FlakeValue::String("Bob".to_string())).into(),
                ],
            ],
        );

        let txn = Txn::insert()
            .with_insert(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(Sid::new(1, "ex:name")),
                TemplateTerm::Var(name_var),
            ))
            .with_values(values)
            .with_vars(vars);

        let ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let (view, _) = stage(ledger, txn, ns_registry, StageOptions::default())
            .await
            .unwrap();

        // Should have 2 assertions (one for "Alice", one for "Bob")
        let (_base, staged) = view.into_parts();
        assert_eq!(staged.len(), 2, "Should have 2 flakes from VALUES seeding");

        // Both should be assertions
        assert!(
            staged.iter().all(|f| f.op),
            "All flakes should be assertions"
        );

        // Verify we got both names with correct subjects
        let alice_flake = staged.iter().find(|f| f.s.name.as_ref() == "ex:alice");
        let bob_flake = staged.iter().find(|f| f.s.name.as_ref() == "ex:bob");

        assert!(alice_flake.is_some(), "Should have alice flake");
        assert!(bob_flake.is_some(), "Should have bob flake");

        assert_eq!(
            alice_flake.unwrap().o,
            FlakeValue::String("Alice".to_string())
        );
        assert_eq!(bob_flake.unwrap().o, FlakeValue::String("Bob".to_string()));
    }

    #[tokio::test]
    async fn test_values_seeding_with_where_join() {
        // Test VALUES seeding combined with WHERE patterns.
        // This verifies that VALUES can constrain which subjects are matched.
        use crate::commit::{commit, CommitOpts};
        use crate::ir::InlineValues;
        use fluree_db_core::content_store_for;
        use fluree_db_nameservice::memory::MemoryNameService;

        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let nameservice = MemoryNameService::new();

        let ledger = crate::test_support::created(&nameservice, ledger).await;
        let config = IndexConfig {
            reindex_min_bytes: 100_000,
            reindex_max_bytes: 1_000_000_000,
        };
        let cs = content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
        );

        // Insert data: alice has age 30, bob has age 25
        let mut ns_registry = NamespaceRegistry::from_db(&ledger.snapshot);
        let schema_alice = ns_registry.sid_for_iri("http://schema.org/alice");
        let schema_bob = ns_registry.sid_for_iri("http://schema.org/bob");
        let schema_age = ns_registry.sid_for_iri("http://schema.org/age");
        let txn1 = Txn::insert()
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(schema_alice.clone()),
                TemplateTerm::Sid(schema_age.clone()),
                TemplateTerm::Value(FlakeValue::Long(30)),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Sid(schema_bob.clone()),
                TemplateTerm::Sid(schema_age.clone()),
                TemplateTerm::Value(FlakeValue::Long(25)),
            ));

        let (view1, ns1) = stage(ledger, txn1, ns_registry, StageOptions::default())
            .await
            .unwrap();
        let (_r1, state1) = commit(
            view1,
            ns1,
            &cs,
            &nameservice,
            &config,
            CommitOpts::default(),
        )
        .await
        .unwrap();

        // Verify state after first commit
        assert_eq!(state1.t(), 1);
        // Novelty includes 2 txn flakes + commit metadata flakes
        assert!(
            state1.novelty.len() >= 2,
            "novelty should have at least 2 transaction flakes (alice and bob's ages)"
        );

        // Now: Update with VALUES constraining to only alice
        // VALUES ?s { schema:alice }
        // WHERE { ?s schema:age ?age }
        // DELETE { ?s schema:age ?age }
        // INSERT { ?s schema:age 35 }
        let mut vars = VarRegistry::new();
        let s_var = vars.get_or_insert("?s");
        let age_var = vars.get_or_insert("?age");

        let values = InlineValues::new(
            vec![s_var],
            vec![vec![TemplateTerm::Sid(schema_alice.clone()).into()]],
        );

        // WHERE pattern uses UnresolvedPattern with string variable names
        let txn2 = Txn::update()
            .with_where(where_triple(
                UnresolvedTerm::var("?s"),
                "http://schema.org/age",
                UnresolvedTerm::var("?age"),
            ))
            .with_delete(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(schema_age.clone()),
                TemplateTerm::Var(age_var),
            ))
            .with_insert(TripleTemplate::new(
                TemplateTerm::Var(s_var),
                TemplateTerm::Sid(schema_age),
                TemplateTerm::Value(FlakeValue::Long(35)),
            ))
            .with_values(values)
            .with_vars(vars);

        let mut ns_registry2 = NamespaceRegistry::from_db(&state1.snapshot);
        let _ = ns_registry2.sid_for_iri("http://schema.org/age");
        let result = stage(state1, txn2, ns_registry2, StageOptions::default()).await;

        // Check if stage succeeded
        let (view2, _ns2) = result.expect("stage should succeed");

        // Should have exactly 2 flakes (retraction + assertion for alice only)
        let (_base2, staged2) = view2.into_parts();
        assert_eq!(
            staged2.len(),
            2,
            "Should have 2 flakes (alice only, not bob)"
        );

        // Verify only alice's age was affected
        let retraction = staged2
            .iter()
            .find(|f| !f.op)
            .expect("should have retraction");
        assert_eq!(retraction.s.name.as_ref(), "alice");
        assert_eq!(retraction.o, FlakeValue::Long(30));

        let assertion = staged2
            .iter()
            .find(|f| f.op)
            .expect("should have assertion");
        assert_eq!(assertion.s.name.as_ref(), "alice");
        assert_eq!(assertion.o, FlakeValue::Long(35));
    }
}
