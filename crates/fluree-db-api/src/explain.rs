//! Explain API: query optimization plan
//!
//! This module builds a user-facing explanation of query planning decisions.
//! It is intended for integration testing coverage of the explain surface.

use crate::error::{ApiError, Result};
use crate::format::iri::IriCompactor;
use crate::query::helpers::{parse_jsonld_query, parse_sparql_to_ir};
use fluree_db_core::{is_rdf_type, StatsView};
use fluree_db_query::{
    expand_edge_annotation_patterns_for, explain_execution_hints_for_goal, parse_query,
    ExplainPlan, OptimizationStatus, Pattern, Query, Ref, Term, TriplePattern, VarId, VarRegistry,
};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::HashSet;

fn status_to_str(s: OptimizationStatus) -> &'static str {
    match s {
        OptimizationStatus::Reordered => "reordered",
        OptimizationStatus::Unchanged => "unchanged",
    }
}

fn ref_to_user_string(r: &Ref, vars: &VarRegistry, compactor: &IriCompactor) -> String {
    match r {
        Ref::Var(v) => vars.name(*v).to_string(),
        Ref::Sid(sid) => compactor.compact_vocab_iri(
            &compactor
                .decode_sid(sid)
                .unwrap_or_else(|_| sid.name.to_string()),
        ),
        Ref::Iri(iri) => compactor.compact_vocab_iri(iri),
    }
}

fn term_to_user_string(term: &Term, vars: &VarRegistry, compactor: &IriCompactor) -> String {
    match term {
        Term::Var(v) => vars.name(*v).to_string(),
        Term::Sid(sid) => compactor.compact_vocab_iri(
            &compactor
                .decode_sid(sid)
                .unwrap_or_else(|_| sid.name.to_string()),
        ),
        Term::Iri(iri) => compactor.compact_vocab_iri(iri),
        Term::Value(v) => match v {
            fluree_db_core::FlakeValue::String(s) => s.clone(),
            _ => format!("{v:?}"),
        },
    }
}

fn triple_pattern_to_user_object(
    tp: &TriplePattern,
    vars: &VarRegistry,
    compactor: &IriCompactor,
) -> JsonValue {
    let property = if let Ref::Sid(pred) = &tp.p {
        if is_rdf_type(pred) {
            "@type".to_string()
        } else {
            ref_to_user_string(&tp.p, vars, compactor)
        }
    } else {
        ref_to_user_string(&tp.p, vars, compactor)
    };

    json!({
        "subject": ref_to_user_string(&tp.s, vars, compactor),
        "property": property,
        "object": term_to_user_string(&tp.o, vars, compactor),
    })
}

fn normalize_ref_snap(snapshot: &fluree_db_core::LedgerSnapshot, r: &Ref) -> Ref {
    match r {
        Ref::Iri(iri) => snapshot
            .encode_iri(iri)
            .map(Ref::Sid)
            .unwrap_or_else(|| r.clone()),
        _ => r.clone(),
    }
}

fn normalize_term_snap(snapshot: &fluree_db_core::LedgerSnapshot, t: &Term) -> Term {
    match t {
        Term::Iri(iri) => snapshot
            .encode_iri(iri)
            .map(Term::Sid)
            .unwrap_or_else(|| t.clone()),
        _ => t.clone(),
    }
}

/// Structure-preserving IRI→SID normalization. Mirrors the term normalization
/// applied to the flattened triple list, but keeps compound structure intact so
/// the `logical` plan view scores and renders patterns the way execution sees
/// them (stats are SID-keyed).
fn normalize_pattern(snapshot: &fluree_db_core::LedgerSnapshot, p: Pattern) -> Pattern {
    match p {
        Pattern::Triple(tp) => Pattern::Triple(TriplePattern {
            s: normalize_ref_snap(snapshot, &tp.s),
            p: normalize_ref_snap(snapshot, &tp.p),
            o: normalize_term_snap(snapshot, &tp.o),
            dtc: tp.dtc,
        }),
        other => other.map_subpatterns(&mut |inner| {
            inner
                .into_iter()
                .map(|c| normalize_pattern(snapshot, c))
                .collect()
        }),
    }
}

/// Render one pattern (in `planner::reorder_patterns` order) as a `logical`
/// plan node: its cardinality category + estimate, and — for compound
/// patterns — its inner patterns. Recurses for compound containers.
fn logical_node(
    p: &Pattern,
    vars: &VarRegistry,
    compactor: &IriCompactor,
    stats: Option<&StatsView>,
    pins: &std::collections::HashMap<VarId, fluree_db_core::Sid>,
    bound_vars: &HashSet<VarId>,
) -> JsonValue {
    use fluree_db_query::planner::{estimate_in_group, PatternEstimate};

    let mut node = Map::new();
    let category = match estimate_in_group(p, pins, bound_vars, stats) {
        PatternEstimate::Source { row_count } => {
            node.insert(
                "estimate".into(),
                json!({ "row-count": row_count.round() as i64 }),
            );
            "source"
        }
        PatternEstimate::Expander { multiplier } => {
            node.insert("estimate".into(), json!({ "multiplier": multiplier }));
            "expander"
        }
        PatternEstimate::Deferred => "deferred",
    };
    node.insert("category".into(), json!(category));

    // Inner pattern lists bind progressively against the set entering this node, so
    // a nested node's estimate reflects what earlier siblings bound (as execution
    // sees it). A fresh local per list means UNION branches each start from `bound_vars`.
    let children = |ps: &[Pattern]| -> JsonValue {
        let mut local = bound_vars.clone();
        let pins = fluree_db_query::planner::link_pins(ps);
        JsonValue::Array(
            ps.iter()
                .map(|c| {
                    let n = logical_node(c, vars, compactor, stats, &pins, &local);
                    local.extend(c.produced_vars());
                    n
                })
                .collect(),
        )
    };

    match p {
        Pattern::Triple(tp) => {
            node.insert("kind".into(), json!("triple"));
            node.insert(
                "pattern".into(),
                triple_pattern_to_user_object(tp, vars, compactor),
            );
        }
        Pattern::ListView(lv) => {
            node.insert("kind".into(), json!("list-view"));
            node.insert(
                "pattern".into(),
                triple_pattern_to_user_object(&lv.triple, vars, compactor),
            );
        }
        Pattern::Optional(inner) => {
            node.insert("kind".into(), json!("optional"));
            node.insert("patterns".into(), children(inner));
        }
        Pattern::Minus(inner) => {
            node.insert("kind".into(), json!("minus"));
            node.insert("patterns".into(), children(inner));
        }
        Pattern::Exists(inner) => {
            node.insert("kind".into(), json!("exists"));
            node.insert("patterns".into(), children(inner));
        }
        Pattern::NotExists(inner) => {
            node.insert("kind".into(), json!("not-exists"));
            node.insert("patterns".into(), children(inner));
        }
        Pattern::Union(branches) => {
            node.insert("kind".into(), json!("union"));
            node.insert(
                "branches".into(),
                JsonValue::Array(branches.iter().map(|b| children(b)).collect()),
            );
        }
        Pattern::Lookup(block) => {
            node.insert("kind".into(), json!("lookup"));
            node.insert("patterns".into(), children(&block.patterns));
        }
        Pattern::Subquery(sq) => {
            node.insert("kind".into(), json!("subquery"));
            node.insert(
                "select".into(),
                json!(sq
                    .select
                    .iter()
                    .map(|v| vars.name(*v).to_string())
                    .collect::<Vec<_>>()),
            );
            node.insert("patterns".into(), children(&sq.patterns));
        }
        Pattern::Filter(_) => {
            node.insert("kind".into(), json!("filter"));
        }
        Pattern::Bind { var, .. } => {
            node.insert("kind".into(), json!("bind"));
            node.insert("var".into(), json!(vars.name(*var).to_string()));
        }
        Pattern::Unwind { var, .. } => {
            node.insert("kind".into(), json!("unwind"));
            node.insert("var".into(), json!(vars.name(*var).to_string()));
        }
        Pattern::Values {
            vars: value_vars,
            rows,
        } => {
            node.insert("kind".into(), json!("values"));
            node.insert(
                "vars".into(),
                json!(value_vars
                    .iter()
                    .map(|v| vars.name(*v).to_string())
                    .collect::<Vec<_>>()),
            );
            node.insert("rows".into(), json!(rows.len()));
        }
        Pattern::TermComponents(tc) => {
            node.insert("kind".into(), json!("term-components"));
            node.insert("term".into(), json!(vars.name(tc.term).to_string()));
            node.insert(
                "vars".into(),
                json!(tc
                    .components()
                    .into_iter()
                    .filter_map(fluree_db_query::ir::Component::var)
                    .map(|v| vars.name(v).to_string())
                    .collect::<Vec<_>>()),
            );
        }
        Pattern::PropertyPath(pp) => {
            node.insert("kind".into(), json!("property-path"));
            node.insert(
                "subject".into(),
                json!(ref_to_user_string(&pp.subject, vars, compactor)),
            );
        }
        Pattern::ShortestPath(sp) => {
            node.insert("kind".into(), json!("shortest-path"));
            node.insert(
                "start".into(),
                json!(ref_to_user_string(&sp.start, vars, compactor)),
            );
            node.insert(
                "end".into(),
                json!(ref_to_user_string(&sp.end, vars, compactor)),
            );
        }
        Pattern::Graph { patterns, .. } => {
            node.insert("kind".into(), json!("graph"));
            node.insert("patterns".into(), children(patterns));
        }
        Pattern::Service(sp) => {
            node.insert("kind".into(), json!("service"));
            node.insert("patterns".into(), children(&sp.patterns));
        }
        Pattern::IndexSearch(_) => {
            node.insert("kind".into(), json!("index-search"));
        }
        Pattern::VectorSearch(_) => {
            node.insert("kind".into(), json!("vector-search"));
        }
        Pattern::GeoSearch(_) => {
            node.insert("kind".into(), json!("geo-search"));
        }
        Pattern::S2Search(_) => {
            node.insert("kind".into(), json!("s2-search"));
        }
        Pattern::R2rml(_) => {
            node.insert("kind".into(), json!("r2rml"));
        }
        Pattern::DefaultGraphSource { patterns } => {
            node.insert("kind".into(), json!("default-graph-source"));
            node.insert("patterns".into(), children(patterns));
        }
        Pattern::EdgeAnnotation { body, .. } => {
            node.insert("kind".into(), json!("edge-annotation"));
            node.insert("patterns".into(), children(body));
        }
    }
    JsonValue::Object(node)
}

fn plan_patterns_to_json(
    explain: &ExplainPlan,
    triples_in_order: &[TriplePattern],
    vars: &VarRegistry,
    compactor: &IriCompactor,
) -> (JsonValue, JsonValue) {
    let mut by_pattern_str: std::collections::HashMap<String, &fluree_db_query::PatternDisplay> =
        std::collections::HashMap::new();

    // Use the ExplainPlan's stable formatting of patterns to correlate inputs/scores.
    for pd in &explain.original_patterns {
        by_pattern_str.insert(pd.pattern.clone(), pd);
    }
    for pd in &explain.optimized_patterns {
        by_pattern_str.insert(pd.pattern.clone(), pd);
    }

    let to_entry = |tp: &TriplePattern| -> JsonValue {
        let key = fluree_db_query::explain::format_pattern(tp);
        let pd = by_pattern_str.get(&key);
        let selectivity = pd.map(|p| p.selectivity_score).unwrap_or(0);
        let pattern_type = pd
            .map(|p| p.pattern_type)
            .unwrap_or(fluree_db_query::planner::PatternType::PropertyScan);

        let typ = match pattern_type {
            fluree_db_query::planner::PatternType::ClassPattern => "class",
            _ => "triple",
        };

        // Inputs: keep close to the existing fields, but backed by our explain inputs.
        let mut inputs = Map::new();
        inputs.insert("type".to_string(), JsonValue::String(typ.to_string()));
        // Always include these flags for parity/stability; they will be overwritten
        // when NDV inputs are available.
        inputs.insert("used-values-ndv?".to_string(), json!(false));
        inputs.insert("clamped-to-one?".to_string(), json!(false));
        if let Some(inp) = pd.map(|p| &p.inputs) {
            if let Some(sid) = &inp.property_sid {
                inputs.insert("property-sid".to_string(), json!(sid));
            }
            if let Some(c) = inp.count {
                inputs.insert("count".to_string(), json!(c));
            }
            if let Some(n) = inp.ndv_values {
                inputs.insert("ndv-values".to_string(), json!(n));
                // used-values-ndv? is true if we have NDV and the object is bound constant
                let used = tp.o_bound() && n > 0;
                inputs.insert("used-values-ndv?".to_string(), json!(used));
                if let Some(c) = inp.count {
                    let sel = if n == 0 { 1 } else { c.div_ceil(n).max(1) };
                    let clamped = sel == 1 && c > 0 && n > c;
                    inputs.insert("clamped-to-one?".to_string(), json!(clamped));
                } else {
                    inputs.insert("clamped-to-one?".to_string(), json!(false));
                }
            } else if tp.o_bound() {
                // These flags are present for bound-object patterns even if NDV.
                // stats aren't available (they'll just be false).
                inputs.insert("used-values-ndv?".to_string(), json!(false));
                inputs.insert("clamped-to-one?".to_string(), json!(false));
            }
            if let Some(n) = inp.ndv_subjects {
                inputs.insert("ndv-subjects".to_string(), json!(n));
            }
            if let Some(cc) = inp.class_count {
                inputs.insert("class-count".to_string(), json!(cc));
            }
            inputs.insert("fallback".to_string(), json!(inp.fallback));
        }

        json!({
            "type": typ,
            "pattern": triple_pattern_to_user_object(tp, vars, compactor),
            "selectivity": selectivity,
            "inputs": JsonValue::Object(inputs),
        })
    };

    // Original order is the query's triple pattern order.
    let original = JsonValue::Array(triples_in_order.iter().map(to_entry).collect());

    // Optimized order is ExplainPlan's optimized order.
    let optimized = JsonValue::Array(
        explain
            .optimized_patterns
            .iter()
            .filter_map(|pd| {
                // parse the pd.pattern back into a TriplePattern isn't worth it; instead,
                // find the matching TriplePattern by its formatted string.
                triples_in_order
                    .iter()
                    .find(|tp| fluree_db_query::explain::format_pattern(tp) == pd.pattern)
            })
            .map(to_entry)
            .collect(),
    );

    (original, optimized)
}

/// What an explain knows of the view it plans for, beyond its snapshot.
#[derive(Default, Clone, Copy)]
pub(crate) struct ExplainScope<'a> {
    /// The executor's semantic-elision gate for the view (root policy), before
    /// the query's own union default graph closes it.
    pub allow_semantic_elision: bool,
    /// The view, for the planner stats execution reads
    /// ([`fluree_db_query::query_planner_stats_view`]). `None` plans from the
    /// snapshot's own indexed stats, as the snapshot-only entry points and a
    /// governed view (whose snapshot carries none) do.
    pub db: Option<fluree_db_core::GraphDbRef<'a>>,
    /// Whether a query on the view can read a union default graph at all.
    pub union_eligible: bool,
    /// Whether it does when the query does not say (the view's or the
    /// ledger's setting).
    pub union_by_default: bool,
    /// The view, for the union default graph a query reads
    /// ([`crate::view::union_default_graph_of`]); `None` where
    /// no union is possible.
    pub union_view: Option<&'a crate::GraphDb>,
}

impl ExplainScope<'_> {
    /// Execution's semantic-elision gate for a query that asks for
    /// `requested_union` (its own union-default-graph switch): root policy, and
    /// no union default graph, which reads past the default graph's stats. The
    /// query's switch decides, then the view's or ledger's default, and only
    /// where a union is possible at all.
    fn allows_semantic_elision(&self, requested_union: Option<bool>) -> bool {
        self.allow_semantic_elision && !self.reads_union(requested_union)
    }

    /// Whether a query that asks for `requested_union` reads a union default
    /// graph: its own switch, then the view's or ledger's default, where a
    /// union is possible at all.
    fn reads_union(&self, requested_union: Option<bool>) -> bool {
        self.union_eligible && requested_union.unwrap_or(self.union_by_default)
    }

    /// The union default graph such a query reads, which execution plans
    /// over as a dataset (`execute_view_read`).
    fn union_dataset(
        &self,
        requested_union: Option<bool>,
    ) -> Option<fluree_db_query::dataset::DataSet<'_>> {
        if !self.reads_union(requested_union) {
            return None;
        }
        self.union_view
            .map(|view| crate::view::union_default_graph_of(view, None))
    }
}

/// Shared explain logic operating on an already-parsed query.
///
/// Both JSON-LD and SPARQL entry points parse into `(VarRegistry, Query)`
/// and then delegate here.  The `query_echo` value is placed in the `"query"`
/// field of the response (JSON-LD echoes the original JSON object; SPARQL echoes
/// the raw SPARQL string).  `where_clause` is optionally included in the
/// no-stats early-return path (only meaningful for JSON-LD).
/// `scope.allow_semantic_elision` must match the executor's gate for the same view
/// (root policy), or the physical plan omits rewrites that execution applies.
fn explain_from_parsed(
    snapshot: &fluree_db_core::LedgerSnapshot,
    vars: &VarRegistry,
    parsed: &Query,
    query_echo: JsonValue,
    where_clause: Option<JsonValue>,
    scope: &ExplainScope<'_>,
) -> Result<JsonValue> {
    let compactor = IriCompactor::new(snapshot.shared_namespaces(), &parsed.context);

    // Extract triple patterns in query order.
    // Normalize any IRI terms into SID when possible so that
    // stats lookups (which are SID-keyed) work for explain/optimization parity.
    let normalize_ref = |r: &Ref| -> Ref { normalize_ref_snap(snapshot, r) };
    let normalize_term = |t: &Term| -> Term { normalize_term_snap(snapshot, t) };

    /// Whether `patterns` are one group the seed look-ahead reorders as
    /// execution does: the root's, or a lone subquery's.
    fn one_look_ahead_group(patterns: &[Pattern]) -> bool {
        match patterns {
            [Pattern::Subquery(sq)] => one_look_ahead_group(&sq.patterns),
            _ => fluree_db_query::seed_look_ahead_group(patterns),
        }
    }

    fn collect_triples_in_order(
        out: &mut Vec<TriplePattern>,
        patterns: &[Pattern],
        normalize_ref: &impl Fn(&Ref) -> Ref,
        normalize_term: &impl Fn(&Term) -> Term,
    ) {
        for p in patterns {
            match p {
                Pattern::Triple(tp) => out.push(TriplePattern {
                    s: normalize_ref(&tp.s),
                    p: normalize_ref(&tp.p),
                    o: normalize_term(&tp.o),
                    dtc: tp.dtc.clone(),
                }),
                Pattern::Optional(inner)
                | Pattern::Minus(inner)
                | Pattern::Exists(inner)
                | Pattern::NotExists(inner) => {
                    collect_triples_in_order(out, inner, normalize_ref, normalize_term);
                }
                Pattern::Union(branches) => {
                    for branch in branches {
                        collect_triples_in_order(out, branch, normalize_ref, normalize_term);
                    }
                }
                Pattern::Graph { patterns, .. } => {
                    collect_triples_in_order(out, patterns, normalize_ref, normalize_term);
                }
                Pattern::Service(sp) => {
                    collect_triples_in_order(out, &sp.patterns, normalize_ref, normalize_term);
                }
                Pattern::Subquery(sq) => {
                    collect_triples_in_order(out, &sq.patterns, normalize_ref, normalize_term);
                }
                // The `DefaultGraphSource` wrapper is introduced by the
                // edge-annotation expansion to keep a chain per-source-
                // correlated under a default-graph union. For explain
                // purposes the triples inside it are the ones the optimizer
                // sees, so recurse like `Graph` does.
                Pattern::DefaultGraphSource { patterns, .. } => {
                    collect_triples_in_order(out, patterns, normalize_ref, normalize_term);
                }
                // Non-triple patterns (FILTER, BIND, VALUES, SEARCH, etc.) don't contribute
                // to triple-level selectivity scoring.
                _ => {}
            }
        }
    }

    // Expand edge-annotation IR into the same chain the executor uses
    // (`Pattern::EdgeAnnotation` → body + the reifier's link + base edge).
    // Without this, edge-annotation queries appear as empty in `/explain`
    // output because `collect_triples_in_order` doesn't descend into those
    // container patterns. A single ledger's default graph is one graph.
    let expanded_patterns = expand_edge_annotation_patterns_for(&parsed.patterns, false);

    let mut triples_in_order = Vec::new();
    collect_triples_in_order(
        &mut triples_in_order,
        &expanded_patterns,
        &normalize_ref,
        &normalize_term,
    );

    let allow_semantic_elision = scope.allows_semantic_elision(parsed.union_default_graph);
    let execution_stats = scope
        .db
        .and_then(|db| fluree_db_query::query_planner_stats_view(db, allow_semantic_elision));
    let stats_view: Option<std::sync::Arc<StatsView>> = execution_stats.or_else(|| {
        snapshot.stats.as_ref().map(|stats| {
            std::sync::Arc::new(StatsView::from_db_stats_with_namespaces(stats, snapshot))
        })
    });
    let stats_available = stats_view
        .as_deref()
        .map(fluree_db_core::StatsView::has_property_stats)
        .unwrap_or(false);
    // The goal execution plans the root for, so every view below shows the
    // order that runs (a small LIMIT keeps the greedy start).
    let row_goal = fluree_db_query::root_row_goal(parsed, stats_view.as_deref());
    let execution_hints =
        explain_execution_hints_for_goal(&expanded_patterns, stats_view.as_deref(), row_goal);

    // Compound-aware logical plan: the join order `planner::reorder_patterns`
    // produces (the same routine execution uses), rendered with user-facing
    // IRIs. Computed even without stats (the planner falls back to heuristic
    // estimates), so the planned order is always visible.
    let logical_value = {
        let normalized: Vec<Pattern> = parsed
            .patterns
            .iter()
            .cloned()
            .map(|p| normalize_pattern(snapshot, p))
            .collect();
        let ordered = fluree_db_query::planner::reorder_patterns_for_goal(
            &normalized,
            stats_view.as_deref(),
            &fluree_db_query::planner::SeedVars::default(),
            row_goal,
        );
        // Thread the evolving bound-var set through the ordered plan so each node's
        // estimate is context-aware (a bound-subject scan, not a full predicate scan).
        let mut bound: HashSet<VarId> = HashSet::new();
        let pins = fluree_db_query::planner::link_pins(&ordered);
        JsonValue::Array(
            ordered
                .iter()
                .map(|p| {
                    let n = logical_node(p, vars, &compactor, stats_view.as_deref(), &pins, &bound);
                    bound.extend(p.produced_vars());
                    n
                })
                .collect(),
        )
    };

    // Planned physical plan: build the REAL operator tree (pure — no `open()`,
    // no I/O) and walk it via `Operator::describe`. This reflects fast-path /
    // count-planner / fold selection that the pattern-level views cannot show.
    // It is built from `parsed`; the reasoning/geo rewrites the executor applies
    // in `prepare` *before* building are not yet reflected here. Best-effort: a
    // build error (e.g. an unbound select var the executor would reject) is
    // surfaced in-band rather than failing the whole explain.
    let physical_value = {
        // One ledger's default graph, or the union of its graphs, as the
        // query runs over it.
        let union = scope.union_dataset(parsed.union_default_graph);
        let planning = fluree_db_query::PlanningContext::current()
            .with_dataset_scope(union.as_ref())
            .with_semantic_elision(allow_semantic_elision);
        let stats_arc = stats_view.clone();
        match fluree_db_query::build_operator_tree(parsed, stats_arc, &planning) {
            Ok(op) => serde_json::to_value(op.describe()).unwrap_or(JsonValue::Null),
            Err(e) => json!({ "error": e.name_variables(vars).to_string() }),
        }
    };

    if !stats_available {
        let mut plan = serde_json::Map::new();
        plan.insert("optimization".into(), json!("none"));
        plan.insert("reason".into(), json!("No statistics available"));
        plan.insert("execution-hints".into(), json!(execution_hints));
        plan.insert("logical".into(), logical_value);
        plan.insert("physical".into(), physical_value);
        if let Some(wc) = where_clause {
            plan.insert("where-clause".into(), wc);
        }
        return Ok(json!({
            "query": query_echo,
            "plan": JsonValue::Object(plan)
        }));
    }

    let explain = fluree_db_query::explain_patterns_of_group(
        &triples_in_order,
        stats_view.as_deref(),
        row_goal,
        one_look_ahead_group(&expanded_patterns),
    );
    let (original, optimized) =
        plan_patterns_to_json(&explain, &triples_in_order, vars, &compactor);

    // Minimal statistics summary (stable + useful).
    let total_flakes = snapshot.stats.as_ref().map(|s| s.flakes).unwrap_or(0);
    let statistics = json!({
        "total-flakes": total_flakes,
    });

    Ok(json!({
        "query": query_echo,
        "plan": {
            "optimization": status_to_str(explain.optimization),
            "statistics-available": explain.statistics_available,
            "statistics": statistics,
            "execution-hints": execution_hints,
            "logical": logical_value,
            "physical": physical_value,
            "original": original,
            "optimized": optimized
        }
    }))
}

/// Explain a JSON-LD query against a LedgerSnapshot.
///
/// Returns a JSON object like:
/// `{ "query": <parsed/echo>, "plan": { ... } }`
pub async fn explain_jsonld(
    snapshot: &fluree_db_core::LedgerSnapshot,
    query_json: &JsonValue,
) -> Result<JsonValue> {
    let mut vars = VarRegistry::new();
    let parsed = parse_query(query_json, snapshot, &mut vars, None)
        .map_err(|e| ApiError::query(format!("Explain parse error: {e}")))?;

    let query_obj = query_json
        .as_object()
        .ok_or_else(|| ApiError::query("Query must be an object"))?;
    let where_clause = query_obj.get("where").cloned();

    explain_from_parsed(
        snapshot,
        &vars,
        &parsed,
        query_json.clone(),
        where_clause,
        &ExplainScope::default(),
    )
}

/// Explain a JSON-LD query against a LedgerSnapshot, using a default JSON-LD context.
///
/// This mirrors query execution behavior: if the query provides no `@context`,
/// `default_context` is used.
pub async fn explain_jsonld_with_default_context(
    snapshot: &fluree_db_core::LedgerSnapshot,
    query_json: &JsonValue,
    default_context: Option<&JsonValue>,
) -> Result<JsonValue> {
    explain_jsonld_for_view(
        snapshot,
        query_json,
        default_context,
        &ExplainScope::default(),
    )
}

pub(crate) fn explain_jsonld_for_view(
    snapshot: &fluree_db_core::LedgerSnapshot,
    query_json: &JsonValue,
    default_context: Option<&JsonValue>,
    scope: &ExplainScope<'_>,
) -> Result<JsonValue> {
    let (vars, parsed) = parse_jsonld_query(query_json, snapshot, default_context, None)?;

    let query_obj = query_json
        .as_object()
        .ok_or_else(|| ApiError::query("Query must be an object"))?;
    let where_clause = query_obj.get("where").cloned();

    explain_from_parsed(
        snapshot,
        &vars,
        &parsed,
        query_json.clone(),
        where_clause,
        scope,
    )
}

/// Explain a SPARQL query against a LedgerSnapshot.
///
/// Returns a JSON object like:
/// `{ "query": "<sparql string>", "plan": { ... } }`
pub async fn explain_sparql(
    snapshot: &fluree_db_core::LedgerSnapshot,
    sparql: &str,
) -> Result<JsonValue> {
    explain_sparql_for_view(snapshot, sparql, None, None, &ExplainScope::default())
}

/// Explain an openCypher query against a LedgerSnapshot.
///
/// Lowers the Cypher statement to the shared query IR (resolving bare
/// labels/keys via `default_context`, exactly like execution) and returns the
/// same `{ "query": ..., "plan": { ... } }` report as the SPARQL/JSON-LD
/// explains.
pub async fn explain_cypher(
    snapshot: &fluree_db_core::LedgerSnapshot,
    cypher: &str,
    default_context: Option<&JsonValue>,
    params: Option<&fluree_db_cypher::ParamMap>,
) -> Result<JsonValue> {
    explain_cypher_for_view(
        snapshot,
        cypher,
        default_context,
        params,
        &ExplainScope::default(),
    )
}

pub(crate) fn explain_cypher_for_view(
    snapshot: &fluree_db_core::LedgerSnapshot,
    cypher: &str,
    default_context: Option<&JsonValue>,
    params: Option<&fluree_db_cypher::ParamMap>,
    scope: &ExplainScope<'_>,
) -> Result<JsonValue> {
    let (vars, parsed) = crate::query::helpers::parse_cypher_to_ir(
        cypher,
        snapshot,
        default_context,
        params,
        None,
        None,
    )?;

    explain_from_parsed(snapshot, &vars, &parsed, json!(cypher), None, scope)
}

/// Explain a SPARQL query against a LedgerSnapshot, using a default JSON-LD context.
///
/// The `default_context` is used for prefix expansion during parsing and for
/// user-facing IRI compaction in the plan output.
pub async fn explain_sparql_with_default_context(
    snapshot: &fluree_db_core::LedgerSnapshot,
    sparql: &str,
    default_context: Option<&JsonValue>,
) -> Result<JsonValue> {
    explain_sparql_for_view(
        snapshot,
        sparql,
        default_context,
        None,
        &ExplainScope::default(),
    )
}

pub(crate) fn explain_sparql_for_view(
    snapshot: &fluree_db_core::LedgerSnapshot,
    sparql: &str,
    default_context: Option<&JsonValue>,
    params: Option<&fluree_db_sparql::ParamMap>,
    scope: &ExplainScope<'_>,
) -> Result<JsonValue> {
    let (vars, parsed) =
        parse_sparql_to_ir(None, sparql, snapshot, default_context, params, false)?;

    explain_from_parsed(snapshot, &vars, &parsed, json!(sparql), None, scope)
}

#[cfg(test)]
mod tests {
    use super::ExplainScope;

    /// The gate execution applies (`execute_view_read`): root policy and no
    /// union default graph, the query's own switch first, then the view's or
    /// ledger's default, and a union only where one is possible.
    #[test]
    fn explain_elides_only_where_execution_does() {
        let scope = |root, union_eligible, union_by_default| ExplainScope {
            allow_semantic_elision: root,
            db: None,
            union_eligible,
            union_by_default,
            union_view: None,
        };
        for (root, eligible, by_default, requested, allows) in [
            (true, false, false, None, true),
            (true, true, false, None, true),
            (true, true, false, Some(true), false),
            (true, true, true, None, false),
            (true, true, true, Some(false), true),
            (true, false, true, Some(true), true),
            (false, false, false, None, false),
        ] {
            assert_eq!(
                scope(root, eligible, by_default).allows_semantic_elision(requested),
                allows,
                "root {root}, union possible {eligible}, by default {by_default}, requested {requested:?}"
            );
        }
    }
}
