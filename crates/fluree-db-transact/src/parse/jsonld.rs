//! JSON-LD transaction parser
//!
//! This module parses JSON-LD transaction documents into the Transaction IR.
//! Supports parsing of insert, upsert, and update transactions with proper
//! JSON-LD context expansion.
//!
//! # Architecture
//!
//! This parser reuses the query parser for WHERE clauses to ensure consistent
//! semantics (OPTIONAL, UNION, FILTER, etc.) between queries and transactions.
//! Only INSERT/DELETE templates are parsed here, which generate flakes rather
//! than match patterns.

use super::edge_annotations::{lower_expanded, Clause, Lowering};
use super::txn_meta::extract_txn_meta;
use crate::error::{Result, TransactError};
use crate::ir::{
    AddressName, GraphName, GraphScope, GraphSel, InlineValues, TemplateGraph, TemplateTerm,
    TemplateTripleTerm, TripleTemplate, Txn, TxnOpts, TxnType, ValuesCell, WriteGraphs,
};
use crate::namespace::NamespaceRegistry;
use fluree_db_core::dataset_ref::GraphIri;
use fluree_db_core::list_index;
use fluree_db_core::DatatypeConstraint;
use fluree_db_core::FlakeValue;
use fluree_db_query::parse::options::is_reasoning_key;
use fluree_db_query::parse::{
    parse_where_with_counters, JsonLdParseCtx, JsonLdParsePolicy, PathAliasMap, UnresolvedQuery,
};
use fluree_db_query::VarRegistry;
use fluree_graph_json_ld::{
    classify_graph_value, expand_with_context_policy, expand_with_root_context, iri_named_graph,
    is_keyword_form, node_graph, GraphValue, NodeGraph, ParsedContext,
};
use fluree_vocab::{
    rdf::{self, TYPE},
    rdf_names,
};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Parse a JSON-LD transaction into the Transaction IR
///
/// The transaction format depends on the transaction type:
///
/// ## Insert
/// ```json
/// {
///   "@context": {"ex": "http://example.org/"},
///   "@id": "ex:alice",
///   "ex:name": "Alice",
///   "ex:age": 30
/// }
/// ```
///
/// ## Upsert
/// Same as insert, but existing values for provided predicates are deleted first.
///
/// ## Update (SPARQL-style)
/// ```json
/// {
///   "@context": {"ex": "http://example.org/"},
///   "where": { "@id": "?s", "ex:name": "?name" },
///   "delete": { "@id": "?s", "ex:name": "?name" },
///   "insert": { "@id": "?s", "ex:name": "New Name" }
/// }
/// ```
///
/// `ledger_id` is the ledger the transaction targets (`name:branch`); graph
/// names resolve against it (the `config` keyword and the ledger's own
/// reserved graph IRIs).
pub fn parse_transaction(
    json: &Value,
    txn_type: TxnType,
    opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
) -> Result<Txn> {
    parse_rooted(json, txn_type, opts, ns_registry, ledger_id, None)
}

/// [`parse_transaction`], with the request's own graph as the fixed root
/// scope when `request_graph` is `Some` (graph insert / sync).
fn parse_rooted(
    json: &Value,
    txn_type: TxnType,
    mut opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
    request_graph: Option<&GraphSel>,
) -> Result<Txn> {
    // Pull `lpgEdgeLifecycle` from the transaction's `opts` block when
    // the programmatic `TxnOpts::lpg_edge_lifecycle` is unset. This
    // mirrors how `strictCompactIri` is read from the JSON when the
    // builder doesn't override it.
    //
    // Resolved BEFORE the lowering passes so they can branch on it —
    // an empty `@annotation: {}` is a no-op in RDF mode but mints a
    // fresh property-less annotation subject in LPG mode (a Cypher
    // relationship retains identity even without properties).
    if opts.lpg_edge_lifecycle.is_none() {
        opts.lpg_edge_lifecycle = json
            .as_object()
            .and_then(|m| m.get("opts"))
            .and_then(|v| v.as_object())
            .and_then(|o| o.get("lpgEdgeLifecycle"))
            .and_then(Value::as_bool);
    }
    let lpg_mode = opts.lpg_edge_lifecycle.unwrap_or(false);

    // Requested SHACL validation mode ("warn" / "reject"), same JSON-over-
    // programmatic precedence as the opts above. Whether the request is
    // honored is decided later against the ledger config's override control
    // (see TxnOpts::validation_mode); an unrecognized string is ignored.
    if opts.validation_mode.is_none() {
        opts.validation_mode = json
            .as_object()
            .and_then(|m| m.get("opts"))
            .and_then(|v| v.as_object())
            .and_then(|o| o.get("validationMode"))
            .and_then(Value::as_str)
            .and_then(fluree_db_core::ledger_config::ValidationMode::parse_opt);
    }

    // The request's own constraints (`opts.shapes`, `opts.uniqueProperties`),
    // same precedence. Read here, where every surface parses a JSON
    // transaction (the server, the embedded API, the CLI), so none drops them
    // and leaves the caller believing its data was checked. Whether they
    // apply is decided at staging (override control, policy scope).
    read_body_constraints(json, &mut opts)?;
    refuse_query_only_opts(json, txn_type)?;

    let reject_unmapped_terms = match opts.reject_unmapped_terms {
        Some(setting) => setting,
        None => match json.get("opts").and_then(|o| o.get("rejectUnmappedTerms")) {
            None => false,
            Some(Value::Bool(setting)) => *setting,
            Some(_) => {
                return Err(TransactError::Parse(
                    "opts.rejectUnmappedTerms must be true or false".into(),
                ))
            }
        },
    };

    // The document's top-level context, read once: every stage below
    // resolves against it, and the expander does not apply it again.
    let root = top_context(json, reject_unmapped_terms)
        .map_err(|e| TransactError::Parse(format!("failed to parse @context: {e}")))?;

    // Each clause is expanded once. Reserved predicates are refused in that
    // expansion, which is the document as written, by the IRIs the parser
    // writes; then the annotations in it are lowered, from the same IRIs. An
    // update's `where` and `values` get the check a query's clauses get.
    let annotated = super::edge_annotations::document_has_annotation_keys(json);
    if matches!(txn_type, TxnType::Update) {
        for clause in ["where", "values"] {
            if let Some(value) = json.get(clause) {
                fluree_db_query::parse::reject_reserved_iris_in_clause(value, &root)
                    .map_err(|e| TransactError::UnsupportedFeature(e.to_string()))?;
            }
        }
    }
    let pass = ExpandedPass::for_document(annotated, lpg_mode);

    let mut txn = match txn_type {
        TxnType::Insert | TxnType::Upsert => parse_data(
            json,
            &root,
            pass,
            txn_type,
            opts,
            ns_registry,
            ledger_id,
            request_graph,
        )?,
        TxnType::Update => parse_update(json, &root, pass, opts, ns_registry, ledger_id)?,
    };
    if annotated {
        refuse_annotations_under_a_variable_graph(&txn.insert_templates)?;
        refuse_annotations_under_a_variable_graph(&txn.delete_templates)?;
        super::edge_annotations::fold_slots_into_links(&mut txn.insert_templates)?;
        super::edge_annotations::fold_slots_into_links(&mut txn.delete_templates)?;
    }
    Ok(txn)
}

/// Refuse a query option in a transaction rather than ignore it, as a SPARQL
/// update refuses the matching pragma.
///
/// - `opts.unionDefaultGraph` widens a query's default graph, and an update's
///   `where` reads the default graph alone.
/// - The reasoning keys a query reads
///   ([`REASONING_KEYS`](fluree_db_query::parse::options::REASONING_KEYS)) choose what a
///   query derives, and a write evaluates no reasoning: an update's `where`
///   matches stored facts only. Ignored, such a key made an update whose
///   `where` names a derived fact match nothing and commit nothing, which
///   reads exactly like "the rules derived nothing". The keys are refused in
///   `opts` on every write, and at the top level of an update, whose
///   top-level keys are the request's own; an insert's or upsert's top-level
///   keys are its data. Any value is refused, `"reasoning": "none"`
///   included, as the SPARQL pragma is and `opts.unionDefaultGraph` is even
///   as `false`: should writes ever evaluate reasoning, accepting `none` then
///   breaks no one, where refusing it later would.
fn refuse_query_only_opts(json: &Value, txn_type: TxnType) -> Result<()> {
    let Some(body) = json.as_object() else {
        return Ok(());
    };
    let opts = body.get("opts").and_then(Value::as_object);
    if opts.is_some_and(|o| o.contains_key("unionDefaultGraph")) {
        return Err(TransactError::Parse(
            "opts.unionDefaultGraph applies to queries, not updates".to_string(),
        ));
    }
    let top_level = matches!(txn_type, TxnType::Update).then_some(body);
    for (prefix, keys) in [("", top_level), ("opts.", opts)] {
        let Some(keys) = keys else {
            continue;
        };
        if let Some(key) = keys.keys().find(|key| is_reasoning_key(key)) {
            return Err(TransactError::Parse(format!(
                "`{prefix}{key}` applies to queries, not updates: a write does not \
                 evaluate reasoning, so an update's where clause matches stored facts only"
            )));
        }
    }
    Ok(())
}

/// Fill `opts.shapes` and `opts.unique_properties` from the body's `opts`
/// block where the caller set neither: `shapes` a JSON-LD object or an array
/// of them, `uniqueProperties` an array of property IRI strings (an empty one
/// means none). A malformed value is refused rather than ignored.
fn read_body_constraints(json: &Value, opts: &mut TxnOpts) -> Result<()> {
    let Some(body_opts) = json
        .as_object()
        .and_then(|m| m.get("opts"))
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    if opts.shapes.is_none() {
        if let Some(shapes) = body_opts.get("shapes") {
            let well_formed = match shapes {
                Value::Object(_) => true,
                Value::Array(items) => items.iter().all(Value::is_object),
                _ => false,
            };
            if !well_formed {
                return Err(TransactError::Parse(
                    "opts.shapes must be a JSON-LD object or an array of JSON-LD objects"
                        .to_string(),
                ));
            }
            opts.shapes = Some(shapes.clone());
        }
    }
    if opts.unique_properties.is_none() {
        if let Some(raw) = body_opts.get("uniqueProperties") {
            let iris = raw
                .as_array()
                .and_then(|items| {
                    items
                        .iter()
                        .map(|v| v.as_str().map(str::to_string))
                        .collect::<Option<Vec<String>>>()
                })
                .ok_or_else(|| {
                    TransactError::Parse(
                        "opts.uniqueProperties must be an array of property IRI strings"
                            .to_string(),
                    )
                })?;
            if !iris.is_empty() {
                opts.unique_properties = Some(iris);
            }
        }
    }
    Ok(())
}

/// An edge annotation under a variable graph (`["graph", "?g", …]` or
/// `"@graph": "?g"`) would anchor its reifier to the graph the WHERE binds,
/// which flake generation cannot write as an object. Refused here, with a
/// message saying why, instead of failing there.
fn refuse_annotations_under_a_variable_graph(templates: &[TripleTemplate]) -> Result<()> {
    let annotated_under_a_variable = templates.iter().any(|t| {
        matches!(t.graph, TemplateGraph::Var(_))
            && matches!(&t.predicate, TemplateTerm::Sid(p) if crate::ir::is_reifies_subject(p))
    });
    if annotated_under_a_variable {
        return Err(TransactError::Parse(
            "edge annotations are not supported under a variable graph; name the graph \
             (an IRI, a compact IRI or a keyword) where an annotated edge is written"
                .to_string(),
        ));
    }
    Ok(())
}

/// Parse a graph-sync transaction (see [`Txn::sync_graph`]).
///
/// The payload is an ordinary insert-shaped JSON-LD document describing the
/// target graph's DESIRED full contents, parsed as [`parse_graph_insert`]
/// does, with the sync directive stamped on the transaction. An explicitly
/// empty document (`"@graph": []`) means "the graph's desired contents are
/// empty"; the API layer gates that behind an explicit opt-in before it
/// becomes a whole-graph clear.
pub fn parse_sync_transaction(
    json: &Value,
    graph: &GraphSel,
    opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
) -> Result<Txn> {
    // A malformed target is refused under the label staging's own check of
    // it uses.
    if let GraphSel::Graph(iri) = graph {
        GraphIri::parse(iri).map_err(|e| TransactError::Parse(format!("sync target: {e}")))?;
    }
    let mut txn = parse_graph_insert(json, graph, opts, ns_registry, ledger_id)?;
    txn.sync_graph = Some(graph.clone());
    Ok(txn)
}

/// Parse an insert whose triples all land in `graph`, the default graph or
/// one named graph, named by the caller rather than by the payload.
///
/// Parsing is exactly insert parsing (same context handling, annotation
/// lowering, txn-meta extraction) with `graph` as the root scope. Differences
/// from insert:
/// - an empty document ([`is_empty_document`]) parses to an empty
///   transaction instead of an error;
/// - a payload that addresses any other graph itself (a graph selector naming
///   another graph, or a named-graph object) is rejected: the scope is
///   exactly one graph.
pub fn parse_graph_insert(
    json: &Value,
    graph: &GraphSel,
    opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
) -> Result<Txn> {
    if is_empty_document(json) {
        // Nothing to parse, but the request's options still count: a query
        // option here is refused, as it is on a document with nodes.
        refuse_query_only_opts(json, TxnType::Insert)?;
        let mut txn = Txn::insert().with_opts(opts);
        if let GraphName::Iri(iri) = request_graph_name(graph)? {
            txn.write_graphs.insert(iri.as_str().to_string());
        }
        return Ok(txn);
    }
    // Reifier bundles land in the request graph's root scope, which anchors
    // them to it (`GraphScope::emit`).
    parse_rooted(
        json,
        TxnType::Insert,
        opts,
        ns_registry,
        ledger_id,
        Some(graph),
    )
}

/// Whether a JSON-LD write document holds no nodes: `[]`, or an envelope
/// whose `@graph` is `[]`. (With an `@id`, an empty `@graph` is an empty
/// JSON-LD named graph, which a graph write refuses.)
pub fn is_empty_document(json: &Value) -> bool {
    match json {
        Value::Array(nodes) => nodes.is_empty(),
        Value::Object(obj) => {
            matches!(
                fluree_graph_json_ld::doc_shape(obj),
                Ok(fluree_graph_json_ld::DocShape::Envelope)
            ) && obj
                .get("@graph")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
        }
        _ => false,
    }
}

/// The graph a graph insert / sync request names, as a write-side name.
fn request_graph_name(graph: &GraphSel) -> Result<GraphName> {
    match graph {
        GraphSel::Default => Ok(GraphName::Default),
        GraphSel::Graph(iri) => GraphIri::parse(iri)
            .map(GraphName::Iri)
            .map_err(|e| TransactError::Parse(format!("target graph: {e}"))),
    }
}

/// The strict compact-IRI policy: the programmatic option, else the
/// document's `opts.strictCompactIri`, else strict.
fn strict_compact_iri(opts: &TxnOpts, json: &Value) -> bool {
    opts.strict_compact_iri
        .or_else(|| {
            use fluree_db_query::parse::policy::parse_strict_compact_iri_opt;
            json.as_object().and_then(parse_strict_compact_iri_opt)
        })
        .unwrap_or(true)
}

/// Whether an expanded document names a node with `@id`. When it yields no
/// triples, such a node has only its `@id`.
fn names_a_node(expanded: &Value) -> bool {
    match expanded {
        Value::Array(items) => items.iter().any(names_a_node),
        Value::Object(obj) => obj.contains_key("@id") || obj.values().any(names_a_node),
        _ => false,
    }
}

/// Parse an insert or upsert document.
///
/// Upsert parses exactly as insert; the upsert logic (query existing values,
/// retract them) happens in staging.
///
/// The root scope is the default graph, or the request's graph for a graph
/// insert / sync (`request_graph`), which the payload may not leave.
#[allow(clippy::too_many_arguments)]
fn parse_data(
    json: &Value,
    context: &ParsedContext,
    pass: ExpandedPass,
    txn_type: TxnType,
    opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
    request_graph: Option<&GraphSel>,
) -> Result<Txn> {
    let strict = strict_compact_iri(&opts, json);

    // Extract transaction metadata (only from envelope-form documents with @graph)
    let txn_meta = extract_txn_meta(json, context, ns_registry, strict)?;

    // Strip top-level `opts` so it is not expanded as data (single-object form)
    let json_for_expand = strip_opts_for_expansion(json, context)?;
    let mut expanded = expand_with_root_context(&json_for_expand, context, strict)?;
    let mut lowering = pass.lowering(0);
    check_and_lower(
        &mut expanded,
        lowering.as_mut().map(|l| (Clause::Assert, l)),
        None,
    )?;

    let no_aliases = HashMap::new();
    let mut blanks = BlankIssuer::default();
    let (templates, vars, write_graphs) = loop {
        let mut vars = VarRegistry::new();
        let mut write_graphs = WriteGraphs::new();
        let root = match request_graph {
            Some(graph) => write_graphs.scope(request_graph_name(graph)?),
            None => GraphScope::default_graph(),
        };
        let mut ctx = TemplateParseCtx::new(
            context,
            &mut vars,
            ns_registry,
            false,
            strict,
            &mut write_graphs,
            &no_aliases,
            ledger_id,
            GraphRole::Data,
            &mut blanks,
        );
        if request_graph.is_some() {
            ctx.fixed_root = Some(root.clone());
        }
        let templates = parse_expanded_triples_with_ctx(&expanded, &root, &mut ctx)?;
        if !blanks.needs_reparse()? {
            break (templates, vars, write_graphs);
        }
    };
    if templates.is_empty() {
        if !names_a_node(&expanded) {
            return Err(TransactError::Parse(
                "the payload has no triples; there is nothing to add".to_string(),
            ));
        }
        let (verb, noun) = match txn_type {
            TxnType::Upsert => ("Upsert", "upsert"),
            _ => ("Insert", "insert"),
        };
        return Err(TransactError::Parse(format!(
            "{verb} must contain at least one predicate or @type (an object with only @id is not a valid {noun})"
        )));
    }

    let txn = match txn_type {
        TxnType::Upsert => Txn::upsert(),
        _ => Txn::insert(),
    };
    let mut txn = txn
        .with_inserts(templates)
        .with_vars(vars)
        .with_opts(opts)
        .with_txn_meta(txn_meta);
    txn.write_graphs = write_graphs.into_iris();
    Ok(txn)
}

/// Parse an update transaction (SPARQL-style with WHERE/DELETE/INSERT)
///
/// This function reuses the query parser for WHERE clauses, ensuring consistent
/// semantics (OPTIONAL, UNION, FILTER, etc.) between queries and transactions.
///
/// The WHERE clause is parsed to `Vec<UnresolvedPattern>` (keeping IRIs as strings).
/// These patterns are lowered to `Pattern` during staging, when we have access to
/// the ledger's database for IRI encoding.
fn parse_update(
    json: &Value,
    context: &ParsedContext,
    pass: ExpandedPass,
    opts: TxnOpts,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
) -> Result<Txn> {
    let obj = json
        .as_object()
        .ok_or_else(|| TransactError::Parse("Update transaction must be an object".to_string()))?;

    // An ignored modifier such as `limit` could turn a bounded delete into
    // one over every match. Check only the keys of the update itself.
    let mut has_write_clause = false;
    for key in obj.keys() {
        match key.as_str() {
            "insert" | "delete" => has_write_clause = true,
            "@context" | "ledger" | "graph" | "from" | "fromNamed" | "from-named" | "where"
            | "values" | "opts" | "txn-meta" => {}
            _ => {
                return Err(TransactError::Parse(format!(
                    "unknown top-level key {key:?} in JSON-LD update"
                )));
            }
        }
    }
    if !has_write_clause {
        return Err(TransactError::Parse(
            "update transaction must contain an \"insert\" or \"delete\" clause".to_string(),
        ));
    }

    let strict = strict_compact_iri(&opts, json);

    // Updates carry transaction metadata in the `txn-meta` sidecar.
    let txn_meta = extract_txn_meta(json, context, ns_registry, strict)?;

    // Optional WHERE dataset scoping using query-style dataset keys.
    // - `from.graph` (or `"from": "<graph IRI>"`, or `"from": ["<g1>", "<g2>"]`) scopes WHERE
    //   default graph(s) (USING equivalent; multiple graphs are merged for default-graph patterns)
    // - `fromNamed` (or legacy `from-named`) restricts visible named graphs for WHERE (USING NAMED equivalent)
    let where_named_graphs = parse_update_where_named_graphs(
        obj.get("fromNamed").or_else(|| obj.get("from-named")),
        context,
    )?;
    refuse_from_named_name_collisions(where_named_graphs.as_deref().unwrap_or_default())?;
    let from_named_aliases: HashMap<String, String> = where_named_graphs
        .as_ref()
        .map(|v| {
            v.iter()
                .filter_map(|g| g.alias.as_ref().map(|a| (a.clone(), g.iri.clone())))
                .collect()
        })
        .unwrap_or_default();

    // A `?` string in a template's value position is a variable when the
    // `where` or `values` mentions its name, and otherwise the string itself.
    let object_var_parsing = opts.object_var_parsing.unwrap_or(true);
    let mut mentioned = HashSet::new();
    for binder in [obj.get("where"), obj.get("values")].into_iter().flatten() {
        collect_var_mentions(binder, &mut mentioned);
    }

    // The template clauses and VALUES share one blank-node issuer; they are
    // parsed a second time only when a user `_:bN` label collided with an
    // anonymous node's (see `BlankIssuer`).
    let mut blanks = BlankIssuer::default();
    let mut clauses = loop {
        let clauses = parse_update_clauses(
            obj,
            context,
            strict,
            pass,
            ValueVars {
                enabled: object_var_parsing,
                mentioned: Some(&mentioned),
            },
            &from_named_aliases,
            ns_registry,
            ledger_id,
            &mut blanks,
        )?;
        if !blanks.needs_reparse()? {
            break clauses;
        }
    };
    let where_val = with_patterns(
        obj.get("where"),
        std::mem::take(&mut clauses.where_patterns),
    );

    let where_default_graph_iris =
        parse_update_where_default_graph_iris(obj.get("from"), context, &from_named_aliases)?
            .unwrap_or_else(|| clauses.template_root_iri.iter().cloned().collect());
    // A where node's `"@graph": "default"` names the ledger's default graph,
    // as a template's does. When the WHERE reads another default graph, the
    // where reads it as `GRAPH <urn:default>`.
    let default_by_name = !where_reads_ledger_default(&where_default_graph_iris, ledger_id);

    // Parse WHERE clause using the query parser
    // This reuses full pattern support (OPTIONAL, UNION, FILTER, etc.)
    // Variables remain as strings in UnresolvedPattern; they'll be assigned VarIds
    // during lowering in stage.rs using the same VarRegistry as INSERT/DELETE.
    let (where_patterns, reads_ledger_default_by_name) =
        if let Some(where_val) = where_val.as_deref() {
            let mut query = UnresolvedQuery::new(context.clone());
            let mut subject_counter: u32 = 0;
            let mut nested_counter: u32 = 0;
            let parse_policy = JsonLdParsePolicy {
                strict_compact_iri: strict,
            };
            // Graph names in the WHERE resolve as in the templates: this ledger's
            // keywords, the same `fromNamed` aliases, and `default` for the
            // ledger's default graph. A `["graph", …]` name the update's
            // `fromNamed` spells is that alias, even where it reads as a compact
            // IRI; any other compact IRI expands.
            let ctx = JsonLdParseCtx::new(context.clone(), PathAliasMap::new(), parse_policy)
                .with_graph_names(fluree_db_query::parse::GraphNameEnv {
                    ledger_id: Some(ledger_id.to_string()),
                    aliases: from_named_aliases.clone(),
                    default_by_name,
                })
                .with_dataset_names(from_named_aliases.keys().cloned().collect());
            parse_where_with_counters(
                where_val,
                &ctx,
                &mut query,
                &mut subject_counter,
                &mut nested_counter,
                object_var_parsing,
            )
            .map_err(|e| TransactError::Parse(format!("WHERE clause: {e}")))?;

            (query.patterns, ctx.reads_ledger_default())
        } else {
            (Vec::new(), false)
        };
    refuse_unbound_template_vars(&clauses, [where_val.as_deref(), obj.get("values")])?;

    let mut txn = Txn::update()
        .with_wheres(where_patterns)
        .with_deletes(clauses.delete)
        .with_inserts(clauses.insert)
        .with_vars(clauses.vars)
        .with_opts(opts)
        .with_txn_meta(txn_meta);
    txn.write_graphs = clauses.write_graphs.into_iris();
    txn.update_where_default_graph_iris = Some(where_default_graph_iris);
    txn.update_where_named_graphs = where_named_graphs;
    txn.update_where_names_ledger_default = reads_ledger_default_by_name;
    if let Some(values) = clauses.values {
        txn = txn.with_values(values);
    }
    Ok(txn)
}

/// Refuse a variable in an update's templates that its `where` and `values`
/// (`binders`) never mention. A value is such a variable only when they
/// mention it ([`ValueVars`]), so what is left is a node, a property, a type
/// or a graph: an IRI, which cannot start with `?`, that nothing can bind,
/// whose statements would silently never be written. A mention anywhere
/// counts, a filter or bind expression's included, so a variable the `where`
/// may bind is never refused; one it leaves unbound in a solution drops its
/// statements there, as in SPARQL.
fn refuse_unbound_template_vars(
    clauses: &UpdateClauses,
    binders: [Option<&Value>; 2],
) -> Result<()> {
    let mut mentioned = HashSet::new();
    for value in binders.into_iter().flatten() {
        collect_var_mentions(value, &mut mentioned);
    }
    for (clause, templates) in [("delete", &clauses.delete), ("insert", &clauses.insert)] {
        for template in templates {
            let mut unbound: Option<&str> = None;
            let mut check = |v: fluree_db_query::VarId| {
                let name = clauses.vars.name(v);
                if unbound.is_none() && !mentioned.contains(name) {
                    unbound = Some(name);
                }
            };
            for term in [&template.subject, &template.predicate, &template.object] {
                term.for_each_leaf(&mut |leaf| {
                    if let TemplateTerm::Var(v) = leaf {
                        check(*v);
                    }
                });
            }
            if let TemplateGraph::Var(v) = &template.graph {
                check(*v);
            }
            if let Some(name) = unbound {
                return Err(TransactError::Parse(format!(
                    "{name} in the update's {clause} is not in its where or values, so nothing \
                     binds it; an IRI cannot start with \"?\""
                )));
            }
        }
    }
    Ok(())
}

/// Every `?name` token in `value`'s strings and keys, and each whole string
/// that starts with `?`.
fn collect_var_mentions(value: &Value, out: &mut std::collections::HashSet<String>) {
    fn mentions(text: &str, out: &mut std::collections::HashSet<String>) {
        if text.starts_with('?') {
            out.insert(text.to_string());
        }
        let delimiter = |c: char| c.is_whitespace() || "()[]{},;\"'".contains(c);
        for token in text.split(delimiter).filter(|t| t.starts_with('?')) {
            out.insert(token.to_string());
        }
    }
    match value {
        Value::String(text) => mentions(text, out),
        Value::Array(items) => {
            for item in items {
                collect_var_mentions(item, out);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                mentions(key, out);
                collect_var_mentions(item, out);
            }
        }
        _ => {}
    }
}

/// An update's `where` with `patterns` (a retraction's, by selector) after
/// its own.
fn with_patterns(where_val: Option<&Value>, patterns: Vec<Value>) -> Option<Cow<'_, Value>> {
    if patterns.is_empty() {
        return where_val.map(Cow::Borrowed);
    }
    let items = match where_val {
        None => patterns,
        Some(Value::Array(items)) => items.iter().cloned().chain(patterns).collect(),
        Some(other) => std::iter::once(other.clone()).chain(patterns).collect(),
    };
    Some(Cow::Owned(Value::Array(items)))
}

/// Whether an update's WHERE, reading `iris` as its default graph (empty:
/// none named), reads the ledger's default graph and only it: no graph named,
/// or each one naming that graph (`urn:default`, or this ledger's own
/// address).
fn where_reads_ledger_default(iris: &[String], ledger_id: &str) -> bool {
    iris.is_empty()
        || fluree_db_core::LedgerId::parse(ledger_id).is_ok_and(|ledger| {
            let no_graphs = |_: &str| None;
            let target = fluree_db_core::TargetLedger::new(&ledger, &no_graphs);
            iris.iter().all(|iri| {
                matches!(
                    target.graph_position(iri),
                    fluree_db_core::GraphPosition::Default
                )
            })
        })
}

/// The parts of an update that name blank nodes: the `graph` key's scope,
/// the delete and insert templates, and VALUES.
struct UpdateClauses {
    vars: VarRegistry,
    write_graphs: WriteGraphs,
    /// The `graph` key's IRI, the WHERE's default graph unless `from` names
    /// one (SPARQL `WITH`).
    template_root_iri: Option<String>,
    delete: Vec<TripleTemplate>,
    insert: Vec<TripleTemplate>,
    values: Option<InlineValues>,
    /// The `where` patterns the delete's retractions by selector bind with.
    where_patterns: Vec<Value>,
}

#[allow(clippy::too_many_arguments)]
fn parse_update_clauses(
    obj: &serde_json::Map<String, Value>,
    context: &ParsedContext,
    strict: bool,
    pass: ExpandedPass,
    value_vars: ValueVars<'_>,
    from_named_aliases: &HashMap<String, String>,
    ns_registry: &mut NamespaceRegistry,
    ledger_id: &str,
    blanks: &mut BlankIssuer,
) -> Result<UpdateClauses> {
    let mut vars = VarRegistry::new();
    let mut write_graphs = WriteGraphs::new();
    let mut lowering = pass.lowering(super::edge_annotations::next_synth_var_index(obj));

    // Optional transaction-level default graph (SPARQL `WITH`): the root scope
    // of both template clauses, and the WHERE's default graph unless `from`
    // names one.
    let template_root = match obj.get("graph") {
        None => GraphScope::default_graph(),
        Some(graph_val) => {
            let GraphValue::Selector(raw) = classify_graph_value(graph_val) else {
                return Err(TransactError::Parse(
                    "graph must be a graph IRI (string, or {\"@id\": ...})".to_string(),
                ));
            };
            // `urn:default` names the default graph here, as SPARQL's
            // `WITH <urn:default>` does; as a template's own graph it is refused.
            let name = if raw == fluree_db_core::DEFAULT_GRAPH_IRI {
                GraphName::Default
            } else {
                TemplateParseCtx::new(
                    context,
                    &mut vars,
                    ns_registry,
                    false,
                    strict,
                    &mut write_graphs,
                    from_named_aliases,
                    ledger_id,
                    GraphRole::UpdateTemplate,
                    blanks,
                )
                .resolve_graph_name(raw, GraphRole::UpdateDefault)?
            };
            // Staging reads the scope's IRI through the ledger's graph-position
            // table, as every write position's: the ledger's own address
            // writes its default graph.
            write_graphs.scope(name)
        }
    };
    let template_root_iri = match template_root.graph() {
        TemplateGraph::Iri(iri) => Some(iri.to_string()),
        _ => None,
    };

    // Parse DELETE clause
    let delete = if let Some(delete_val) = obj.get("delete") {
        validate_type_fields(delete_val)?;
        let mut ctx = TemplateParseCtx::new(
            context,
            &mut vars,
            ns_registry,
            value_vars.enabled,
            strict,
            &mut write_graphs,
            from_named_aliases,
            ledger_id,
            GraphRole::UpdateTemplate,
            blanks,
        );
        ctx.value_vars = value_vars;
        ctx.lowering = lowering.as_mut().map(|l| (Clause::Retract, l));
        let templates = parse_update_templates_with_ctx(delete_val, &template_root, &mut ctx)?;
        // Blank nodes are not allowed in delete templates (mirrors SPARQL 1.1
        // Update §19.8 note 8 on the JSON-LD surface): a blank node denotes a
        // fresh node, so the retraction would skolemize a brand-new SID and
        // silently match nothing. Stable `_:fdb-` ids already resolved to
        // constant SIDs above, so they pass. Nested objects without `@id`
        // also mint blank nodes and are rejected the same way.
        if let Some(label) = first_blank_node_in_templates(&templates) {
            return Err(TransactError::Parse(format!(
                "blank node {label} is not allowed in delete: it denotes a fresh node and can \
                 never match existing data. Use a variable bound by \"where\", a concrete @id, \
                 or a Fluree stable _:fdb- id."
            )));
        }
        if templates.is_empty() {
            // An explicit empty delete (e.g. `"delete": []`) is a no-op.
            // Still reject structurally-empty deletes like `{ "@id": "ex:foo" }`.
            if matches!(delete_val, Value::Array(arr) if arr.is_empty()) {
                Vec::new()
            } else {
                return Err(TransactError::Parse(
                    "delete must contain at least one predicate or @type".to_string(),
                ));
            }
        } else {
            templates
        }
    } else {
        Vec::new()
    };

    // The delete's retractions by selector bind in `where` patterns of their
    // own, which the insert may read too.
    let with_retractions = lowering
        .as_ref()
        .filter(|l| !l.where_patterns().is_empty())
        .map(|l| {
            let mut mentioned = value_vars.mentioned.cloned().unwrap_or_default();
            for pattern in l.where_patterns() {
                collect_var_mentions(pattern, &mut mentioned);
            }
            mentioned
        });
    let insert_vars = match &with_retractions {
        Some(mentioned) => ValueVars {
            mentioned: Some(mentioned),
            ..value_vars
        },
        None => value_vars,
    };

    // Parse INSERT clause
    let insert = if let Some(insert_val) = obj.get("insert") {
        validate_type_fields(insert_val)?;
        let mut ctx = TemplateParseCtx::new(
            context,
            &mut vars,
            ns_registry,
            insert_vars.enabled,
            strict,
            &mut write_graphs,
            from_named_aliases,
            ledger_id,
            GraphRole::UpdateTemplate,
            blanks,
        );
        ctx.value_vars = insert_vars;
        ctx.lowering = lowering.as_mut().map(|l| (Clause::Assert, l));
        let templates = parse_update_templates_with_ctx(insert_val, &template_root, &mut ctx)?;
        if templates.is_empty() {
            // As with delete: `"insert": []` is a no-op, an empty node is not.
            if matches!(insert_val, Value::Array(arr) if arr.is_empty()) {
                Vec::new()
            } else {
                return Err(TransactError::Parse(
                    "insert must contain at least one predicate or @type".to_string(),
                ));
            }
        } else {
            templates
        }
    } else {
        Vec::new()
    };

    let values = match obj.get("values") {
        Some(values_val) => Some(parse_inline_values(
            values_val,
            context,
            &mut vars,
            ns_registry,
            strict,
            blanks,
        )?),
        None => None,
    };

    Ok(UpdateClauses {
        vars,
        write_graphs,
        template_root_iri,
        delete,
        insert,
        values,
        where_patterns: lowering
            .map(Lowering::into_where_patterns)
            .unwrap_or_default(),
    })
}

fn parse_update_where_default_graph_iris(
    from_val: Option<&Value>,
    context: &ParsedContext,
    from_named_aliases: &HashMap<String, String>,
) -> Result<Option<Vec<String>>> {
    let Some(v) = from_val else {
        return Ok(None);
    };

    // Normalize a single graph selector value after alias resolution:
    // `"default"` is the default graph by its name, `urn:default`, so a list
    // reads it beside the graphs it names (it was dropped from the list);
    // `"txn-meta"` is refused.
    let resolve_single = |item: &Value| -> Result<String> {
        let resolved = resolve_graph_selector_value_for_update(item, from_named_aliases);
        use fluree_db_core::GraphSel;
        match resolved.as_str().and_then(GraphSel::bare_keyword) {
            Some(GraphSel::Default) => Ok(fluree_db_core::DEFAULT_GRAPH_IRI.to_string()),
            Some(GraphSel::TxnMeta) => Err(TransactError::Parse(
                "from: \"txn-meta\" is not currently supported as a default graph selector in updates"
                    .to_string(),
            )),
            // A dataset reference, not a node id: a prefix the context defines
            // expands, and anything else (`config` included) is kept as written
            // for the update to resolve (`"from": "mydb:main"` names the
            // ledger's default graph).
            _ => expand_update_graph_iri(&resolved, context, false),
        }
    };

    match v {
        // String shorthand
        Value::String(_) => Ok(Some(vec![resolve_single(v)?])),
        // Array form: multiple default graphs (merged for default-graph patterns).
        Value::Array(arr) => Ok(Some(
            arr.iter().map(resolve_single).collect::<Result<Vec<_>>>()?,
        )),
        // Object form: allow {"graph": ...} and ignore other dataset fields.
        Value::Object(obj) => {
            if let Some(graph) = obj.get("graph") {
                parse_update_where_default_graph_iris(Some(graph), context, from_named_aliases)
            } else {
                Ok(None)
            }
        }
        _ => Err(TransactError::Parse(
            "from must be a string graph selector, an array of graph selectors, or an object with a 'graph' field"
                .to_string(),
        )),
    }
}

fn resolve_graph_selector_value_for_update(
    v: &Value,
    from_named_aliases: &HashMap<String, String>,
) -> Value {
    match v {
        Value::String(s) => from_named_aliases
            .get(s)
            .map(|iri| Value::String(iri.clone()))
            .unwrap_or_else(|| Value::String(s.clone())),
        _ => v.clone(),
    }
}

/// Refuse a `fromNamed` list in which one name stands for two graphs. Each
/// entry registers its IRI and its alias (written, or the name it is listed
/// by) as names of its graph, and the `where` reads the first entry by a
/// name while the templates write the last, so a name must mean one graph
/// across the list, as a query dataset's aliases must. `urn:default` names
/// the default graph before any entry: an alias spelled like it that names
/// another graph could never be read, while listing `urn:default` itself
/// gives it its own name.
fn refuse_from_named_name_collisions(graphs: &[crate::ir::UpdateNamedGraph]) -> Result<()> {
    let default = fluree_db_core::DEFAULT_GRAPH_IRI;
    let mut names: HashMap<&str, &str> = HashMap::from([(default, default)]);
    for graph in graphs {
        for name in std::iter::once(graph.iri.as_str()).chain(graph.alias.as_deref()) {
            let named = *names.entry(name).or_insert(graph.iri.as_str());
            if named == graph.iri {
                continue;
            }
            return Err(TransactError::Parse(if name == default {
                format!(
                    "fromNamed alias \"{default}\" is reserved: it names the default graph, \
                     not <{}>",
                    graph.iri
                )
            } else {
                format!(
                    "fromNamed name \"{name}\" names two graphs, <{named}> and <{}>; \
                     give each graph its own name",
                    graph.iri
                )
            }));
        }
    }
    Ok(())
}

fn parse_update_where_named_graphs(
    from_named_val: Option<&Value>,
    context: &ParsedContext,
) -> Result<Option<Vec<crate::ir::UpdateNamedGraph>>> {
    let Some(v) = from_named_val else {
        return Ok(None);
    };

    let mut out: Vec<crate::ir::UpdateNamedGraph> = Vec::new();

    let items: Vec<Value> = match v {
        Value::Array(arr) => arr.clone(),
        _ => vec![v.clone()],
    };

    for item in items {
        match item {
            Value::String(_) | Value::Object(_) | Value::Array(_) => {
                if let Value::Object(obj) = &item {
                    // Accept query-style graph source objects: { "@id": "...", "graph": "<iri>", "alias": "x" }
                    let explicit_alias = obj
                        .get("alias")
                        .and_then(|a| a.as_str())
                        .map(std::string::ToString::to_string);
                    let graph_val = obj.get("graph").ok_or_else(|| {
                        TransactError::Parse(
                            "fromNamed objects must include a 'graph' field".to_string(),
                        )
                    })?;
                    // If no alias provided, use the raw graph selector string as an implicit alias.
                    // A WHERE `["graph", …]` name the update's `fromNamed` spells is kept as
                    // written, so `fromNamed: ["ex:g2"]` makes `["graph", "ex:g2", ...]` mean
                    // this entry rather than the IRI its spelling expands to.
                    let implicit_alias = graph_val.as_str().map(std::string::ToString::to_string);
                    let iri = expand_update_graph_iri(graph_val, context, false)?;
                    out.push(crate::ir::UpdateNamedGraph {
                        iri,
                        alias: explicit_alias.or(implicit_alias),
                    });
                } else {
                    // String shorthand (or other selector shape): treat as graph IRI
                    let implicit_alias = item.as_str().map(std::string::ToString::to_string);
                    let iri = expand_update_graph_iri(&item, context, false)?;
                    out.push(crate::ir::UpdateNamedGraph {
                        iri,
                        alias: implicit_alias,
                    });
                }
            }
            _ => {
                return Err(TransactError::Parse(
                    "fromNamed must be a string, an object, or an array of those".to_string(),
                ))
            }
        }
    }

    Ok(Some(out))
}

fn expand_update_graph_iri(v: &Value, context: &ParsedContext, strict: bool) -> Result<String> {
    let selector = match v {
        Value::String(s) => Value::Object({
            let mut m = serde_json::Map::new();
            m.insert("@id".to_string(), Value::String(s.clone()));
            m
        }),
        Value::Object(obj) => Value::Object(obj.clone()),
        Value::Array(arr) => {
            // JSON-LD expansion often represents a single node as a one-element array.
            // For graph selectors, multi-element arrays are ambiguous, so reject them
            // instead of silently truncating.
            if arr.len() != 1 {
                return Err(TransactError::Parse(
                    "graph selector array must contain exactly one element".to_string(),
                ));
            }
            let first = &arr[0];
            match first {
                Value::String(s) => Value::Object({
                    let mut m = serde_json::Map::new();
                    m.insert("@id".to_string(), Value::String(s.clone()));
                    m
                }),
                Value::Object(obj) => Value::Object(obj.clone()),
                _ => {
                    return Err(TransactError::Parse(
                        "graph selector must be a string IRI (or {\"@id\": ...})".to_string(),
                    ))
                }
            }
        }
        _ => {
            return Err(TransactError::Parse(
                "graph selector must be a string IRI (or {\"@id\": ...})".to_string(),
            ))
        }
    };

    let expanded = expand_with_context_policy(&selector, context, strict)?;
    let iri = match &expanded {
        Value::Array(arr) => arr
            .first()
            .and_then(|x| x.as_object())
            .and_then(|o| o.get("@id"))
            .and_then(|id| id.as_str())
            .map(std::string::ToString::to_string),
        Value::Object(o) => o
            .get("@id")
            .and_then(|id| id.as_str())
            .map(std::string::ToString::to_string),
        _ => None,
    }
    .ok_or_else(|| TransactError::Parse("graph selector must expand to an @id IRI".to_string()))?;

    Ok(iri)
}

/// Labels for one document's anonymous nodes: `_:b0`, `_:b1`, … in document
/// order, one sequence for the whole transaction body (every clause, every
/// `["graph", …]` item). It is never reset mid-document: two anonymous nodes
/// never share a label.
///
/// The positional labels are part of a stored blank node's identity (upsert
/// and sync skolemize under a payload-scoped id), so their spelling is kept.
/// A user-written label of the same form (`_:b3`) would merge with the
/// anonymous node given that number; the parse notes every such label, and
/// when one was also issued the document is parsed once more with the
/// issuer skipping those numbers. Only documents that were being corrupted
/// see different labels.
#[derive(Debug, Default)]
struct BlankIssuer {
    next: usize,
    /// Lists issued, for [`TripleTemplate::list_id`].
    lists: u32,
    /// Numbers of user `_:bN` labels to skip (the re-parse).
    skip: std::collections::HashSet<usize>,
    /// Numbers of the user `_:bN` labels seen in this parse.
    user: std::collections::HashSet<usize>,
    reparsed: bool,
}

impl BlankIssuer {
    /// A list id unique in the document.
    fn issue_list(&mut self) -> u32 {
        self.lists += 1;
        self.lists - 1
    }

    fn issue(&mut self) -> TemplateTerm {
        while self.skip.contains(&self.next) {
            self.next += 1;
        }
        let label = format!("_:b{}", self.next);
        self.next += 1;
        TemplateTerm::BlankNode(label)
    }

    /// Record a user-written blank-node label.
    fn note_user_label(&mut self, label: &str) {
        let Some(digits) = label.strip_prefix("_:b") else {
            return;
        };
        // Only the canonical spelling `issue` produces can collide.
        let canonical = !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && (digits == "0" || !digits.starts_with('0'));
        if let (true, Ok(n)) = (canonical, digits.parse::<usize>()) {
            self.user.insert(n);
        }
    }

    /// Whether a user label collided with an issued one. If so, reset for the
    /// one re-parse that skips every user number; a collision after the
    /// re-parse cannot happen and is refused rather than committed.
    fn needs_reparse(&mut self) -> Result<bool> {
        let collided = self
            .user
            .iter()
            .any(|n| *n < self.next && !self.skip.contains(n));
        if !collided {
            return Ok(false);
        }
        if self.reparsed {
            return Err(TransactError::Parse(
                "blank-node labels still collide after re-labelling anonymous nodes".to_string(),
            ));
        }
        *self = BlankIssuer {
            skip: std::mem::take(&mut self.user),
            reparsed: true,
            ..BlankIssuer::default()
        };
        Ok(true)
    }
}

/// Which graph names a selector may use, by where it was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GraphRole {
    /// Insert / upsert / graph-insert data: there is no WHERE, so a graph
    /// cannot be a variable.
    Data,
    /// An update's insert/delete templates: `?g` denotes the WHERE binding.
    UpdateTemplate,
    /// The update's transaction-level `graph` key (SPARQL `WITH`): a graph,
    /// never a variable.
    UpdateDefault,
}

/// What a clause's expansion goes through before its statements are built:
/// reserved predicates are refused in what the user wrote, and then, in a
/// document with annotations, the annotations are lowered.
#[derive(Clone, Copy, Debug)]
enum ExpandedPass {
    Check,
    /// [`Self::Check`], then the lowering (`lpg_mode`: `opts.lpgEdgeLifecycle`).
    CheckAndLower {
        lpg_mode: bool,
    },
}

impl ExpandedPass {
    fn for_document(annotated: bool, lpg_mode: bool) -> Self {
        if annotated {
            Self::CheckAndLower { lpg_mode }
        } else {
            Self::Check
        }
    }

    /// The lowering this pass runs, its retractions' variables numbered from
    /// `first_var`.
    fn lowering(self, first_var: u32) -> Option<Lowering> {
        match self {
            Self::Check => None,
            Self::CheckAndLower { lpg_mode } => Some(Lowering::new(lpg_mode, first_var)),
        }
    }
}

/// Refuse reserved predicates in `expanded`, a clause as written, then lower
/// its annotations as the clause `lowering` names, when there is one. `graph`
/// is the graph the clause is written in.
fn check_and_lower(
    expanded: &mut Value,
    lowering: Option<(Clause, &mut Lowering)>,
    graph: Option<&str>,
) -> Result<()> {
    super::edge_annotations::refuse_reserved_iris(expanded)?;
    match lowering {
        Some((clause, lowering)) => lower_expanded(expanded, clause, graph, lowering),
        None => Ok(()),
    }
}

/// Which `?` strings in a template's value positions are variables.
#[derive(Clone, Copy, Debug)]
struct ValueVars<'a> {
    /// Off for data (an insert, an upsert) and under
    /// `opts.objectVarParsing: false`: every value is the string written.
    enabled: bool,
    /// In an update, the names its `where` and `values` mention
    /// ([`collect_var_mentions`]): only one of them is a variable, so a value
    /// that merely starts with `?` is the string. `None` reads every `?`
    /// name as a variable.
    mentioned: Option<&'a HashSet<String>>,
}

impl ValueVars<'_> {
    fn is_var(self, value: &str) -> bool {
        self.enabled
            && value.starts_with('?')
            && self.mentioned.is_none_or(|names| names.contains(value))
    }
}

struct TemplateParseCtx<'a> {
    context: &'a ParsedContext,
    vars: &'a mut VarRegistry,
    ns_registry: &'a mut NamespaceRegistry,
    value_vars: ValueVars<'a>,
    strict_compact_iri: bool,
    write_graphs: &'a mut WriteGraphs,
    from_named_aliases: &'a HashMap<String, String>,
    /// The ledger the transaction targets, for the `config` keyword.
    ledger_id: &'a str,
    /// Where graph selectors in this clause were written.
    role: GraphRole,
    /// Graph insert / sync: the request names the one graph the payload
    /// writes; every scope must be this one.
    fixed_root: Option<GraphScope>,
    /// The document's anonymous-node labels.
    blanks: &'a mut BlankIssuer,
    /// The lowering this clause's annotations go through, as the clause
    /// they are in.
    lowering: Option<(Clause, &'a mut Lowering)>,
}

impl<'a> TemplateParseCtx<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        context: &'a ParsedContext,
        vars: &'a mut VarRegistry,
        ns_registry: &'a mut NamespaceRegistry,
        object_var_parsing: bool,
        strict_compact_iri: bool,
        write_graphs: &'a mut WriteGraphs,
        from_named_aliases: &'a HashMap<String, String>,
        ledger_id: &'a str,
        role: GraphRole,
        blanks: &'a mut BlankIssuer,
    ) -> Self {
        Self {
            context,
            vars,
            ns_registry,
            value_vars: ValueVars {
                enabled: object_var_parsing,
                mentioned: None,
            },
            strict_compact_iri,
            write_graphs,
            from_named_aliases,
            ledger_id,
            role,
            fixed_root: None,
            blanks,
            lowering: None,
        }
    }

    /// Expand a clause, respecting strict policy, then check it and lower its
    /// annotations ([`check_and_lower`]). `graph` is the graph it is written
    /// in.
    fn expand_document(&mut self, json: &Value, graph: Option<&str>) -> Result<Value> {
        let mut expanded = expand_with_context_policy(json, self.context, self.strict_compact_iri)?;
        let lowering = self.lowering.as_mut().map(|(c, l)| (*c, &mut **l));
        check_and_lower(&mut expanded, lowering, graph)?;
        Ok(expanded)
    }

    /// Resolve a graph name written in this document, by
    /// [`resolve_written_graph`].
    fn resolve_graph_name(&mut self, raw: &str, role: GraphRole) -> Result<GraphName> {
        resolve_written_graph(
            raw,
            self.from_named_aliases,
            self.context,
            self.strict_compact_iri,
            self.ledger_id,
            role,
            self.vars,
        )
    }

    /// The scope of a JSON-LD named graph's content: the graph `name`, the
    /// owning node's (expanded) `@id` ([`node_graph`] and [`iri_named_graph`]
    /// have checked it is not a variable or a blank node), names. It must be
    /// an absolute IRI or an address of this ledger. The name is checked even
    /// for empty content; `None` then, so an empty graph is not registered as
    /// a write target.
    fn named_graph_scope(&mut self, name: &str, empty: bool) -> Result<Option<GraphScope>> {
        if self.fixed_root.is_some() {
            return Err(TransactError::Parse(
                "payload must not address named graphs; the target graph is given by the request"
                    .to_string(),
            ));
        }
        let name = named_graph(name, name, self.ledger_id)?;
        Ok((!empty).then(|| self.write_graphs.scope(name)))
    }

    /// The scope a graph selector written in this clause opens.
    fn selector_scope(&mut self, raw: &str) -> Result<GraphScope> {
        let name = self.resolve_graph_name(raw, self.role)?;
        let scope = self.write_graphs.scope(name);
        match &self.fixed_root {
            Some(root) if *root != scope => Err(TransactError::Parse(
                "payload must not address a graph other than the target; the target graph is \
                 given by the request"
                    .to_string(),
            )),
            _ => Ok(scope),
        }
    }
}

/// Resolve a graph name written in a JSON-LD document, for writing. Every
/// position (a node selector, a `["graph", g, …]` item, the update `graph`
/// key, a node-level `@graph` in `where`, and a bulk import's selectors)
/// classifies the name by the one order in [`classify_written_graph_name`];
/// for writing that means:
///
/// 1. `?name` is a WHERE variable, in update templates only.
/// 2. A `fromNamed` alias names its IRI (checked before the keywords, so
///    an alias named `config` keeps meaning its IRI).
/// 3. A keyword: `default` is the default graph, `config` this ledger's
///    config graph; `txn-meta` is not a write target.
/// 4. Anything else expands as a node identifier (`@id`-style,
///    `@base`-relative) and must be an absolute IRI.
///
/// A name that expands to no absolute IRI (no scheme, as `mydb#config`, or
/// under strict compact-IRI checking a prefix the `@context` does not
/// define, as `mydb:main`) but is an address of the ledger being written is
/// that address ([`GraphName::Address`]), the way a `from` source reads;
/// any other is refused as it is.
///
/// [`classify_written_graph_name`]: fluree_db_query::parse::classify_written_graph_name
pub(crate) fn resolve_written_graph(
    raw: &str,
    aliases: &HashMap<String, String>,
    context: &ParsedContext,
    strict_compact_iri: bool,
    ledger_id: &str,
    role: GraphRole,
    vars: &mut VarRegistry,
) -> Result<GraphName> {
    use fluree_db_query::parse::WrittenGraphName as W;
    let written = match fluree_db_query::parse::classify_written_graph_name(
        raw,
        aliases,
        context,
        strict_compact_iri,
    ) {
        Ok(written) => written,
        Err(refused) => {
            return AddressName::parse(raw, ledger_id)
                .map(GraphName::Address)
                .ok_or_else(|| refused.into())
        }
    };
    let graph = match written {
        W::Var(var) => match role {
            GraphRole::UpdateTemplate => Ok(GraphName::Var(vars.get_or_insert(var))),
            GraphRole::Data => Err(TransactError::Parse(format!(
                "graph {raw:?} is a variable; a variable graph names the graph a \"where\" \
                 binds, so it is only valid in an update's insert or delete"
            ))),
            GraphRole::UpdateDefault => Err(TransactError::Parse(format!(
                "the update \"graph\" key names the transaction's default graph and takes \
                 a graph IRI, not the variable {raw:?}"
            ))),
        },
        W::Alias { iri, .. } => named_graph(raw, iri, ledger_id),
        W::Default => Ok(GraphName::Default),
        W::Config => named_graph(
            raw,
            &fluree_db_core::graph_registry::config_graph_iri(ledger_id),
            ledger_id,
        ),
        W::TxnMeta => Err(TransactError::Parse(format!(
            "graph \"txn-meta\" names the reserved system graph <{}>, which is not a write \
             target; transaction metadata goes in the \"txn-meta\" sidecar",
            fluree_db_core::graph_registry::txn_meta_graph_iri(ledger_id)
        ))),
        W::Expanded(iri) => named_graph(raw, &iri, ledger_id),
    }?;
    if context.reject_unmapped_terms {
        if let GraphName::Iri(iri) = &graph {
            fluree_graph_json_ld::iri::validate_absolute(iri.as_str())?;
        }
    }
    Ok(graph)
}

/// A graph named by `raw`, resolved to `iri`: that IRI when it is absolute,
/// else the address of the ledger `ledger_id` that `iri` is
/// ([`GraphName::Address`]).
pub(crate) fn named_graph(raw: &str, iri: &str, ledger_id: &str) -> Result<GraphName> {
    GraphIri::parse(iri).map(GraphName::Iri).or_else(|e| {
        AddressName::parse(iri, ledger_id)
            .map(GraphName::Address)
            .ok_or_else(|| {
                TransactError::Parse(format!(
                    "graph {raw:?} does not name an absolute IRI ({e}); use a full IRI, a \
                     compact IRI whose prefix the @context defines, \"default\", or \"config\""
                ))
            })
    })
}

/// First blank-node label appearing in any template term, if one exists.
///
/// Used to reject blank nodes in delete templates (they can never match
/// stored data). Stable `_:fdb-` ids never appear here — the term parsers
/// resolve them to constant `TemplateTerm::Sid`s.
fn first_blank_node_in_templates(templates: &[TripleTemplate]) -> Option<&str> {
    let mut found = None;
    for t in templates {
        for term in [&t.subject, &t.predicate, &t.object] {
            term.for_each_leaf(&mut |leaf| {
                if let (None, TemplateTerm::BlankNode(label)) = (found, leaf) {
                    found = Some(label.as_str());
                }
            });
        }
    }
    found
}

/// The `["graph", <name>, <pattern>]` template item, as `(name, pattern)`.
fn graph_sugar(item: &Value) -> Option<(&Value, &Value)> {
    match item {
        Value::Array(arr) if arr.len() == 3 && arr[0].as_str() == Some("graph") => {
            Some((&arr[1], &arr[2]))
        }
        _ => None,
    }
}

/// Parse an update clause (`insert` / `delete`) in `root`, the scope the
/// update's `graph` key opens (the default graph without one). A
/// `["graph", <name>, <pattern>]` item scopes its pattern to that graph.
fn parse_update_templates_with_ctx(
    val: &Value,
    root: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
) -> Result<Vec<TripleTemplate>> {
    let mut out: Vec<TripleTemplate> = Vec::new();
    if let Value::Array(items) = val {
        let mut plain_items: Vec<Value> = Vec::new();
        for item in items {
            if let Some((name, pattern)) = graph_sugar(item) {
                let GraphValue::Selector(raw) = classify_graph_value(name) else {
                    return Err(TransactError::Parse(
                        "a [\"graph\", <name>, <pattern>] item needs a graph IRI (string) as its \
                         name"
                            .to_string(),
                    ));
                };
                let scope = ctx.selector_scope(raw)?;
                let expanded = ctx.expand_document(pattern, Some(raw))?;
                parse_expanded_nodes(&expanded, &scope, ctx, &mut out)?;
                continue;
            }
            plain_items.push(item.clone());
        }
        if !plain_items.is_empty() {
            let expanded = ctx.expand_document(&Value::Array(plain_items), None)?;
            parse_expanded_nodes(&expanded, root, ctx, &mut out)?;
        }
        return Ok(out);
    }

    let expanded = ctx.expand_document(val, None)?;
    parse_expanded_nodes(&expanded, root, ctx, &mut out)?;
    Ok(out)
}

/// The document's top-level `@context`, as every stage of the parser reads
/// it.
fn top_context(
    json: &Value,
    reject_unmapped_terms: bool,
) -> fluree_graph_json_ld::Result<ParsedContext> {
    match json.get("@context") {
        Some(ctx_val) => {
            fluree_graph_json_ld::note_lone_base(ctx_val);
            ParsedContext::parse_with_term_policy(ctx_val, reject_unmapped_terms)
        }
        None => Ok(ParsedContext {
            reject_unmapped_terms,
            ..ParsedContext::new()
        }),
    }
}

/// Strip top-level transactor-reserved keys so the JSON-LD expander never
/// treats them as data predicates.
///
/// The reserved set is [`super::RESERVED_TXN_KEYS`] — control keys (`opts`,
/// `txn-meta`), HTTP routing (`ledger`), and dataset selectors (`from`,
/// `fromNamed`, `graph`, …). On the INSERT / UPSERT paths this strip runs on,
/// the routing / dataset keys are pure noise: `opts` / `txn-meta` are
/// extracted upstream by [`extract_txn_meta`], and `ledger` / `from*` are
/// resolved by the HTTP layer for routing only. (UPDATE consumes `from*` /
/// `graph` semantically and never calls this strip.)
///
/// In envelope form (with `@graph`), the expander already ignores extra
/// top-level keys — but the single-object form would otherwise leak each as
/// a stray literal predicate (e.g. a dangling `<subject> ledger "x:main"`
/// triple), so the strip is what keeps body-ledger writes clean.
///
/// Collision guard: in single-object form, if the document's own `@context`
/// defines a reserved name as a term, the user almost certainly means it as a
/// real predicate — silently stripping it would drop genuine triples. Since
/// the name is reserved (routing consumes `ledger` / `from*` before parse,
/// `opts` / `txn-meta` are control sidecars), we reject the collision with an
/// actionable error rather than guess. Envelope form is unaffected: there the
/// reserved key is top-level metadata, never a data predicate.
///
/// Returns `Cow::Borrowed` when no stripping is needed, `Cow::Owned` otherwise.
fn strip_opts_for_expansion<'a>(
    json: &'a Value,
    context: &ParsedContext,
) -> Result<std::borrow::Cow<'a, Value>> {
    use super::RESERVED_TXN_KEYS;
    match json.as_object() {
        Some(obj) if RESERVED_TXN_KEYS.iter().any(|k| obj.contains_key(*k)) => {
            // Only an envelope's top-level keys are metadata; a single node
            // (graph selector or not) and a named graph hold data there.
            let is_envelope = matches!(
                fluree_graph_json_ld::doc_shape(obj),
                Ok(fluree_graph_json_ld::DocShape::Envelope)
            );
            if !is_envelope {
                if let Some(k) = RESERVED_TXN_KEYS
                    .iter()
                    .find(|k| obj.contains_key(**k) && context.contains(k))
                {
                    return Err(TransactError::Parse(format!(
                        "@context term {k:?} collides with a reserved transactor key \
                         and would be silently dropped; rename the term \
                         (reserved keys: {RESERVED_TXN_KEYS:?})"
                    )));
                }
            }
            let mut cloned = obj.clone();
            for k in RESERVED_TXN_KEYS {
                cloned.remove(*k);
            }
            Ok(std::borrow::Cow::Owned(Value::Object(cloned)))
        }
        _ => Ok(std::borrow::Cow::Borrowed(json)),
    }
}

pub(crate) fn expand_datatype_iri(
    type_iri: &str,
    context: &ParsedContext,
    strict: bool,
) -> std::result::Result<String, fluree_graph_json_ld::JsonLdError> {
    if context.reject_unmapped_terms {
        return fluree_graph_json_ld::expand::literal_datatype(type_iri, context, strict);
    }
    // Try context resolution first (unchecked — we have builtin fallbacks below)
    let (expanded, entry) = fluree_graph_json_ld::details(type_iri, context);
    if entry.is_some() {
        return Ok(expanded);
    }

    // Builtin xsd: fallback (common in transactions without explicit xsd context)
    if let Some(local) = type_iri.strip_prefix("xsd:") {
        if let Some(full) = expand_builtin_xsd_datatype(local) {
            return Ok(full.to_string());
        }
    }

    // Builtin rdf: fallback
    if let Some(local) = type_iri.strip_prefix("rdf:") {
        let full = match local {
            rdf_names::JSON => Some(rdf::JSON),
            rdf_names::LANG_STRING => Some(rdf::LANG_STRING),
            _ => None,
        };
        if let Some(full) = full {
            return Ok(full.to_string());
        }
    }

    // No resolution path succeeded — apply strict guard
    fluree_graph_json_ld::details_with_policy(type_iri, context, strict)?;
    Ok(expanded)
}

/// IRI references in concrete transaction metadata and inline VALUES cells.
pub(super) fn concrete_id(value: &str, context: &ParsedContext, strict: bool) -> Result<String> {
    if context.reject_unmapped_terms {
        let iri = fluree_graph_json_ld::expand::node_reference(value, context, strict)?;
        if iri.starts_with('?') {
            return Err(fluree_graph_json_ld::JsonLdError::InvalidIri { iri }.into());
        }
        Ok(iri)
    } else {
        Ok(fluree_graph_json_ld::details_with_policy(value, context, strict)?.0)
    }
}

fn expand_builtin_xsd_datatype(local: &str) -> Option<&'static str> {
    fluree_vocab::datatype::KnownDatatype::from_xsd_local(local).map(|dt| dt.canonical_form())
}

/// Validate that any `@type` fields are strings (IRI) or arrays of strings.
///
/// JSON-LD allows `@type` values only as strings (or arrays). If an object/literal is used
/// (e.g., `{"@value": ...}`), some JSON-LD expansion implementations may silently drop it.
/// We enforce this early for better API errors.
fn validate_type_fields(v: &Value) -> Result<()> {
    match v {
        Value::Array(arr) => {
            for item in arr {
                validate_type_fields(item)?;
            }
        }
        Value::Object(obj) => {
            if let Some(t) = obj.get("@type") {
                let valid = match t {
                    Value::String(_) => true,
                    Value::Array(a) => a.iter().all(|x| matches!(x, Value::String(_))),
                    _ => false,
                };
                if !valid {
                    return Err(TransactError::Parse(format!(
                        "@type must be a string or array of strings, got: {t:?}"
                    )));
                }
            }
            for (_k, child) in obj {
                validate_type_fields(child)?;
            }
        }
        _ => {}
    }
    Ok(())
}

// WHERE clause parsing has been removed - we now use the query parser's
// parse_where_with_counters function for full pattern support (OPTIONAL, UNION, etc.)

fn parse_inline_values(
    value: &Value,
    context: &ParsedContext,
    vars: &mut VarRegistry,
    ns_registry: &mut NamespaceRegistry,
    strict: bool,
    blanks: &mut BlankIssuer,
) -> Result<InlineValues> {
    let arr = value.as_array().ok_or_else(|| {
        TransactError::Parse("values must be a 2-element array: [vars, rows]".to_string())
    })?;
    if arr.len() != 2 {
        return Err(TransactError::Parse(
            "values must be a 2-element array: [vars, rows]".to_string(),
        ));
    }

    let vars_val = &arr[0];
    let var_names: Vec<&str> = match vars_val {
        Value::String(s) => vec![s.as_str()],
        Value::Array(vs) => vs
            .iter()
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| TransactError::Parse("values vars must be strings".to_string()))
            })
            .collect::<Result<Vec<_>>>()?,
        _ => {
            return Err(TransactError::Parse(
                "values vars must be a string or array of strings".to_string(),
            ))
        }
    };

    let mut var_ids = Vec::with_capacity(var_names.len());
    for name in var_names {
        if !name.starts_with('?') {
            return Err(TransactError::Parse(
                "values vars must start with '?'".to_string(),
            ));
        }
        var_ids.push(vars.get_or_insert(name));
    }

    let rows_val = arr[1]
        .as_array()
        .ok_or_else(|| TransactError::Parse("values rows must be an array".to_string()))?;
    let var_count = var_ids.len();

    let mut rows: Vec<Vec<ValuesCell>> = Vec::with_capacity(rows_val.len());
    for row_val in rows_val {
        let cells: Vec<&Value> = match row_val {
            Value::Array(cells) => cells.iter().collect(),
            _ if var_count == 1 => vec![row_val],
            _ => {
                return Err(TransactError::Parse(
                    "values row must be an array (or scalar when one var)".to_string(),
                ))
            }
        };

        if cells.len() != var_count {
            return Err(TransactError::Parse(format!(
                "Invalid value binding: number of variables and values don't match (vars={}, row={})",
                var_count,
                cells.len()
            )));
        }

        let mut out_row = Vec::with_capacity(var_count);
        for cell in cells {
            out_row.push(parse_values_cell(
                cell,
                context,
                ns_registry,
                strict,
                blanks,
            )?);
        }
        rows.push(out_row);
    }

    Ok(InlineValues::new(var_ids, rows))
}

fn parse_values_cell(
    cell: &Value,
    context: &ParsedContext,
    ns_registry: &mut NamespaceRegistry,
    strict: bool,
    blanks: &mut BlankIssuer,
) -> Result<ValuesCell> {
    match cell {
        Value::Object(map) if !map.contains_key("@id") => {
            parse_values_literal(map, context, ns_registry, strict)
        }
        _ => parse_values_term(cell, context, ns_registry, strict, blanks).map(ValuesCell::from),
    }
}

/// A VALUES cell that is a bare value or names a node.
fn parse_values_term(
    cell: &Value,
    context: &ParsedContext,
    ns_registry: &mut NamespaceRegistry,
    strict: bool,
    blanks: &mut BlankIssuer,
) -> Result<TemplateTerm> {
    match cell {
        Value::Null => Err(TransactError::Parse(
            "values cell cannot be null".to_string(),
        )),
        Value::Bool(b) => Ok(TemplateTerm::Value(FlakeValue::Boolean(*b))),
        Value::Number(n) => {
            if let Some(value) = fluree_db_core::coerce::json_number_value(n) {
                Ok(TemplateTerm::Value(value))
            } else {
                Err(TransactError::Parse(format!(
                    "Unsupported number type in values: {n}"
                )))
            }
        }
        Value::String(s) => Ok(TemplateTerm::Value(FlakeValue::String(s.clone()))),
        Value::Object(map) => {
            if let Some(id_val) = map.get("@id") {
                let id_str = id_val.as_str().ok_or_else(|| {
                    TransactError::Parse("@id in values must be a string".to_string())
                })?;
                let expanded = concrete_id(id_str, context, strict)?;
                if expanded.starts_with("_:") {
                    // Stable Fluree blank-node ids address the existing node;
                    // other labels keep fresh-mint skolemization semantics.
                    if let Some(sid) = crate::namespace::stable_blank_node_sid(&expanded) {
                        return Ok(TemplateTerm::Sid(sid));
                    }
                    blanks.note_user_label(&expanded);
                    return Ok(TemplateTerm::BlankNode(expanded.to_string()));
                }
                return Ok(TemplateTerm::Sid(ns_registry.sid_for_iri(&expanded)));
            }
            Err(TransactError::Parse(
                "values object must contain @id or @value".to_string(),
            ))
        }
        _ => Err(TransactError::Parse(format!(
            "Unsupported values cell: {cell:?}"
        ))),
    }
}

/// A VALUES cell written as a value object, with the datatype or language
/// tag it names: read as node expansion reads one, aliases and `@direction`
/// included.
fn parse_values_literal(
    map: &serde_json::Map<String, Value>,
    context: &ParsedContext,
    ns_registry: &mut NamespaceRegistry,
    strict: bool,
) -> Result<ValuesCell> {
    let canonical = context.canonical_literal_aliases(map)?;
    let map = canonical.as_ref().unwrap_or(map);
    let value_val = map.get("@value").ok_or_else(|| {
        TransactError::Parse("values object must contain @id or @value".to_string())
    })?;
    let (datatype, language) =
        fluree_graph_json_ld::expand::literal_members(value_val, map, context)?;
    let direction = map
        .get("@direction")
        .map(fluree_graph_json_ld::context::Direction::parse)
        .transpose()?;
    if datatype.is_some()
        && direction.is_some_and(|d| d != fluree_graph_json_ld::context::Direction::Clear)
    {
        return Err(TransactError::Parse(
            "a value object with @type cannot have a base direction".to_string(),
        ));
    }

    if let Some(type_val) = datatype {
        if type_val == "@id" {
            let id_str = value_val.as_str().ok_or_else(|| {
                TransactError::Parse("@value must be a string when @type is @id".to_string())
            })?;
            let expanded = concrete_id(id_str, context, strict)?;
            return Ok(TemplateTerm::Sid(ns_registry.sid_for_iri(&expanded)).into());
        }
        let expanded_type = expand_datatype_iri(type_val, context, strict)?;
        let parsed = coerce_value_with_datatype(value_val, &expanded_type, ns_registry)?;
        return Ok(ValuesCell {
            term: parsed.term,
            dtc: parsed.dtc,
        });
    }

    if let Some(lang) = language {
        let Value::String(s) = value_val else {
            return Err(TransactError::Parse(
                "a language-tagged @value in values must be a string".to_string(),
            ));
        };
        if !context.reject_unmapped_terms {
            check_lang_tag(lang)?;
        }
        let tag = fluree_graph_json_ld::context::Direction::language_tag(lang, direction);
        return Ok(ValuesCell {
            term: TemplateTerm::Value(FlakeValue::String(s.clone())),
            dtc: Some(DatatypeConstraint::LangTag(Arc::from(tag.as_ref()))),
        });
    }

    let term = match value_val {
        Value::String(s) => TemplateTerm::Value(FlakeValue::String(s.clone())),
        Value::Number(n) => match fluree_db_core::coerce::json_number_value(n) {
            Some(value) => TemplateTerm::Value(value),
            None => {
                return Err(TransactError::Parse(format!(
                    "Unsupported number type in values: {n}"
                )))
            }
        },
        Value::Bool(b) => TemplateTerm::Value(FlakeValue::Boolean(*b)),
        _ => {
            return Err(TransactError::Parse(format!(
                "Unsupported @value type in values: {value_val:?}"
            )))
        }
    };
    Ok(term.into())
}

/// Parse expanded JSON-LD (one node object or an array of them) in `scope`.
fn parse_expanded_triples_with_ctx(
    expanded: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
) -> Result<Vec<TripleTemplate>> {
    let mut out = Vec::new();
    parse_expanded_nodes(expanded, scope, ctx, &mut out)?;
    Ok(out)
}

/// [`parse_expanded_triples_with_ctx`], appending to `out`.
fn parse_expanded_nodes(
    expanded: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<()> {
    match expanded {
        Value::Array(arr) => {
            for item in arr {
                parse_expanded_object_with_ctx(item, scope, ctx, out)?;
            }
            Ok(())
        }
        Value::Object(_) => {
            parse_expanded_object_with_ctx(expanded, scope, ctx, out)?;
            Ok(())
        }
        _ => Err(TransactError::Parse(
            "Expected expanded object or array of objects".to_string(),
        )),
    }
}

/// Parse a single expanded JSON-LD node object into triple templates,
/// appended to `out`.
///
/// The node's statements, and those of every node nested in it, are written
/// to the node's scope: its own graph selector
/// (`{ "@id": "...", "@graph": "<graph iri>", ... }`, a Fluree extension) if
/// it has one, else `scope`, the enclosing node's. Nested node templates are
/// appended before the statement that references the nested node.
///
/// Returns the subject term assigned to this node (IRI, variable, or blank
/// node); callers that reference this node (e.g. as the object of a parent
/// triple) use it directly.
fn parse_expanded_object_with_ctx(
    expanded: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<TemplateTerm> {
    let obj = expanded
        .as_object()
        .ok_or_else(|| TransactError::Parse("Expected expanded object".to_string()))?;

    // A JSON-LD 1.1 named graph (`{"@id": G, "@graph": [nodes]}`): the node's
    // own properties stay in the enclosing scope, and the content nodes are
    // written to the graph its `@id` names (after the properties, below).
    let mut named_graph_content: Option<(&str, &[Value])> = None;
    let own_scope: GraphScope;
    let scope: &GraphScope = match node_graph(obj).map_err(TransactError::Parse)? {
        NodeGraph::Enclosing => scope,
        NodeGraph::Selector(raw) => {
            own_scope = ctx.selector_scope(raw)?;
            &own_scope
        }
        NodeGraph::NamedGraph { name, content } => {
            let name = iri_named_graph(name).map_err(TransactError::Parse)?;
            named_graph_content = Some((name, content));
            scope
        }
    };

    // Get subject from @id (already expanded IRI or variable); a node
    // without one is a fresh blank node.
    let subject = match obj.get("@id") {
        Some(id) => parse_expanded_id_with_ctx(id, ctx)?,
        None => ctx.blanks.issue(),
    };

    // Parse each predicate-object pair
    for (key, value) in obj {
        match key.as_str() {
            // Handled above, or (`@index`) carries no statement.
            "@id" | "@context" | "@graph" | "@index" => continue,
            // JSON-LD 1.1 §4.7: nodes described alongside this one, with no
            // statement linking them; they share its scope.
            "@included" => {
                for node in node_objects(value, "@included")? {
                    parse_expanded_object_with_ctx(node, scope, ctx, out)?;
                }
                continue;
            }
            // JSON-LD 1.1 §4.8: statements whose object is this node.
            "@reverse" => {
                parse_reverse_properties(value, &subject, scope, ctx, out)?;
                continue;
            }
            "@type" => {}
            k if is_keyword_form(k) => {
                return Err(TransactError::Parse(format!(
                    "JSON-LD keyword {k:?} is not supported on a node object"
                )));
            }
            _ => {}
        }

        if key == "@type" {
            // @type becomes rdf:type triples
            let predicate = TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(TYPE));

            let types = match value {
                Value::Array(arr) => arr.iter().collect::<Vec<_>>(),
                _ => vec![value],
            };

            for type_val in types {
                if let Some(type_iri) = type_val.as_str() {
                    let object = if type_iri.starts_with('?') {
                        let var_id = ctx.vars.get_or_insert(type_iri);
                        TemplateTerm::Var(var_id)
                    } else {
                        TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(type_iri))
                    };
                    scope.emit(
                        out,
                        ctx.ns_registry,
                        subject.clone(),
                        predicate.clone(),
                        object,
                        None,
                        None,
                        None,
                        false,
                    );
                } else {
                    return Err(TransactError::Parse(format!(
                        "Invalid @type value: expected IRI string, got: {type_val:?}"
                    )));
                }
            }
            continue;
        }

        // `rdf:type` as a key writes types `@type` can't hold: an annotated
        // one, or a list. A literal value would type the node with a string.
        if key == TYPE && !holds_only_nodes(value) {
            return Err(TransactError::Parse(format!(
                "\"{TYPE}\" takes node objects or a @list of them, not a literal. Please use the JSON-LD \"@type\" keyword instead."
            )));
        }

        // Regular predicate (expanded IRI)
        let predicate = if key.starts_with('?') {
            let var_id = ctx.vars.get_or_insert(key);
            TemplateTerm::Var(var_id)
        } else {
            TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(key))
        };

        for parsed_value in parse_expanded_objects_with_ctx(value, scope, ctx, out)? {
            scope.emit(
                out,
                ctx.ns_registry,
                subject.clone(),
                predicate.clone(),
                parsed_value.term,
                parsed_value.dtc,
                parsed_value.list_index,
                parsed_value.list_id,
                parsed_value.list_nested,
            );
        }
    }

    if let Some((name, nodes)) = named_graph_content {
        if let Some(graph) = ctx.named_graph_scope(name, nodes.is_empty())? {
            for node in nodes {
                parse_expanded_object_with_ctx(node, &graph, ctx, out)?;
            }
        }
    }

    Ok(subject)
}

/// Whether an expanded property value holds only node objects, directly or
/// in a `@list`.
fn holds_only_nodes(value: &Value) -> bool {
    let items: Vec<&Value> = match value {
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    items.into_iter().all(|item| match item.get("@list") {
        Some(list) => holds_only_nodes(list),
        None => item.as_object().is_some_and(|m| !m.contains_key("@value")),
    })
}

/// The node objects of an `@included` value (one node or an array of them).
fn node_objects<'v>(value: &'v Value, keyword: &str) -> Result<Vec<&'v Value>> {
    let items: Vec<&Value> = match value {
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    for item in &items {
        let is_node = item
            .as_object()
            .is_some_and(|m| !m.contains_key("@value") && !m.contains_key("@list"));
        if !is_node {
            return Err(TransactError::Parse(format!(
                "{keyword} must hold node objects"
            )));
        }
    }
    Ok(items)
}

/// Emit a node's reverse properties (the expanded `@reverse` map): for each
/// property `p` and each value `v`, the statement `(v, p, owner)` in the
/// owner's scope. A value that is a node object is parsed in that scope
/// first.
fn parse_reverse_properties(
    value: &Value,
    owner: &TemplateTerm,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<()> {
    let maps: Vec<&serde_json::Map<String, Value>> = match value {
        Value::Object(map) => vec![map],
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_object().ok_or_else(|| {
                    TransactError::Parse("@reverse must be a map of properties".to_string())
                })
            })
            .collect::<Result<_>>()?,
        _ => {
            return Err(TransactError::Parse(
                "@reverse must be a map of properties".to_string(),
            ))
        }
    };
    for map in maps {
        for (property, values) in map {
            if property.starts_with('@') || property.starts_with('?') {
                return Err(TransactError::Parse(format!(
                    "@reverse may hold only property IRIs, not {property:?}"
                )));
            }
            let predicate = TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(property));
            for node in node_objects(values, "a reverse property's value")? {
                let subject = match node.get("@id") {
                    Some(id) if node.as_object().is_some_and(|m| m.len() == 1) => {
                        parse_expanded_id_with_ctx(id, ctx)?
                    }
                    _ => parse_expanded_object_with_ctx(node, scope, ctx, out)?,
                };
                scope.emit(
                    out,
                    ctx.ns_registry,
                    subject,
                    predicate.clone(),
                    owner.clone(),
                    None,
                    None,
                    None,
                    false,
                );
            }
        }
    }
    Ok(())
}

/// Parse an expanded @id value
fn parse_expanded_id_with_ctx(
    value: &Value,
    ctx: &mut TemplateParseCtx<'_>,
) -> Result<TemplateTerm> {
    match value {
        Value::String(s) => {
            if s.starts_with('?') {
                // Variable
                let var_id = ctx.vars.get_or_insert(s);
                Ok(TemplateTerm::Var(var_id))
            } else if s.starts_with("_:") {
                // Stable Fluree blank-node ids resolve to the existing node;
                // other labels stay BlankNode for fresh-mint skolemization.
                if let Some(sid) = crate::namespace::stable_blank_node_sid(s) {
                    return Ok(TemplateTerm::Sid(sid));
                }
                ctx.blanks.note_user_label(s);
                Ok(TemplateTerm::BlankNode(s.clone()))
            } else {
                // Expanded IRI - encode as SID
                Ok(TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(s)))
            }
        }
        _ => Err(TransactError::Parse(format!(
            "Expected string for @id, got: {value:?}"
        ))),
    }
}

/// The ledger unit-test transactions target.
#[cfg(test)]
const TEST_LEDGER: &str = "test:main";

/// Compatibility wrapper used by unit tests (parses an expanded `@id`).
#[cfg(test)]
fn parse_expanded_id(
    value: &Value,
    vars: &mut VarRegistry,
    ns_registry: &mut NamespaceRegistry,
) -> Result<TemplateTerm> {
    let context = ParsedContext::new();
    let mut write_graphs = WriteGraphs::new();
    let empty_aliases: HashMap<String, String> = HashMap::new();
    let mut blanks = BlankIssuer::default();
    let mut ctx = TemplateParseCtx::new(
        &context,
        vars,
        ns_registry,
        true,
        true,
        &mut write_graphs,
        &empty_aliases,
        TEST_LEDGER,
        GraphRole::UpdateTemplate,
        &mut blanks,
    );
    parse_expanded_id_with_ctx(value, &mut ctx)
}

/// Parsed value with optional datatype constraint and list index
struct ParsedValue {
    term: TemplateTerm,
    dtc: Option<DatatypeConstraint>,
    list_index: Option<i32>,
    /// The `@list` this value is a member of (see [`TripleTemplate::list_id`]).
    list_id: Option<u32>,
    /// Whether that list holds lists (see [`TripleTemplate::list_nested`]).
    list_nested: bool,
}

impl ParsedValue {
    fn new(term: TemplateTerm) -> Self {
        Self {
            term,
            dtc: None,
            list_index: None,
            list_id: None,
            list_nested: false,
        }
    }

    fn with_dtc(mut self, dtc: DatatypeConstraint) -> Self {
        self.dtc = Some(dtc);
        self
    }

    #[allow(dead_code)]
    fn with_list_index(mut self, index: i32) -> Self {
        self.list_index = Some(index);
        self
    }
}

/// Parse expanded object value(s)
///
/// In expanded JSON-LD, values are wrapped in arrays and may have @value/@type/@language.
/// Handles @list specially by expanding list elements into multiple ParsedValues with
/// list_index set.
fn parse_expanded_objects_with_ctx(
    value: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<Vec<ParsedValue>> {
    match value {
        Value::Array(arr) => {
            let mut results = Vec::new();
            for v in arr {
                // Check if this is a @list object
                if let Value::Object(obj) = v {
                    if let Some(list_val) = obj.get("@list") {
                        // Parse list and add all elements with their indices
                        let list_items = parse_list_values_with_ctx(list_val, scope, ctx, out)?;
                        results.extend(list_items);
                        continue;
                    }
                }
                // Not a @list, parse normally
                results.push(parse_expanded_value_with_ctx(v, scope, ctx, out)?);
            }
            Ok(results)
        }
        _ => Ok(vec![parse_expanded_value_with_ctx(value, scope, ctx, out)?]),
    }
}

/// Parse a single expanded value
///
/// Handles:
/// - `{"@id": "..."}` - reference (with optional nested property materialization)
/// - `{"@value": "...", "@type": "..."}` - typed literal
/// - `{"@value": "...", "@language": "..."}` - language-tagged string
/// - `{"@value": "..."}` - plain literal
/// - `{"@list": [...]}` - list
/// - `{"@variable": "..."}` - Fluree variable extension
/// - `{...}` - nested blank node (no @id/@value/@list/@variable)
fn parse_expanded_value_with_ctx(
    value: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<ParsedValue> {
    match value {
        Value::Object(obj) => {
            if let Some(Value::Object(term)) = obj.get("@id") {
                if obj.len() > 1 {
                    return Err(TransactError::Parse(
                        "a triple term ({\"@id\": {...}}) is a value and cannot carry properties"
                            .to_string(),
                    ));
                }
                return parse_expanded_triple_term_with_ctx(term, scope, ctx);
            }
            // Check for @id (reference)
            if let Some(id) = obj.get("@id") {
                // If the object has additional keys, materialize it as a nested node.
                let has_nested_props = obj
                    .keys()
                    .any(|k| k.as_str() != "@id" && k.as_str() != "@context");
                if has_nested_props {
                    parse_expanded_object_with_ctx(value, scope, ctx, out)?;
                }
                return Ok(ParsedValue::new(parse_expanded_id_with_ctx(id, ctx)?));
            }

            // Check for @value (literal)
            if let Some(val) = obj.get("@value") {
                return parse_literal_value_with_meta(
                    val,
                    obj,
                    ctx.context,
                    ctx.vars,
                    ctx.ns_registry,
                    ctx.value_vars,
                    ctx.strict_compact_iri,
                );
            }

            // Check for @list (ordered collection)
            if let Some(list_val) = obj.get("@list") {
                return parse_list_value_with_ctx(list_val, scope, ctx, out);
            }

            if let Some(var_val) = obj.get("@variable") {
                let var = match var_val {
                    Value::String(s) => s.as_str(),
                    Value::Object(map) => {
                        map.get("@value").and_then(|v| v.as_str()).ok_or_else(|| {
                            TransactError::Parse("@variable must be a string".to_string())
                        })?
                    }
                    Value::Array(items) => items
                        .first()
                        .and_then(|item| match item {
                            Value::String(s) => Some(s.as_str()),
                            Value::Object(map) => map.get("@value").and_then(|v| v.as_str()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            TransactError::Parse("@variable must be a string".to_string())
                        })?,
                    _ => {
                        return Err(TransactError::Parse(
                            "@variable must be a string".to_string(),
                        ))
                    }
                };
                if !var.starts_with('?') {
                    return Err(TransactError::Parse(
                        "@variable value must start with '?'".to_string(),
                    ));
                }
                let var_id = ctx.vars.get_or_insert(var);
                return Ok(ParsedValue::new(TemplateTerm::Var(var_id)));
            }

            // Nested node object without @id — treat as a blank node.
            // Any object that reaches this point has properties but none of the
            // JSON-LD value keywords (@id, @value, @list, @variable), so it must
            // be a node object. Per the JSON-LD spec, a node without @id is a
            // blank node — regardless of whether it has @type or not.
            let subject = parse_expanded_object_with_ctx(value, scope, ctx, out)?;
            Ok(ParsedValue::new(subject))
        }
        // Direct values (shouldn't happen in properly expanded JSON-LD, but handle for robustness).
        // String values are literals — only `{"@id": "..."}` or a context-declared
        // `@type: "@id"` (which expansion rewrites to `{"@id": ...}`) produces an IRI reference.
        Value::String(s) => {
            if ctx.value_vars.is_var(s) {
                let var_id = ctx.vars.get_or_insert(s);
                Ok(ParsedValue::new(TemplateTerm::Var(var_id)))
            } else {
                Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::String(
                    s.clone(),
                ))))
            }
        }
        Value::Number(n) => {
            if let Some(value) = fluree_db_core::coerce::json_number_value(n) {
                Ok(ParsedValue::new(TemplateTerm::Value(value)))
            } else {
                Err(TransactError::Parse(format!(
                    "Unsupported number format: {n}"
                )))
            }
        }
        Value::Bool(b) => Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::Boolean(
            *b,
        )))),
        _ => Err(TransactError::Parse(format!(
            "Unsupported value: {value:?}"
        ))),
    }
}

/// `{"@id": {"@id": s, p: o}}`: the triple term `<<( s p o )>>`.
fn parse_expanded_triple_term_with_ctx(
    term: &serde_json::Map<String, Value>,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
) -> Result<ParsedValue> {
    let invalid = |msg: &str| TransactError::Parse(format!("triple term: {msg}"));
    let parts = fluree_graph_json_ld::triple_term::triple_term_parts(term).map_err(invalid)?;
    let s = parse_expanded_id_with_ctx(parts.subject, ctx)?;
    let key = parts.predicate;
    let values = parts.object;
    let p = if key.starts_with('?') {
        TemplateTerm::Var(ctx.vars.get_or_insert(key))
    } else {
        TemplateTerm::Sid(ctx.ns_registry.sid_for_iri(key))
    };
    // A node with properties would assert them; a list or another term is
    // not one object.
    let mut asserted = Vec::new();
    let mut objects = parse_expanded_objects_with_ctx(values, scope, ctx, &mut asserted)?;
    let o = match objects.pop() {
        Some(o) if objects.is_empty() && asserted.is_empty() && o.list_index.is_none() => o,
        _ => return Err(invalid("it must describe exactly one triple")),
    };
    Ok(ParsedValue::new(TemplateTerm::TripleTerm(Box::new(
        TemplateTripleTerm {
            s,
            p,
            o: o.term,
            dtc: o.dtc,
        },
    ))))
}

// Compatibility wrapper used by unit tests.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn parse_expanded_value(
    value: &Value,
    context: &ParsedContext,
    vars: &mut VarRegistry,
    ns_registry: &mut NamespaceRegistry,
    templates: &mut Vec<TripleTemplate>,
    object_var_parsing: bool,
) -> Result<ParsedValue> {
    let mut write_graphs = WriteGraphs::new();
    let no_aliases = HashMap::new();
    let mut blanks = BlankIssuer::default();
    let mut ctx = TemplateParseCtx::new(
        context,
        vars,
        ns_registry,
        object_var_parsing,
        true,
        &mut write_graphs,
        &no_aliases,
        TEST_LEDGER,
        GraphRole::UpdateTemplate,
        &mut blanks,
    );
    parse_expanded_value_with_ctx(value, &GraphScope::default_graph(), &mut ctx, templates)
}

/// Refuse a language tag that is not a `LANGTAG` (optionally with an RDF 1.2
/// base direction). Turtle and N-Triples have no escape for a tag, so an
/// invalid one would end the literal in every text serialization of it.
pub(crate) fn check_lang_tag(lang: &str) -> Result<()> {
    if fluree_graph_ir::syntax::is_lang_tag(lang) {
        Ok(())
    } else {
        Err(TransactError::Parse(format!(
            "invalid language tag {lang:?}: a language tag starts with a letter and \
             continues as `-`-separated alphanumeric subtags (for example \"en\" or \"en-GB\")"
        )))
    }
}

/// Parse a literal value with optional @type or @language, returning full metadata
#[allow(clippy::too_many_arguments)]
fn parse_literal_value_with_meta(
    val: &Value,
    obj: &serde_json::Map<String, Value>,
    context: &ParsedContext,
    vars: &mut VarRegistry,
    ns_registry: &mut NamespaceRegistry,
    value_vars: ValueVars<'_>,
    strict: bool,
) -> Result<ParsedValue> {
    // Check for @type first - always route through typed coercion when present
    if let Some(type_val) = obj.get("@type") {
        if let Some(type_iri) = type_val.as_str() {
            // Strict ingestion validated the datatype during expansion. Running
            // a resolved IRI through the compact-prefix heuristic again can
            // reject an opaque IRI that the document explicitly mapped.
            let expanded_type = if context.reject_unmapped_terms {
                std::borrow::Cow::Borrowed(type_iri)
            } else {
                std::borrow::Cow::Owned(expand_datatype_iri(type_iri, context, strict)?)
            };

            // Handle @json specially
            if type_iri == "@json" || expanded_type == rdf::JSON {
                // A template variable, written bare or as the JSON string a
                // `@json`-typed term serializes it to.
                if let Value::String(s) = val {
                    let name = s
                        .strip_prefix('"')
                        .and_then(|rest| rest.strip_suffix('"'))
                        .unwrap_or(s);
                    if value_vars.is_var(name) && !name.contains(['"', '\\']) {
                        let var_id = vars.get_or_insert(name);
                        return Ok(ParsedValue::new(TemplateTerm::Var(var_id)));
                    }
                }
                // Canonicalizing here gives one term per value, regardless
                // of how the writer serialized it (#1781). A string `@value`
                // holds an already serialized document, parsed as `INSERT
                // DATA` and a Turtle transaction parse `"…"^^rdf:JSON`: one
                // that is not JSON fails the write with their error.
                let value = match val {
                    Value::String(s) => crate::value_convert::typed_lexical(s, rdf::JSON)?,
                    _ => FlakeValue::Json(fluree_graph_ir::canonicalize_json_value(val)),
                };
                let datatype_sid = ns_registry.sid_for_iri(rdf::JSON);
                return Ok(ParsedValue::new(TemplateTerm::Value(value))
                    .with_dtc(DatatypeConstraint::Explicit(datatype_sid)));
            }

            // Handle @vector shorthand: "@vector" or full IRI both route
            // through the standard vector coercion path.
            let resolved_type = if type_iri == "@vector" {
                fluree_vocab::fluree::EMBEDDING_VECTOR
            } else if type_iri == "@fulltext" {
                fluree_vocab::fluree::FULL_TEXT
            } else {
                expanded_type.as_ref()
            };

            // Route all @value types through typed coercion
            return coerce_value_with_datatype(val, resolved_type, ns_registry);
        }
    }

    // No explicit @type - handle based on JSON value type
    match val {
        Value::String(s) => {
            // Check if it's a variable - allow in @value for transaction WHERE patterns
            if value_vars.is_var(s) {
                let var_id = vars.get_or_insert(s);
                return Ok(ParsedValue::new(TemplateTerm::Var(var_id)));
            }

            // Check for @language
            if let Some(lang_val) = obj.get("@language") {
                if let Some(lang) = lang_val.as_str() {
                    check_lang_tag(lang)?;
                    return Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::String(
                        s.clone(),
                    )))
                    .with_dtc(DatatypeConstraint::LangTag(Arc::from(lang))));
                }
            }

            // `@value` with no `@type` is always a literal — never coerce to an IRI.
            // To produce an IRI reference, callers must use `{"@id": "..."}` or declare
            // `@type: "@id"` on the property in `@context`.
            Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::String(
                s.clone(),
            ))))
        }
        Value::Number(n) => {
            // No explicit type - infer from JSON number
            if let Some(value) = fluree_db_core::coerce::json_number_value(n) {
                Ok(ParsedValue::new(TemplateTerm::Value(value)))
            } else {
                Err(TransactError::Parse(format!(
                    "Unsupported number in @value: {n}"
                )))
            }
        }
        Value::Bool(b) => Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::Boolean(
            *b,
        )))),
        _ => Err(TransactError::Parse(format!(
            "Unsupported @value type: {val:?}"
        ))),
    }
}

/// Coerce a JSON value to the appropriate FlakeValue based on the explicit datatype IRI.
///
/// This is a thin wrapper around `fluree_db_core::coerce::coerce_json_value` that:
/// 1. Delegates coercion to the core module (which enforces type compatibility and range validation)
/// 2. Wraps the result in `ParsedValue` with the datatype SID
///
/// # Type Compatibility Rules (enforced by core)
/// - String @value can be coerced to any type
/// - Numeric @value + xsd:string → ERROR
/// - Boolean @value + xsd:string → ERROR
/// - Numeric @value + xsd:boolean → ERROR
/// - Integer subtypes enforce range bounds (e.g., xsd:byte must be -128 to 127)
fn coerce_value_with_datatype(
    val: &Value,
    type_iri: &str,
    ns_registry: &mut NamespaceRegistry,
) -> Result<ParsedValue> {
    let datatype_sid = ns_registry.sid_for_iri(type_iri);

    // Delegate to core coercion module
    let flake_value = fluree_db_core::coerce::coerce_json_value(val, type_iri)
        .map_err(|e| TransactError::Parse(e.message))?;

    Ok(ParsedValue::new(TemplateTerm::Value(flake_value))
        .with_dtc(DatatypeConstraint::Explicit(datatype_sid)))
}

/// Convert a string value to the appropriate FlakeValue based on XSD datatype,
/// returning the explicit datatype SID for preservation in the flake.
///
/// This is a thin wrapper around the core coercion module that:
/// 1. Creates a JSON string value for coercion
/// 2. Delegates to `fluree_db_core::coerce::coerce_json_value`
/// 3. Wraps the result in `ParsedValue` with the datatype SID
///
/// # Coercion Policy (enforced by core)
/// - xsd:integer family: Try i64 first, fall back to BigInt; validates range bounds
/// - xsd:decimal: Parse as BigDecimal (preserves precision from string literals)
/// - xsd:double/float: Parse as f64
/// - xsd:dateTime/date/time: Parse into temporal FlakeValue variants
/// - xsd:boolean: Parse "true"/"false"/"1"/"0"
/// - Other types: Store as string with explicit datatype
#[cfg(test)]
fn convert_typed_value_with_meta(
    raw: &str,
    type_iri: &str,
    ns_registry: &mut NamespaceRegistry,
) -> Result<ParsedValue> {
    let datatype_sid = ns_registry.sid_for_iri(type_iri);

    // Create a JSON string value and delegate to core coercion
    let json_value = Value::String(raw.to_string());
    let flake_value = fluree_db_core::coerce::coerce_json_value(&json_value, type_iri)
        .map_err(|e| TransactError::Parse(e.message))?;

    Ok(ParsedValue::new(TemplateTerm::Value(flake_value))
        .with_dtc(DatatypeConstraint::Explicit(datatype_sid)))
}

/// Parse a @list value into a ParsedValue representing the first list element
///
/// Note: This function is called from `parse_expanded_value` which expects a single
/// ParsedValue. For proper @list support, the caller (`parse_expanded_objects`) detects
/// @list objects and uses `parse_list_values` instead to get all elements with indices.
///
/// This function only handles the fallback case and returns the first element.
/// An empty @list denotes the IRI rdf:nil and returns that single term, in
/// both this fallback and the `parse_list_values` path (issue #1694 twin).
fn parse_list_value_with_ctx(
    list_val: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<ParsedValue> {
    // @list should contain an array
    let items = match list_val {
        Value::Array(arr) => arr,
        _ => {
            return Err(TransactError::Parse(
                "@list must contain an array".to_string(),
            ))
        }
    };

    // An empty @list denotes the IRI rdf:nil (JSON-LD 1.1 § List to RDF
    // Conversion) — same as `parse_list_values_with_ctx`. This position used
    // to error ("Empty @list in unexpected position").
    if items.is_empty() {
        return Ok(ParsedValue::new(TemplateTerm::Sid(
            ctx.ns_registry.sid_for_iri(rdf::NIL),
        )));
    }

    // Parse the first element with index 0
    let first = &items[0];
    let mut parsed = parse_single_list_item_with_ctx(first, scope, ctx, out)?;
    parsed.list_index = Some(0);
    parsed.list_id = Some(ctx.blanks.issue_list());
    Ok(parsed)
}

/// Parse list items from a @list value, returning all elements with their indices
fn parse_list_values_with_ctx(
    list_val: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<Vec<ParsedValue>> {
    // @list should contain an array
    let items = match list_val {
        Value::Array(arr) => arr,
        _ => {
            return Err(TransactError::Parse(
                "@list must contain an array".to_string(),
            ))
        }
    };

    // An empty @list denotes the IRI rdf:nil (JSON-LD 1.1 § List to RDF
    // Conversion): store the one triple, as an ordinary IRI object with no
    // list index — the twin of the Turtle `()` fix (issue #1694). It used
    // to produce zero templates, silently losing the statement.
    if items.is_empty() {
        return Ok(vec![ParsedValue::new(TemplateTerm::Sid(
            ctx.ns_registry.sid_for_iri(rdf::NIL),
        ))]);
    }

    // Parse each item with its index; a list holding lists is a tree, each
    // value a leaf carrying its shape (`fluree_db_core::list_index`).
    let list = ctx.blanks.issue_list();
    let tree = parse_list_items_with_ctx(items, scope, ctx, out)?;
    if !list_index::holds_list(&tree) {
        let mut results = Vec::with_capacity(tree.len());
        for (index, item) in tree.into_iter().enumerate() {
            let list_index::Item::Value(mut parsed) = item else {
                unreachable!("a list holding no list holds values")
            };
            parsed.list_index = Some(index as i32);
            parsed.list_id = Some(list);
            results.push(parsed);
        }
        return Ok(results);
    }
    let nil = ctx.ns_registry.sid_for_iri(rdf::NIL);
    let leaves = list_index::leaves(tree, || ParsedValue::new(TemplateTerm::Sid(nil.clone())))
        .map_err(|limit| {
            TransactError::Parse(match limit {
                list_index::TreeLimit::Depth => format!(
                    "a @list nests lists more than {} deep",
                    list_index::MAX_DEPTH
                ),
                list_index::TreeLimit::Leaves => format!(
                    "a @list holding lists holds more than {} values",
                    list_index::MAX_LEAVES
                ),
            })
        })?;
    Ok(leaves
        .into_iter()
        .map(|(mut parsed, leaf)| {
            parsed.list_index = Some(leaf.nested_position());
            parsed.list_id = Some(list);
            parsed.list_nested = true;
            parsed
        })
        .collect())
}

/// The items of a `@list` array, each `@list` among them a list of its own.
fn parse_list_items_with_ctx(
    items: &[Value],
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<Vec<list_index::Item<ParsedValue>>> {
    let mut tree = Vec::with_capacity(items.len());
    for item in items {
        match item.as_object().and_then(|o| o.get("@list")) {
            Some(Value::Array(inner)) => tree.push(list_index::Item::List(
                parse_list_items_with_ctx(inner, scope, ctx, out)?,
            )),
            Some(_) => {
                return Err(TransactError::Parse(
                    "@list must contain an array".to_string(),
                ))
            }
            None => tree.push(list_index::Item::Value(parse_single_list_item_with_ctx(
                item, scope, ctx, out,
            )?)),
        }
    }
    Ok(tree)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn parse_list_values(
    list_val: &Value,
    context: &ParsedContext,
    vars: &mut VarRegistry,
    ns_registry: &mut NamespaceRegistry,
    object_var_parsing: bool,
    templates: &mut Vec<TripleTemplate>,
) -> Result<Vec<ParsedValue>> {
    let mut write_graphs = WriteGraphs::new();
    let no_aliases = HashMap::new();
    let mut blanks = BlankIssuer::default();
    let mut ctx = TemplateParseCtx::new(
        context,
        vars,
        ns_registry,
        object_var_parsing,
        true,
        &mut write_graphs,
        &no_aliases,
        TEST_LEDGER,
        GraphRole::UpdateTemplate,
        &mut blanks,
    );
    parse_list_values_with_ctx(list_val, &GraphScope::default_graph(), &mut ctx, templates)
}

/// Parse a single item from a @list array
///
/// For `Value::Object` items, delegates to `parse_expanded_value` which already
/// handles all object shapes: `@id` refs, `@value` literals, `@list`, `@variable`,
/// and blank node objects (nested objects without JSON-LD keywords).
fn parse_single_list_item_with_ctx(
    item: &Value,
    scope: &GraphScope,
    ctx: &mut TemplateParseCtx<'_>,
    out: &mut Vec<TripleTemplate>,
) -> Result<ParsedValue> {
    match item {
        Value::Object(obj) => {
            // Nested @list inside a list item is not supported (would silently
            // lose data because parse_list_value only returns the first element).
            if obj.contains_key("@list") {
                return Err(TransactError::Parse(
                    "Nested @list not supported".to_string(),
                ));
            }
            parse_expanded_value_with_ctx(item, scope, ctx, out)
        }
        // Direct values — string list items are literals, not IRI references.
        // Wrap in `{"@id": "..."}` to produce an IRI.
        Value::String(s) => {
            if s.starts_with('?') {
                let var_id = ctx.vars.get_or_insert(s);
                Ok(ParsedValue::new(TemplateTerm::Var(var_id)))
            } else {
                Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::String(
                    s.clone(),
                ))))
            }
        }
        Value::Number(n) => {
            if let Some(value) = fluree_db_core::coerce::json_number_value(n) {
                Ok(ParsedValue::new(TemplateTerm::Value(value)))
            } else {
                Err(TransactError::Parse(format!(
                    "Unsupported number in list: {n}"
                )))
            }
        }
        Value::Bool(b) => Ok(ParsedValue::new(TemplateTerm::Value(FlakeValue::Boolean(
            *b,
        )))),
        _ => Err(TransactError::Parse(format!(
            "Unsupported list item type: {item:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_query::parse::options::REASONING_KEYS;
    use serde_json::json;

    fn test_registry() -> NamespaceRegistry {
        NamespaceRegistry::new()
    }

    #[test]
    fn strip_removes_every_reserved_key_but_keeps_data() {
        // Single-object form: every reserved key must be stripped before
        // expansion (else it leaks as a stray literal predicate, e.g. a
        // dangling `<subject> ledger "x:main"` triple), while genuine data
        // predicates survive untouched.
        for key in super::super::RESERVED_TXN_KEYS {
            let mut obj = serde_json::Map::new();
            obj.insert("ex:name".to_string(), json!("Alice"));
            obj.insert((*key).to_string(), json!("x:main"));
            let doc = Value::Object(obj);
            let stripped = strip_opts_for_expansion(&doc, &ParsedContext::new()).unwrap();
            assert!(
                stripped.get(key).is_none(),
                "reserved key {key:?} must be stripped before expansion"
            );
            assert!(
                stripped.get("ex:name").is_some(),
                "data predicate must survive stripping of {key:?}"
            );
        }
    }

    #[test]
    fn strip_errors_when_reserved_key_is_a_context_term() {
        // Single-object form: a reserved name defined as a real @context term
        // is almost certainly intended as data. Silently stripping it would
        // drop genuine triples, so we reject the collision instead of guessing.
        for key in super::super::RESERVED_TXN_KEYS {
            let mut ctx = ParsedContext::new();
            ctx.terms.insert(
                (*key).to_string(),
                fluree_graph_json_ld::ContextEntry {
                    id: Some(format!("http://example.org/{key}")),
                    ..Default::default()
                },
            );
            let mut obj = serde_json::Map::new();
            obj.insert("ex:name".to_string(), json!("Alice"));
            obj.insert((*key).to_string(), json!("data value"));
            let doc = Value::Object(obj);
            let err = strip_opts_for_expansion(&doc, &ctx).unwrap_err();
            assert!(
                matches!(err, TransactError::Parse(ref m) if m.contains(key)),
                "collision on {key:?} should error, got {err:?}"
            );
        }
    }

    #[test]
    fn strip_allows_reserved_context_term_in_envelope_form() {
        // Envelope form (with @graph) never treats top-level keys as data
        // predicates, so a context-term collision is harmless and must not
        // error — the reserved key is just stripped as routing/control noise.
        let mut ctx = ParsedContext::new();
        ctx.terms.insert(
            "graph".to_string(),
            fluree_graph_json_ld::ContextEntry {
                id: Some("http://example.org/graph".to_string()),
                ..Default::default()
            },
        );
        let doc = json!({
            "graph": "x:main",
            "@graph": [{"ex:name": "Alice"}]
        });
        let stripped = strip_opts_for_expansion(&doc, &ctx).unwrap();
        assert!(stripped.get("graph").is_none());
        assert!(stripped.get("@graph").is_some());
    }

    #[test]
    fn strict_context_policy_applies_to_update_envelopes_and_commit_metadata() {
        for (kind, mut doc) in [
            (
                TxnType::Insert,
                json!({"@context":"https://schema.org", "@id":"urn:s", "name":"Ann"}),
            ),
            (
                TxnType::Upsert,
                json!({"@context":[null,"https://schema.org"], "@id":"urn:s", "name":"Ann"}),
            ),
            (
                TxnType::Update,
                json!({"@context":"https://schema.org", "insert":{"@id":"urn:s","name":"Ann"}}),
            ),
            (
                TxnType::Insert,
                json!({"@graph":[{"@id":"urn:s","urn:p":1}],
                "txn-meta":{"@context":"https://schema.org","name":"Ann"}}),
            ),
        ] {
            let parse = |doc: &Value, opts| {
                parse_transaction(doc, kind, opts, &mut test_registry(), "test:main")
            };
            parse(&doc, TxnOpts::default()).unwrap();
            doc["opts"] = json!({"rejectUnmappedTerms":true});
            let err = parse(&doc, TxnOpts::default()).unwrap_err();
            assert!(err.to_string().contains("string @context"), "{err}");
            parse(
                &doc,
                TxnOpts {
                    reject_unmapped_terms: Some(false),
                    ..Default::default()
                },
            )
            .unwrap();
        }
    }

    #[test]
    fn reject_unmapped_terms_at_write_boundaries() {
        let parse = |doc: &Value, kind, opts| {
            parse_transaction(doc, kind, opts, &mut test_registry(), "test:main")
        };
        let opts = || TxnOpts {
            reject_unmapped_terms: Some(true),
            ..Default::default()
        };
        for kind in [TxnType::Insert, TxnType::Upsert] {
            let mut doc = json!({"@id":"urn:ex:s","foo":1});
            parse(&doc, kind, TxnOpts::default()).unwrap();
            doc["opts"] = json!({"rejectUnmappedTerms":true});
            assert!(parse(&doc, kind, TxnOpts::default())
                .unwrap_err()
                .to_string()
                .contains("Unmapped JSON-LD term 'foo'"));
            let override_off = TxnOpts {
                reject_unmapped_terms: Some(false),
                ..Default::default()
            };
            parse(&doc, kind, override_off).unwrap();
            doc["@context"] = json!({"@vocab":"http://ex/"});
            parse(&doc, kind, opts()).unwrap();
        }
        for (doc, bad) in [
            (json!({"@id":"urn:s","@type":"Person"}), "Person"),
            (
                json!({"@context":{"@vocab":"http://ex/"},"child":{"@context":null,"foo":[]}}),
                "foo",
            ),
            (
                json!({"@graph":[{"@id":"urn:a","urn:p":1},{"@id":"urn:b","typo":2}]}),
                "typo",
            ),
            (
                json!({"@graph":[{"@id":"urn:a","urn:p":1}],"txn-meta":{"@context":{},"badmeta":1}}),
                "badmeta",
            ),
        ] {
            let err = parse(&doc, TxnType::Insert, opts()).unwrap_err();
            assert!(
                err.to_string()
                    .contains(&format!("Unmapped JSON-LD term '{bad}'")),
                "{err}"
            );
        }
        for doc in [
            json!({"insert":{"@id":"urn:s","foo":1}}),
            json!({"delete":{"@id":"urn:s","foo":1}}),
            json!({"where":{"@id":"?s","foo":"?v"},"insert":{"@id":"?s","urn:ex:p":1}}),
        ] {
            let err = parse(&doc, TxnType::Update, opts()).unwrap_err();
            assert!(
                err.to_string().contains("Unmapped JSON-LD term 'foo'"),
                "{err}"
            );
        }
        // A reverse term over an unmapped IRI: the error names the IRI.
        let reverse = json!({"@context":{"rev":{"@reverse":"typo"}},
            "@id":"urn:s","rev":{"@id":"urn:o"}});
        let err = parse(&reverse, TxnType::Insert, opts()).unwrap_err();
        assert!(
            err.to_string()
                .contains("JSON-LD term 'rev' maps to 'typo', which is unmapped"),
            "{err}"
        );
        let ok = json!({"@context":{"foo":null,"data":{"@id":"urn:ex:data","@type":"@json"}},
            "@id":"urn:ex:s","foo":1,"data":{"unmapped":1}});
        parse(&ok, TxnType::Insert, opts()).unwrap();
        let invalid = json!({"opts":{"rejectUnmappedTerms":"yes"},"@id":"urn:s","foo":1});
        assert!(parse(&invalid, TxnType::Insert, TxnOpts::default())
            .unwrap_err()
            .to_string()
            .contains("must be true or false"));
    }

    #[test]
    fn strict_terms_in_metadata_and_update_values() {
        for (value, reason) in [
            (json!({"@id":"http://example.org/bad%xx"}), "bad%xx"),
            (json!({"@value":"x","@type":"relative"}), "relative"),
            (
                json!({"@value":"x","@language":"en-123456789"}),
                "language tag",
            ),
            (
                json!({"@value":"x","@language":"en","@type":"urn:datatype"}),
                "@language",
            ),
        ] {
            for (kind, doc) in [
                (
                    TxnType::Insert,
                    json!({"@id":"urn:s","urn:p":1,"txn-meta":{"urn:note":value}}),
                ),
                (
                    TxnType::Update,
                    json!({"values":["?v",[value]],"insert":{"@id":"urn:s","urn:p":"?v"}}),
                ),
            ] {
                let opts = TxnOpts {
                    reject_unmapped_terms: Some(true),
                    ..Default::default()
                };
                let err = parse_transaction(&doc, kind, opts, &mut test_registry(), TEST_LEDGER)
                    .unwrap_err();
                assert!(err.to_string().contains(reason), "{doc}: {err}");
            }
        }
    }

    #[test]
    fn a_values_cell_reads_literal_aliases() {
        let context = fluree_graph_json_ld::parse_context(&json!({"v": "@value"})).unwrap();
        let term = parse_values_cell(
            &json!({"v": 5}),
            &context,
            &mut test_registry(),
            true,
            &mut BlankIssuer::default(),
        )
        .unwrap();
        assert!(
            matches!(term.term, TemplateTerm::Value(FlakeValue::Long(5))),
            "{term:?}"
        );
    }

    #[test]
    fn test_parse_insert_with_context() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:alice",
            "ex:name": "Alice",
            "ex:age": 30
        });

        let txn = parse_transaction(
            &json,
            TxnType::Insert,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();

        assert_eq!(txn.txn_type, TxnType::Insert);
        assert_eq!(txn.insert_templates.len(), 2);
        assert!(txn.where_patterns.is_empty());
        assert!(txn.delete_templates.is_empty());

        // Check that http://example.org/ was registered
        assert!(ns_registry.has_prefix("http://example.org/"));
    }

    /// A context's coercion writes what the explicit form beside it does: a
    /// `@vocab` term an IRI, a `@json` term one JSON literal, a typed term no
    /// default language, a term's `"@language": null` no language, a `null`
    /// term nothing, and an `@index` map the values under its keys.
    #[test]
    fn context_coercions_write_their_explicit_forms() {
        let templates = |ctx: Value, body: Value| {
            let mut doc = json!({"@context": ctx, "@id": "ex:s"});
            doc.as_object_mut()
                .unwrap()
                .extend(body.as_object().unwrap().clone());
            parse_doc(&doc, TxnType::Insert)
                .map(|txn| format!("{:?}", txn.insert_templates))
                .map_err(|e| e.to_string())
        };
        let ex = json!({"ex": "http://example.org/", "xsd": "http://www.w3.org/2001/XMLSchema#"});
        let with = |terms: Value| {
            let mut ctx = ex.clone();
            ctx.as_object_mut()
                .unwrap()
                .extend(terms.as_object().unwrap().clone());
            ctx
        };
        let cases = [
            (
                with(json!({"k": {"@id": "ex:k", "@type": "@vocab"}, "K": "ex:K"})),
                json!({"k": "K"}),
                json!({"ex:k": {"@id": "ex:K"}}),
            ),
            (
                with(json!({"d": {"@id": "ex:d", "@type": "@json"}})),
                json!({"d": [1, {"a": true}]}),
                json!({"ex:d": {"@value": [1, {"a": true}], "@type": "@json"}}),
            ),
            // A string is a JSON string, not a serialized document.
            (
                with(json!({"d": {"@id": "ex:d", "@type": "@json"}})),
                json!({"d": "5"}),
                json!({"ex:d": {"@value": "\"5\"", "@type": "@json"}}),
            ),
            (
                with(json!({"@language": "en", "n": {"@id": "ex:n", "@type": "xsd:integer"}})),
                json!({"n": "5"}),
                json!({"ex:n": {"@value": "5", "@type": "xsd:integer"}}),
            ),
            (
                with(json!({"@language": "en", "t": {"@id": "ex:t", "@language": null}})),
                json!({"t": "v"}),
                json!({"ex:t": "v"}),
            ),
            (
                with(json!({"@vocab": "http://example.org/", "gone": null})),
                json!({"gone": "x", "ex:u": "w"}),
                json!({"ex:u": "w"}),
            ),
            (
                with(json!({"m": {"@id": "ex:m", "@container": "@index"}})),
                json!({"m": {"a": {"@id": "ex:o"}, "b": "x"}}),
                json!({"ex:m": [{"@id": "ex:o"}, "x"]}),
            ),
        ];
        let differing: Vec<String> = cases
            .into_iter()
            .filter(|(ctx, coerced, explicit)| {
                let expected = templates(ex.clone(), explicit.clone());
                expected.is_err() || templates(ctx.clone(), coerced.clone()) != expected
            })
            .map(|(ctx, coerced, _)| format!("{coerced} under {ctx}"))
            .collect();
        assert!(differing.is_empty(), "{differing:#?}");
    }

    /// A string `@value` under `@json` (or `rdf:JSON`) is a serialized
    /// document: one that parses is stored canonicalized, and one that does
    /// not fails the write with the error `INSERT DATA` gives.
    #[test]
    fn a_json_literal_string_must_be_json() {
        let ctx = json!({"ex": "http://example.org/",
                         "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"});
        let write = |value: Value, ty: &str| {
            parse_doc(
                &json!({"@context": ctx, "@id": "ex:s",
                        "ex:d": {"@value": value, "@type": ty}}),
                TxnType::Insert,
            )
            .map(|txn| format!("{:?}", txn.insert_templates[0].object))
            .map_err(|e| e.to_string())
        };
        for ty in ["@json", "rdf:JSON"] {
            assert_eq!(
                write(json!("{\"b\": 1, \"a\": 2}"), ty),
                Ok(format!(
                    "{:?}",
                    TemplateTerm::Value(FlakeValue::Json(r#"{"a":2,"b":1}"#.into()))
                )),
                "{ty}"
            );
            let refused = write(json!("not json"), ty).expect_err(ty);
            assert!(
                refused.contains("Cannot parse 'not json' as rdf:JSON"),
                "{ty}: {refused}"
            );
        }
    }

    /// `rdf:type` as a key writes the type `@type` would, also as a list,
    /// and refuses a literal, which would type the node with a string.
    #[test]
    fn rdf_type_takes_nodes_but_not_literals() {
        let ctx = json!({
            "ex": "http://example.org/",
            "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
        });
        let typed = |value: Value| {
            parse_doc(
                &json!({"@context": ctx, "@id": "ex:s", "rdf:type": value}),
                TxnType::Insert,
            )
            .map(|txn| format!("{:?}", txn.insert_templates))
        };
        let keyword = parse_doc(
            &json!({"@context": ctx, "@id": "ex:s", "@type": "ex:A"}),
            TxnType::Insert,
        )
        .map(|txn| format!("{:?}", txn.insert_templates))
        .unwrap();
        assert_eq!(typed(json!({"@id": "ex:A"})).unwrap(), keyword);
        assert!(typed(json!({"@list": [{"@id": "ex:A"}, {"@id": "ex:B"}]})).is_ok());
        for literal in [
            json!("ex:A"),
            json!({"@list": ["ex:A"]}),
            json!([{"@id": "ex:A"}, "ex:B"]),
        ] {
            let err = typed(literal.clone()).unwrap_err().to_string();
            assert!(err.contains("\"@type\" keyword"), "{literal}: {err}");
        }
    }

    #[test]
    fn test_parse_update_with_context() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/"},
            "where": { "@id": "?s", "ex:name": "?name" },
            "delete": { "@id": "?s", "ex:name": "?name" },
            "insert": { "@id": "?s", "ex:name": "New Name" }
        });

        let txn = parse_update(
            &json,
            &top_context(&json, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();

        assert_eq!(txn.txn_type, TxnType::Update);
        assert_eq!(txn.where_patterns.len(), 1);
        assert_eq!(txn.delete_templates.len(), 1);
        assert_eq!(txn.insert_templates.len(), 1);
    }

    #[test]
    fn update_rejects_unknown_top_level_keys() {
        for key in ["wheer", "reasonning", "groupBy", "ex:extra", "@graph"] {
            let doc = json!({
                "@context": {"ex": "http://example.org/"},
                "insert": {"@id": "ex:s", "ex:p": 1},
                (key): null
            });
            let err = parse_doc(&doc, TxnType::Update).unwrap_err();
            assert!(matches!(err, TransactError::Parse(_)));
            assert!(err.to_string().contains(&format!("{key:?}")), "{err}");
        }
    }

    #[test]
    fn update_keys_are_checked_only_on_the_update_object() {
        let ctx = json!({"@vocab": "http://example.org/"});
        let node = json!({"@id": "urn:s", "limit": 2});
        let update = json!({
            "@context": ctx,
            "insert": node,
            "txn-meta": {"limit": 1},
            "opts": {"policyClass": ["urn:policy"]}
        });
        let parsed = parse_doc(&update, TxnType::Update).unwrap();
        assert_eq!(parsed.insert_templates.len(), 1);
        assert_eq!(parsed.txn_meta.len(), 1);

        let mut data = node;
        data["@context"] = ctx;
        for kind in [TxnType::Insert, TxnType::Upsert] {
            assert_eq!(parse_doc(&data, kind).unwrap().insert_templates.len(), 1);
        }
    }

    #[test]
    fn test_parse_update_without_insert_or_delete_rejected() {
        let mut ns_registry = test_registry();

        // A Cypher envelope mistakenly posted as a JSON-LD update: no
        // insert/delete clause means the transaction could never change data.
        let cypher_envelope = json!({
            "cypher": "MERGE (n:Person {name: 'Alice'})",
            "params": {}
        });
        let err = parse_update(
            &cypher_envelope,
            &top_context(&cypher_envelope, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("unknown top-level key"),
            "unexpected error: {err}"
        );

        // where-only updates are equally inert and rejected.
        let where_only = json!({
            "@context": {"ex": "http://example.org/"},
            "where": { "@id": "?s", "ex:name": "?name" }
        });
        let err = parse_update(
            &where_only,
            &top_context(&where_only, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("\"insert\" or \"delete\""),
            "unexpected error: {err}"
        );

        // An explicit empty delete keeps its documented no-op semantics.
        let explicit_empty_delete = json!({
            "@context": {"ex": "http://example.org/"},
            "delete": []
        });
        let txn = parse_update(
            &explicit_empty_delete,
            &top_context(&explicit_empty_delete, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();
        assert!(txn.delete_templates.is_empty());
        assert!(txn.insert_templates.is_empty());
    }

    #[test]
    fn test_parse_update_from_named_sets_where_named_graphs() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": [
                { "alias": "g2", "graph": "http://example.org/g2" }
            ],
            "where": [
                ["graph", "g2", { "@id": "ex:s", "ex:p": "?o" }]
            ],
            "insert": [
                ["graph", "http://example.org/g2", { "@id": "ex:s", "ex:q": "?o" }]
            ]
        });

        let txn = parse_update(
            &json,
            &top_context(&json, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();
        let named = txn
            .update_where_named_graphs
            .as_ref()
            .expect("expected fromNamed to populate txn.update_where_named_graphs");
        assert_eq!(named.len(), 1);
        assert_eq!(named[0].iri, "http://example.org/g2");
        assert_eq!(named[0].alias.as_deref(), Some("g2"));
    }

    #[test]
    fn test_parse_update_from_named_string_is_implicit_alias() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/ns/"},
            "fromNamed": ["ex:g2"],
            "where": [
                ["graph", "ex:g2", { "@id": "ex:s", "ex:p": "?o" }]
            ],
            "insert": [
                ["graph", "ex:g2", { "@id": "ex:s", "ex:q": "touched" }]
            ]
        });

        let txn = parse_update(
            &json,
            &top_context(&json, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();
        let named = txn
            .update_where_named_graphs
            .as_ref()
            .expect("expected fromNamed to populate txn.update_where_named_graphs");
        assert_eq!(named.len(), 1);
        assert_eq!(named[0].iri, "http://example.org/ns/g2");
        assert_eq!(named[0].alias.as_deref(), Some("ex:g2"));
    }

    #[test]
    fn test_parse_update_allows_from_named_alias_in_template_graph_selector() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/"},
            "fromNamed": [
                { "alias": "g2", "graph": "http://example.org/g2" }
            ],
            "values": ["?x", [1]],
            "insert": [
                ["graph", "g2", { "@id": "ex:s", "ex:p": "v" }]
            ]
        });

        let txn = parse_update(
            &json,
            &top_context(&json, false).unwrap(),
            ExpandedPass::Check,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();
        assert!(
            txn.write_graphs.contains("http://example.org/g2"),
            "expected write_graphs to contain resolved graph IRI for alias g2"
        );
        assert!(
            txn.insert_templates
                .iter()
                .any(|t| t.graph == TemplateGraph::Iri("http://example.org/g2".into())),
            "expected insert templates to target the resolved graph IRI"
        );
    }

    #[test]
    fn test_parse_variable() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let term = parse_expanded_id(&json!("?x"), &mut vars, &mut ns_registry).unwrap();

        match term {
            TemplateTerm::Var(id) => assert_eq!(id, vars.get_or_insert("?x")),
            _ => panic!("Expected variable"),
        }
    }

    #[test]
    fn test_parse_blank_node() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let term = parse_expanded_id(&json!("_:b1"), &mut vars, &mut ns_registry).unwrap();

        match term {
            TemplateTerm::BlankNode(label) => assert_eq!(label, "_:b1"),
            _ => panic!("Expected blank node"),
        }
    }

    #[test]
    fn test_parse_typed_literal() {
        let mut ns_registry = test_registry();

        // Integer - should preserve xsd:integer datatype
        let result = convert_typed_value_with_meta(
            "42",
            "http://www.w3.org/2001/XMLSchema#integer",
            &mut ns_registry,
        )
        .unwrap();
        assert!(matches!(
            result.term,
            TemplateTerm::Value(FlakeValue::Long(42))
        ));
        // Verify datatype is preserved
        let dtc = result.dtc.as_ref().expect("should have dtc");
        assert!(dtc.datatype().name.as_ref().contains("integer"));

        // Double - should preserve xsd:double datatype
        let result = convert_typed_value_with_meta(
            "3.13",
            "http://www.w3.org/2001/XMLSchema#double",
            &mut ns_registry,
        )
        .unwrap();
        if let TemplateTerm::Value(FlakeValue::Double(f)) = result.term {
            assert!((f - 3.13).abs() < 0.001);
        } else {
            panic!("Expected double");
        }
        assert!(result.dtc.is_some());

        // Boolean - should preserve xsd:boolean datatype
        let result = convert_typed_value_with_meta(
            "true",
            "http://www.w3.org/2001/XMLSchema#boolean",
            &mut ns_registry,
        )
        .unwrap();
        assert!(matches!(
            result.term,
            TemplateTerm::Value(FlakeValue::Boolean(true))
        ));
        assert!(result.dtc.is_some());
    }

    #[test]
    fn test_parse_rdf_type() {
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/", "Person": "ex:Person"},
            "@id": "ex:alice",
            "@type": "Person"
        });

        let txn = parse_transaction(
            &json,
            TxnType::Insert,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();

        // Should have one triple: ex:alice rdf:type ex:Person
        assert_eq!(txn.insert_templates.len(), 1);

        let template = &txn.insert_templates[0];
        // Predicate should be rdf:type
        if let TemplateTerm::Sid(sid) = &template.predicate {
            assert_eq!(sid.namespace_code, 3); // NS_RDF
            assert_eq!(sid.name.as_ref(), "type");
        } else {
            panic!("Expected Sid for predicate");
        }
    }

    #[test]
    fn test_parse_value_object() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let mut templates: Vec<TripleTemplate> = Vec::new();
        let ctx = ParsedContext::new();

        // @value with @type - should preserve datatype
        let val = json!({"@value": "42", "@type": "http://www.w3.org/2001/XMLSchema#integer"});
        let result = parse_expanded_value(
            &val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            &mut templates,
            true,
        )
        .unwrap();
        assert!(matches!(
            result.term,
            TemplateTerm::Value(FlakeValue::Long(42))
        ));
        let dtc = result.dtc.as_ref().expect("should have dtc");
        assert!(dtc.datatype().name.as_ref().contains("integer"));
    }

    /// A value object under a term typed `@id` or `@vocab` inserts the
    /// literal it would under an untyped term, not an IRI.
    #[test]
    fn value_object_under_id_or_vocab_term_inserts_a_literal() {
        let templates = |unit: Value, value: Value| {
            let doc = json!({
                "@context": {
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#",
                    "unit": unit
                },
                "@id": "ex:price",
                "unit": value
            });
            parse_doc(&doc, TxnType::Insert)
                .map(|txn| format!("{:?}", txn.insert_templates))
                .map_err(|e| e.to_string())
        };
        for value in [
            json!({"@value": "TWD"}),
            json!({"@value": "TWD", "@language": "en"}),
            json!({"@value": "TWD", "@type": "xsd:string"}),
            json!({"@value": 5}),
        ] {
            let untyped = templates(json!("ex:unit"), value.clone()).unwrap();
            for coercion in ["@id", "@vocab"] {
                let coerced =
                    templates(json!({"@id": "ex:unit", "@type": coercion}), value.clone());
                assert_eq!(coerced.as_ref(), Ok(&untyped), "{value} under {coercion}");
            }
        }
    }

    #[test]
    fn test_parse_value_object_builtin_xsd_curie_without_context() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let mut templates: Vec<TripleTemplate> = Vec::new();
        let ctx = ParsedContext::new();

        let val = json!({"@value": "before", "@type": "xsd:string"});
        let result = parse_expanded_value(
            &val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            &mut templates,
            true,
        )
        .unwrap();

        assert!(matches!(
            result.term,
            TemplateTerm::Value(FlakeValue::String(ref s)) if s == "before"
        ));
        let dtc = result.dtc.as_ref().expect("should have dtc");
        assert_eq!(dtc.datatype().namespace_code, 2);
        assert_eq!(dtc.datatype().name.as_ref(), "string");
    }

    /// An `@language` that is not a `LANGTAG` is refused at ingest: no text
    /// serialization could write it without it ending the literal.
    #[test]
    fn test_parse_invalid_language_tag_is_rejected() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let mut templates: Vec<TripleTemplate> = Vec::new();
        let ctx = ParsedContext::new();
        let mut parse = |lang: &str| {
            parse_expanded_value(
                &json!({"@value": "hi", "@language": lang}),
                &ctx,
                &mut vars,
                &mut ns_registry,
                &mut templates,
                true,
            )
        };
        let err = parse("en . <urn:injected> <urn:p> \"pwned\" . #")
            .err()
            .expect("invalid tag must be refused");
        assert!(err.to_string().contains("invalid language tag"), "{err}");
        assert!(parse("en--ltr").is_ok());
    }

    #[test]
    fn test_parse_language_tagged_string() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let mut templates: Vec<TripleTemplate> = Vec::new();
        let ctx = ParsedContext::new();

        // @value with @language
        let val = json!({"@value": "Hello", "@language": "en"});
        let result = parse_expanded_value(
            &val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            &mut templates,
            true,
        )
        .unwrap();
        assert!(matches!(
            result.term,
            TemplateTerm::Value(FlakeValue::String(_))
        ));
        assert_eq!(
            result
                .dtc
                .as_ref()
                .and_then(|d: &DatatypeConstraint| d.lang_tag()),
            Some("en")
        );
    }

    #[test]
    fn test_parse_list_values() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();

        // Parse a @list with three string items
        let list_val = json!(["a", "b", "c"]);
        let mut templates = Vec::new();
        let results = parse_list_values(
            &list_val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            true,
            &mut templates,
        )
        .unwrap();

        assert_eq!(results.len(), 3);

        // Check each item has correct list_index
        assert_eq!(results[0].list_index, Some(0));
        assert_eq!(results[1].list_index, Some(1));
        assert_eq!(results[2].list_index, Some(2));

        // Check values
        assert!(matches!(
            &results[0].term,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "a"
        ));
        assert!(matches!(
            &results[1].term,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "b"
        ));
        assert!(matches!(
            &results[2].term,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "c"
        ));
    }

    #[test]
    fn test_parse_empty_list() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();

        // An empty @list denotes rdf:nil: ONE ParsedValue, an ordinary IRI
        // object with no list index (issue #1694 twin — it used to produce
        // zero values, silently losing the statement).
        let list_val = json!([]);
        let mut templates = Vec::new();
        let results = parse_list_values(
            &list_val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            true,
            &mut templates,
        )
        .unwrap();
        assert_eq!(results.len(), 1);
        assert!(results[0].list_index.is_none());
        let nil_sid = ns_registry.sid_for_iri(rdf::NIL);
        assert!(
            matches!(&results[0].term, TemplateTerm::Sid(sid) if *sid == nil_sid),
            "empty @list must parse to the rdf:nil IRI"
        );
        assert!(templates.is_empty(), "no side-emitted templates");
    }

    /// The singular fallback (`parse_expanded_value` reaching a `@list`
    /// object outside the array position) must agree with the plural path:
    /// an empty `@list` is the single term rdf:nil. It used to error with
    /// "Empty @list in unexpected position".
    #[test]
    fn test_parse_empty_list_single_value_position() {
        let mut vars = VarRegistry::new();
        let mut ns_registry = test_registry();
        let mut templates: Vec<TripleTemplate> = Vec::new();
        let ctx = ParsedContext::new();

        let val = json!({"@list": []});
        let result = parse_expanded_value(
            &val,
            &ctx,
            &mut vars,
            &mut ns_registry,
            &mut templates,
            true,
        )
        .unwrap();
        assert!(result.list_index.is_none());
        let nil_sid = ns_registry.sid_for_iri(rdf::NIL);
        assert!(
            matches!(&result.term, TemplateTerm::Sid(sid) if *sid == nil_sid),
            "empty @list must parse to the rdf:nil IRI"
        );
    }

    #[test]
    fn test_parse_list_in_insert() {
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();

        // Insert with @list - expanded JSON-LD form
        let json = json!([{
            "@id": "http://example.org/alice",
            "http://example.org/colors": [{"@list": [
                {"@value": "red"},
                {"@value": "green"},
                {"@value": "blue"}
            ]}]
        }]);

        let mut vars = VarRegistry::new();
        let mut write_graphs = WriteGraphs::new();
        let empty_aliases = HashMap::new();
        let mut blanks = BlankIssuer::default();
        let mut parse_ctx = TemplateParseCtx::new(
            &ctx,
            &mut vars,
            &mut ns_registry,
            true,
            true,
            &mut write_graphs,
            &empty_aliases,
            TEST_LEDGER,
            GraphRole::UpdateTemplate,
            &mut blanks,
        );
        let templates =
            parse_expanded_triples_with_ctx(&json, &GraphScope::default_graph(), &mut parse_ctx)
                .unwrap();

        // Should have 3 templates, one for each list item
        assert_eq!(templates.len(), 3);

        // Check list indices
        assert_eq!(templates[0].list_index, Some(0));
        assert_eq!(templates[1].list_index, Some(1));
        assert_eq!(templates[2].list_index, Some(2));

        // Check values
        assert!(matches!(
            &templates[0].object,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "red"
        ));
        assert!(matches!(
            &templates[1].object,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "green"
        ));
        assert!(matches!(
            &templates[2].object,
            TemplateTerm::Value(FlakeValue::String(s)) if s == "blue"
        ));
    }

    #[test]
    fn test_parse_nested_blank_node() {
        // A property value that is a node object without @id should be treated as a blank node.
        // Input is in expanded JSON-LD form (arrays around values, @type is array of strings).
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();
        let mut vars = VarRegistry::new();
        let mut write_graphs = WriteGraphs::new();

        let expanded = json!([{
            "@id": "http://example.org/thing/1",
            "http://example.org/relatedTo": [{
                "@type": ["http://example.org/Widget"],
                "http://example.org/name": [{"@value": "nested-widget"}]
            }]
        }]);

        let empty_aliases = HashMap::new();
        let mut blanks = BlankIssuer::default();
        let mut parse_ctx = TemplateParseCtx::new(
            &ctx,
            &mut vars,
            &mut ns_registry,
            false,
            true,
            &mut write_graphs,
            &empty_aliases,
            TEST_LEDGER,
            GraphRole::UpdateTemplate,
            &mut blanks,
        );
        let templates = parse_expanded_triples_with_ctx(
            &expanded,
            &GraphScope::default_graph(),
            &mut parse_ctx,
        )
        .unwrap();

        // Should have 3 triples (order: nested triples first, then parent reference):
        //   _:b0    rdf:type  Widget           (nested, materialized first)
        //   _:b0    name      "nested-widget"  (nested, materialized first)
        //   thing/1 relatedTo _:b0             (parent reference, added last)
        assert_eq!(templates.len(), 3);

        // Find the parent→blank node reference triple (parent subject is a Sid)
        let ref_triple = templates
            .iter()
            .find(|t| matches!(&t.subject, TemplateTerm::Sid(_)))
            .expect("Expected a triple with parent Sid subject");
        assert!(matches!(&ref_triple.object, TemplateTerm::BlankNode(_)));

        // Extract the blank node label from the reference
        let bnode_label = match &ref_triple.object {
            TemplateTerm::BlankNode(label) => label.clone(),
            _ => panic!("Expected BlankNode"),
        };

        // The other 2 triples should use the same blank node as subject
        let bnode_triples: Vec<_> = templates
            .iter()
            .filter(|t| matches!(&t.subject, TemplateTerm::BlankNode(_)))
            .collect();
        assert_eq!(bnode_triples.len(), 2);
        for t in &bnode_triples {
            let label = match &t.subject {
                TemplateTerm::BlankNode(l) => l.as_str(),
                _ => unreachable!(),
            };
            assert_eq!(label, bnode_label);
        }
    }

    #[test]
    fn test_parse_doubly_nested_blank_nodes() {
        // Two levels of nesting, both without @id — must get distinct blank node IDs.
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();
        let mut vars = VarRegistry::new();
        let mut write_graphs = WriteGraphs::new();

        let expanded = json!([{
            "@id": "http://example.org/root",
            "http://example.org/outer": [{
                "@type": ["http://example.org/Outer"],
                "http://example.org/inner": [{
                    "@type": ["http://example.org/Inner"],
                    "http://example.org/value": [{"@value": "deep"}]
                }]
            }]
        }]);

        let empty_aliases = HashMap::new();
        let mut blanks = BlankIssuer::default();
        let mut parse_ctx = TemplateParseCtx::new(
            &ctx,
            &mut vars,
            &mut ns_registry,
            false,
            true,
            &mut write_graphs,
            &empty_aliases,
            TEST_LEDGER,
            GraphRole::UpdateTemplate,
            &mut blanks,
        );
        let templates = parse_expanded_triples_with_ctx(
            &expanded,
            &GraphScope::default_graph(),
            &mut parse_ctx,
        )
        .unwrap();

        // Collect all blank node labels used as subjects
        let bnode_subjects: Vec<&str> = templates
            .iter()
            .filter_map(|t| match &t.subject {
                TemplateTerm::BlankNode(label) => Some(label.as_str()),
                _ => None,
            })
            .collect();

        // There should be at least 2 distinct blank node labels (outer + inner)
        let mut unique: Vec<&str> = bnode_subjects.clone();
        unique.sort();
        unique.dedup();
        assert!(
            unique.len() >= 2,
            "Expected at least 2 distinct blank node labels, got: {unique:?}"
        );
    }

    #[test]
    fn test_parse_sibling_nested_blank_nodes() {
        // Two sibling nested objects without @id under different properties — distinct blank nodes.
        let mut ns_registry = test_registry();
        let ctx = ParsedContext::new();
        let mut vars = VarRegistry::new();
        let mut write_graphs = WriteGraphs::new();

        let expanded = json!([{
            "@id": "http://example.org/parent",
            "http://example.org/left": [{
                "@type": ["http://example.org/Left"],
                "http://example.org/label": [{"@value": "L"}]
            }],
            "http://example.org/right": [{
                "@type": ["http://example.org/Right"],
                "http://example.org/label": [{"@value": "R"}]
            }]
        }]);

        let empty_aliases = HashMap::new();
        let mut blanks = BlankIssuer::default();
        let mut parse_ctx = TemplateParseCtx::new(
            &ctx,
            &mut vars,
            &mut ns_registry,
            false,
            true,
            &mut write_graphs,
            &empty_aliases,
            TEST_LEDGER,
            GraphRole::UpdateTemplate,
            &mut blanks,
        );
        let templates = parse_expanded_triples_with_ctx(
            &expanded,
            &GraphScope::default_graph(),
            &mut parse_ctx,
        )
        .unwrap();

        // Collect blank node labels used as objects of the parent (the references)
        let bnode_refs: Vec<&str> = templates
            .iter()
            .filter(|t| matches!(&t.subject, TemplateTerm::Sid(_)))
            .filter_map(|t| match &t.object {
                TemplateTerm::BlankNode(label) => Some(label.as_str()),
                _ => None,
            })
            .collect();

        assert_eq!(
            bnode_refs.len(),
            2,
            "Expected 2 blank node references from parent"
        );
        assert_ne!(
            bnode_refs[0], bnode_refs[1],
            "Sibling blank nodes must have distinct labels"
        );
    }

    #[test]
    fn test_parse_nested_blank_node_insert() {
        // End-to-end: parse_insert with compact JSON-LD containing nested blank nodes.
        // This mirrors the real-world scenario from the bug report.
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {
                "ex": "http://example.org/",
                "prov": "http://www.w3.org/ns/prov#"
            },
            "@id": "ex:calendar/1",
            "@type": "ex:Calendar",
            "prov:wasGeneratedBy": {
                "@type": "prov:Generation",
                "prov:atTime": "2026-02-14T18:58:49Z",
                "prov:hadActivity": {
                    "@type": "prov:Activity",
                    "prov:atLocation": "row:1"
                }
            }
        });

        let txn = parse_transaction(
            &json,
            TxnType::Insert,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();

        // Should succeed and produce triples for:
        //   calendar/1  rdf:type       Calendar
        //   calendar/1  wasGeneratedBy _:b0
        //   _:b0        rdf:type       Generation
        //   _:b0        atTime         "2026-02-14T18:58:49Z"
        //   _:b0        hadActivity    _:b1
        //   _:b1        rdf:type       Activity
        //   _:b1        atLocation     "row:1"
        assert!(
            txn.insert_templates.len() >= 7,
            "Expected at least 7 triples, got {}",
            txn.insert_templates.len()
        );

        // Verify at least 2 distinct blank node subjects exist
        let bnode_subjects: std::collections::HashSet<_> = txn
            .insert_templates
            .iter()
            .filter_map(|t| match &t.subject {
                TemplateTerm::BlankNode(label) => Some(label.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            bnode_subjects.len() >= 2,
            "Expected at least 2 distinct blank node subjects, got: {bnode_subjects:?}"
        );
    }

    #[test]
    fn test_parse_nested_blank_node_without_type() {
        // Nested blank nodes do NOT require @type. Any object with properties
        // but no @id is a blank node per the JSON-LD spec.
        let mut ns_registry = test_registry();
        let json = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:andrew",
            "ex:name": "andrew",
            "ex:friend": {
                "ex:name": "ben",
                "ex:friend": {
                    "ex:name": "jake"
                }
            }
        });

        let txn = parse_transaction(
            &json,
            TxnType::Insert,
            TxnOpts::default(),
            &mut ns_registry,
            TEST_LEDGER,
        )
        .unwrap();

        // Should produce:
        //   andrew  name    "andrew"
        //   andrew  friend  _:b0
        //   _:b0    name    "ben"
        //   _:b0    friend  _:b1
        //   _:b1    name    "jake"
        assert_eq!(
            txn.insert_templates.len(),
            5,
            "Expected 5 triples, got {}",
            txn.insert_templates.len()
        );

        // Verify 2 distinct blank node subjects (ben and jake)
        let bnode_subjects: std::collections::HashSet<_> = txn
            .insert_templates
            .iter()
            .filter_map(|t| match &t.subject {
                TemplateTerm::BlankNode(label) => Some(label.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            bnode_subjects.len(),
            2,
            "Expected 2 distinct blank node subjects, got: {bnode_subjects:?}"
        );
    }

    // ---------------------------------------------------------------------
    // Graph scope (B1): a template's graph is its innermost enclosing scope.
    // ---------------------------------------------------------------------

    const G: &str = "http://example.org/g";
    const G2: &str = "http://example.org/g2";

    fn parse_doc(json: &Value, txn_type: TxnType) -> Result<Txn> {
        let mut ns = test_registry();
        parse_transaction(json, txn_type, TxnOpts::default(), &mut ns, TEST_LEDGER)
    }

    fn in_graph(iri: &str) -> TemplateGraph {
        TemplateGraph::Iri(iri.into())
    }

    /// Every insert template's graph, as `(subject kind, graph)` pairs are
    /// awkward to assert on; the graphs alone say where each statement lands.
    fn graphs(templates: &[TripleTemplate]) -> Vec<TemplateGraph> {
        templates.iter().map(|t| t.graph.clone()).collect()
    }

    #[test]
    fn scope_inherits_to_nested_and_anonymous_nodes() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{
                "@id": "ex:root",
                "@graph": "ex:g",
                "ex:named": {"@id": "ex:n", "ex:q": 1},
                "ex:anon": {"ex:r": 2, "ex:deeper": {"ex:s": 3}},
                "ex:items": {"@list": [{"ex:t": 4}, {"@id": "ex:li", "ex:u": 5}]}
            }]
        });
        for txn_type in [TxnType::Insert, TxnType::Upsert] {
            let txn = parse_doc(&doc, txn_type).unwrap();
            assert!(txn.insert_templates.len() >= 10, "{txn_type:?}");
            assert!(
                graphs(&txn.insert_templates)
                    .iter()
                    .all(|g| *g == in_graph(G)),
                "{txn_type:?}: every template must land in the selector's graph: {:?}",
                graphs(&txn.insert_templates)
            );
            assert_eq!(txn.write_graphs.iter().collect::<Vec<_>>(), vec![G]);
        }
    }

    #[test]
    fn nested_own_selector_wins_and_siblings_keep_parent_scope() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:root",
            "@graph": "ex:g",
            "ex:a": {"@id": "ex:x", "@graph": "ex:g2", "ex:p": 1, "ex:in": {"ex:q": 2}},
            "ex:b": {"@id": "ex:y", "ex:p": 3}
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        let mut ns = test_registry();
        let p = ns.sid_for_iri("http://example.org/p");
        let q = ns.sid_for_iri("http://example.org/q");
        let graph_of = |pred: &fluree_db_core::Sid, obj: i64| {
            txn.insert_templates
                .iter()
                .find(|t| {
                    matches!(&t.predicate, TemplateTerm::Sid(s) if s == pred)
                        && matches!(&t.object, TemplateTerm::Value(FlakeValue::Long(n)) if *n == obj)
                })
                .map(|t| t.graph.clone())
                .expect("template present")
        };
        // ex:x carries its own selector: it and everything under it are in g2.
        assert_eq!(graph_of(&p, 1), in_graph(G2));
        assert_eq!(graph_of(&q, 2), in_graph(G2));
        // Its sibling ex:y has none, so it inherits the parent's g.
        assert_eq!(graph_of(&p, 3), in_graph(G));
    }

    /// P7c: the update's `graph` key is the transaction default; a node
    /// selector overrides it for the node's whole subtree.
    #[test]
    fn update_node_selector_beats_txn_graph_for_subtree() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "graph": "ex:g",
            "insert": {
                "@id": "ex:s",
                "@graph": "ex:g2",
                "ex:child": {"@id": "ex:c", "ex:v": 1}
            }
        });
        let txn = parse_doc(&doc, TxnType::Update).unwrap();
        assert!(
            graphs(&txn.insert_templates)
                .iter()
                .all(|g| *g == in_graph(G2)),
            "{:?}",
            graphs(&txn.insert_templates)
        );
        // WITH semantics: the WHERE default graph is still the `graph` key.
        assert_eq!(
            txn.update_where_default_graph_iris,
            Some(vec![G.to_string()])
        );
    }

    /// P7e: a delete of a nested `@id` node under a selector retracts in the
    /// selector's graph, not the default graph.
    #[test]
    fn update_delete_nested_node_retracts_in_node_graph() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "delete": {
                "@id": "ex:s",
                "@graph": "ex:g",
                "ex:child": {"@id": "ex:c", "ex:v": 1}
            }
        });
        let txn = parse_doc(&doc, TxnType::Update).unwrap();
        assert_eq!(txn.delete_templates.len(), 2);
        assert!(graphs(&txn.delete_templates)
            .iter()
            .all(|g| *g == in_graph(G)));
    }

    /// Graphs in one document scope independently: a node with no selector
    /// after a scoped one lands back in the enclosing graph.
    #[test]
    fn sugar_and_update_key_scope_subtrees() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "graph": "ex:g",
            "insert": [
                ["graph", "ex:g2", {"@id": "ex:a", "ex:p": {"ex:q": 1}}],
                {"@id": "ex:b", "ex:p": {"ex:q": 2}}
            ]
        });
        let txn = parse_doc(&doc, TxnType::Update).unwrap();
        let (in_g2, in_g): (Vec<_>, Vec<_>) = txn
            .insert_templates
            .iter()
            .partition(|t| t.graph == in_graph(G2));
        assert_eq!(in_g2.len(), 2, "ex:a's link and its anonymous child");
        assert_eq!(in_g.len(), 2);
        assert!(in_g.iter().all(|t| t.graph == in_graph(G)));
    }

    /// D-B4: a variable graph in update templates denotes the WHERE's
    /// `GRAPH ?g` binding, never a graph literally named `?g`.
    #[test]
    fn variable_graph_in_update_templates_is_var() {
        for insert in [
            json!([["graph", "?g", {"@id": "?s", "ex:seen": true}]]),
            json!({"@id": "?s", "@graph": "?g", "ex:seen": true}),
        ] {
            let doc = json!({
                "@context": {"ex": "http://example.org/"},
                "where": [["graph", "?g", {"@id": "?s", "ex:p": "?o"}]],
                "insert": insert
            });
            let txn = parse_doc(&doc, TxnType::Update).unwrap();
            let g = txn.vars.get("?g").expect("?g registered with its ? prefix");
            assert!(txn
                .insert_templates
                .iter()
                .all(|t| t.graph == TemplateGraph::Var(g)));
            assert!(
                txn.write_graphs.is_empty(),
                "no graph named ?g: {:?}",
                txn.write_graphs
            );
        }
    }

    #[test]
    fn variable_graph_outside_update_templates_rejected() {
        let insert = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "@graph": "?g",
            "ex:p": 1
        });
        let err = parse_doc(&insert, TxnType::Insert).unwrap_err().to_string();
        assert!(
            err.starts_with("Parse error: ") && err.contains("variable"),
            "{err}"
        );

        let key = json!({
            "@context": {"ex": "http://example.org/"},
            "graph": "?g",
            "insert": {"@id": "ex:s", "ex:p": 1}
        });
        let err = parse_doc(&key, TxnType::Update).unwrap_err().to_string();
        assert!(
            err.starts_with("Parse error: ") && err.contains("?g"),
            "{err}"
        );
    }

    #[test]
    fn default_keyword_is_default_graph_everywhere() {
        let docs = [
            (
                TxnType::Insert,
                json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:s", "@graph": "default", "ex:p": 1}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"ex": "http://example.org/"}, "graph": "default", "insert": {"@id": "ex:s", "ex:p": 1}}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"ex": "http://example.org/"}, "insert": [["graph", "default", {"@id": "ex:s", "ex:p": 1}]]}),
            ),
        ];
        for (txn_type, doc) in docs {
            let txn = parse_doc(&doc, txn_type).unwrap();
            assert!(
                txn.insert_templates
                    .iter()
                    .all(|t| t.graph == TemplateGraph::Default),
                "{doc}"
            );
            assert!(txn.write_graphs.is_empty(), "{doc}");
        }
    }

    /// L-X4: `config` names the ledger's config graph in every position.
    #[test]
    fn config_keyword_names_the_ledger_config_graph() {
        let config_iri = fluree_db_core::graph_registry::config_graph_iri(TEST_LEDGER);
        let docs = [
            (
                TxnType::Insert,
                json!({"@context": {"f": "https://ns.flur.ee/db#"}, "@id": "urn:cfg", "@graph": "config", "@type": "f:LedgerConfig"}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"f": "https://ns.flur.ee/db#"}, "graph": "config", "insert": {"@id": "urn:cfg", "@type": "f:LedgerConfig"}}),
            ),
        ];
        for (txn_type, doc) in docs {
            let txn = parse_doc(&doc, txn_type).unwrap();
            assert!(txn
                .insert_templates
                .iter()
                .all(|t| t.graph == in_graph(&config_iri)));
            assert!(txn.write_graphs.contains(&config_iri));
        }
    }

    #[test]
    fn txn_meta_keyword_is_not_a_write_target() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "@graph": "txn-meta",
            "ex:p": 1
        });
        let err = parse_doc(&doc, TxnType::Insert).unwrap_err().to_string();
        assert!(
            err.starts_with("Parse error: ")
                && err.contains("reserved system graph")
                && err.contains("#txn-meta"),
            "{err}"
        );
    }

    /// L-X4: a graph name that is not an absolute IRI is refused instead of
    /// minting a relative-IRI graph.
    #[test]
    fn relative_graph_name_refused() {
        let doc = json!({"@id": "http://example.org/s", "@graph": "g1", "http://example.org/p": 1});
        let err = parse_doc(&doc, TxnType::Insert).unwrap_err().to_string();
        assert!(
            err.starts_with("Parse error: ") && err.contains("\"g1\""),
            "{err}"
        );

        // With @base the same name is absolute.
        let based = json!({
            "@context": {"@base": "http://example.org/"},
            "@id": "s",
            "@graph": "g1",
            "http://example.org/p": 1
        });
        let txn = parse_doc(&based, TxnType::Insert).unwrap();
        assert!(txn.write_graphs.contains("http://example.org/g1"));
    }

    /// A graph name that expands to no absolute IRI is kept only as an address
    /// of the ledger being written (`GraphName::Address`). Another ledger's
    /// address, in every form and every graph position, is refused here at
    /// parse with the error the name has without that reading; staging never
    /// sees it.
    #[test]
    fn only_this_ledgers_address_is_kept_as_a_graph_name() {
        let ctx = json!({"ex": "http://example.org/"});
        let positions = |name: &str| {
            [
                (
                    "the update graph key",
                    TxnType::Update,
                    json!({"@context": ctx, "graph": name, "insert": {"@id": "ex:s", "ex:p": 1}}),
                ),
                (
                    "a node @graph",
                    TxnType::Insert,
                    json!({"@context": ctx, "@graph": [{"@id": "ex:s", "@graph": name, "ex:p": 1}]}),
                ),
                (
                    "a [\"graph\", …] item",
                    TxnType::Update,
                    json!({"@context": ctx, "insert": [["graph", name, {"@id": "ex:s", "ex:p": 1}]]}),
                ),
            ]
        };
        // This ledger (`test:main`): kept as written, for staging to read
        // through the graph-position table (which refuses the pin and
        // `#txn-meta` there).
        for name in [
            "test",
            "test:main",
            "test#config",
            "test:main#config",
            "test:main#http://example.org/g",
            "test:main@t:1",
            "test#txn-meta",
        ] {
            for (position, txn_type, doc) in positions(name) {
                let txn = parse_doc(&doc, txn_type)
                    .unwrap_or_else(|e| panic!("{name} in {position}: {e}"));
                assert!(
                    txn.write_graphs.contains(name),
                    "{name} in {position}: {:?}",
                    txn.write_graphs
                );
            }
        }
        // Another ledger: refused at parse, as the name is without the
        // address reading (an undefined prefix under strict checking, or no
        // scheme at all).
        for (name, refusal) in [
            ("other:main", "is not defined"),
            ("other:main#config", "is not defined"),
            ("other:main#http://example.org/g", "is not defined"),
            ("other:main@t:1", "is not defined"),
            ("other", "does not name an absolute IRI"),
            ("other#config", "does not name an absolute IRI"),
            ("test2#config", "does not name an absolute IRI"),
            // An unknown keyword is no graph of this ledger's address.
            ("test:main#foo", "is not defined"),
            ("test#foo", "does not name an absolute IRI"),
        ] {
            for (position, txn_type, doc) in positions(name) {
                let err = parse_doc(&doc, txn_type)
                    .err()
                    .unwrap_or_else(|| panic!("{name} in {position} parsed"))
                    .to_string();
                assert!(err.contains(refusal), "{name} in {position}: {err}");
            }
        }
    }

    #[test]
    fn invalid_graph_value_refused() {
        let doc = json!({"@id": "http://example.org/s", "@graph": 3, "http://example.org/p": 1});
        let err = parse_doc(&doc, TxnType::Insert).unwrap_err().to_string();
        assert!(
            err.starts_with("Parse error: ") || err.starts_with("JSON-LD error: "),
            "{err}"
        );
    }

    /// Graph insert / sync: the request graph is the root scope. A selector
    /// naming it is accepted; any other graph is refused.
    #[test]
    fn graph_insert_root_scope_refuses_other_scopes() {
        let target = GraphSel::Graph(G.to_string());
        let mut ns = test_registry();
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "ex:child": {"ex:v": 1}
        });
        let txn =
            parse_graph_insert(&doc, &target, TxnOpts::default(), &mut ns, TEST_LEDGER).unwrap();
        assert!(txn.insert_templates.iter().all(|t| t.graph == in_graph(G)));
        assert!(txn.write_graphs.contains(G));

        let same = json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:s", "@graph": "ex:g", "ex:p": 1});
        parse_graph_insert(&same, &target, TxnOpts::default(), &mut ns, TEST_LEDGER).unwrap();

        // Another named graph, or the default graph, is not the target.
        for selector in ["ex:g2", "default"] {
            let other = json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:s", "ex:c": {"@id": "ex:c", "@graph": selector, "ex:p": 1}});
            let err = parse_graph_insert(&other, &target, TxnOpts::default(), &mut ns, TEST_LEDGER)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("must not address a graph other than the target"),
                "{selector}: {err}"
            );
        }
    }

    // ---------------------------------------------------------------------
    // JSON-LD 1.1 named-graph objects: `{"@id": G, "@graph": [nodes]}`.
    // ---------------------------------------------------------------------

    const NG: &str = "http://example.org/NG";

    /// The graph of the template whose predicate ends with `local`.
    fn graph_of_pred(txn: &Txn, local: &str) -> TemplateGraph {
        let hits: Vec<&TripleTemplate> = txn
            .insert_templates
            .iter()
            .filter(|t| matches!(&t.predicate, TemplateTerm::Sid(s) if &*s.name == local))
            .collect();
        assert_eq!(hits.len(), 1, "one ex:{local} template: {hits:?}");
        hits[0].graph.clone()
    }

    /// P6a: the owner's own properties stay in the enclosing graph; the
    /// content goes to the graph the owner names.
    #[test]
    fn named_graph_object_single() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:NG",
            "ex:label": "w",
            "@graph": [{"@id": "ex:a", "ex:p": 1}, {"ex:q": 2}]
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(graph_of_pred(&txn, "label"), TemplateGraph::Default);
        assert_eq!(graph_of_pred(&txn, "p"), in_graph(NG));
        assert_eq!(graph_of_pred(&txn, "q"), in_graph(NG));
        assert!(txn.txn_meta.is_empty(), "a named graph's keys are data");
        assert_eq!(txn.write_graphs.iter().collect::<Vec<_>>(), vec![NG]);
    }

    /// P6b: a named graph inside an envelope. Its content used to be read as
    /// the owner's graph *selector* (the first content node's `@id`) and
    /// dropped.
    #[test]
    fn named_graph_object_in_envelope() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [
                {"@id": "ex:plain", "ex:r": 0},
                {"@id": "ex:NG", "@graph": [{"@id": "ex:a", "ex:p": 1}]}
            ]
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(graph_of_pred(&txn, "r"), TemplateGraph::Default);
        assert_eq!(graph_of_pred(&txn, "p"), in_graph(NG));
    }

    /// Named graphs nest: each node's content goes to the innermost graph
    /// that names it, and the dataset stays flat.
    #[test]
    fn named_graph_object_nested() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{
                "@id": "ex:NG",
                "@graph": [
                    {"@id": "ex:NG2", "ex:label": "inner", "@graph": [{"@id": "ex:b", "ex:q": 2}]},
                    {"@id": "ex:a", "ex:p": 1}
                ]
            }]
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(graph_of_pred(&txn, "p"), in_graph(NG));
        assert_eq!(
            graph_of_pred(&txn, "label"),
            in_graph(NG),
            "NG2's own data is in NG"
        );
        assert_eq!(graph_of_pred(&txn, "q"), in_graph("http://example.org/NG2"));
    }

    /// A named graph as a property value: the link is in the current scope,
    /// the content in the named graph.
    #[test]
    fn named_graph_object_as_property_value() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "ex:source": {"@id": "ex:NG", "@graph": [{"@id": "ex:a", "ex:p": 1}]}
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(graph_of_pred(&txn, "source"), TemplateGraph::Default);
        assert_eq!(graph_of_pred(&txn, "p"), in_graph(NG));
    }

    /// The object form with properties is content too: `ex:g9`'s statement
    /// is in the graph `ex:o` names, and `ex:o`'s own statement is in the
    /// enclosing graph. It used to write `ex:o ex:q 2` into `ex:g9` and drop
    /// `ex:g9 ex:p 1`.
    #[test]
    fn object_form_graph_with_properties_is_content() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{"@id": "ex:o", "@graph": {"@id": "ex:g9", "ex:p": 1}, "ex:q": 2}]
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(graph_of_pred(&txn, "q"), TemplateGraph::Default);
        assert_eq!(graph_of_pred(&txn, "p"), in_graph("http://example.org/o"));
    }

    #[test]
    fn named_graph_object_blank_or_anonymous_name_rejected() {
        for doc in [
            // blank-node graph name
            json!({"@id": "_:g", "@graph": [{"@id": "http://example.org/a", "http://example.org/p": 1}]}),
            // a graph object without `@id` below the top level
            json!({"@id": "http://example.org/s", "http://example.org/p": {"@graph": [{"@id": "http://example.org/a", "http://example.org/q": 1}]}}),
        ] {
            let err = parse_doc(&doc, TxnType::Insert).unwrap_err().to_string();
            assert!(err.starts_with("Parse error: "), "{doc}: {err}");
        }
        // A variable cannot name one either, even in update templates.
        let update = json!({
            "where": [{"@id": "?s", "http://example.org/p": "?o"}],
            "insert": {"@id": "?g", "@graph": [{"@id": "?s", "http://example.org/q": 1}]}
        });
        let err = parse_doc(&update, TxnType::Update).unwrap_err().to_string();
        assert!(err.starts_with("Parse error: "), "{err}");
    }

    /// Graph insert / sync: the request names the graph; a named-graph object
    /// in the payload is refused, even one naming the request's own graph.
    #[test]
    fn graph_insert_refuses_named_graph_objects() {
        let target = GraphSel::Graph(NG.to_string());
        let mut ns = test_registry();
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:NG",
            "@graph": [{"@id": "ex:a", "ex:p": 1}]
        });
        let err = parse_graph_insert(&doc, &target, TxnOpts::default(), &mut ns, TEST_LEDGER)
            .unwrap_err()
            .to_string();
        assert!(err.contains("must not address named graphs"), "{err}");

        // `{"@id": G, "@graph": []}` is an empty named graph, not the
        // explicitly empty envelope a sync may clear a graph with.
        let empty_named = json!({"@id": NG, "@graph": []});
        assert!(parse_graph_insert(
            &empty_named,
            &target,
            TxnOpts::default(),
            &mut ns,
            TEST_LEDGER
        )
        .is_err());
        let empty_envelope = json!({"@graph": []});
        let txn = parse_graph_insert(
            &empty_envelope,
            &target,
            TxnOpts::default(),
            &mut ns,
            TEST_LEDGER,
        )
        .unwrap();
        assert!(txn.insert_templates.is_empty());
    }

    // ---------------------------------------------------------------------
    // Document-scoped blank-node labels (D-B5).
    // ---------------------------------------------------------------------

    fn blank_labels(templates: &[TripleTemplate]) -> std::collections::BTreeSet<String> {
        templates
            .iter()
            .flat_map(|t| [&t.subject, &t.object])
            .filter_map(|term| match term {
                TemplateTerm::BlankNode(label) => Some(label.clone()),
                _ => None,
            })
            .collect()
    }

    /// N4: anonymous nodes in different `["graph", …]` items are different
    /// nodes. The label counter used to restart for every item, so all of
    /// them became `_:b0` and merged.
    #[test]
    fn blank_issuer_is_document_scoped_across_sugar_items() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "insert": [
                ["graph", "ex:g", {"@id": "ex:a", "ex:p": {"ex:v": 1}}],
                ["graph", "ex:g", {"@id": "ex:b", "ex:p": {"ex:v": 2}}],
                {"@id": "ex:c", "ex:p": {"ex:v": 3}}
            ]
        });
        let txn = parse_doc(&doc, TxnType::Update).unwrap();
        assert_eq!(
            blank_labels(&txn.insert_templates).len(),
            3,
            "three anonymous nodes, three labels: {:?}",
            blank_labels(&txn.insert_templates)
        );
    }

    /// A user label of the issuer's own form stays that one node, and an
    /// anonymous node never shares it, whichever comes first.
    #[test]
    fn user_b_label_never_collides_with_anonymous() {
        let user_first = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [
                {"@id": "_:b0", "ex:p": 1},
                {"@id": "ex:s", "ex:q": {"ex:v": 2}}
            ]
        });
        let anon_first = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [
                {"@id": "ex:s", "ex:q": {"ex:v": 2}},
                {"@id": "_:b0", "ex:p": 1},
                {"@id": "_:b1", "ex:p": 3}
            ]
        });
        for doc in [user_first, anon_first] {
            let txn = parse_doc(&doc, TxnType::Insert).unwrap();
            let labels = blank_labels(&txn.insert_templates);
            let users = doc["@graph"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|n| n["@id"].as_str().is_some_and(|id| id.starts_with("_:")))
                .count();
            assert_eq!(labels.len(), users + 1, "{doc}: {labels:?}");
            assert!(
                labels.contains("_:b0"),
                "the user's label is kept: {labels:?}"
            );
        }
        // Without a collision nothing is re-labelled.
        let plain = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{"@id": "_:mine", "ex:p": 1}, {"@id": "ex:s", "ex:q": {"ex:v": 2}}]
        });
        let labels = blank_labels(&parse_doc(&plain, TxnType::Insert).unwrap().insert_templates);
        assert!(
            labels.contains("_:b0") && labels.contains("_:mine"),
            "{labels:?}"
        );
    }

    // ---------------------------------------------------------------------
    // Keywords on node objects (D-B3, L-B13, L-B16).
    // ---------------------------------------------------------------------

    fn pred_local(t: &TripleTemplate) -> String {
        match &t.predicate {
            TemplateTerm::Sid(s) => s.name.to_string(),
            other => format!("{other:?}"),
        }
    }

    fn sid_local(term: &TemplateTerm) -> String {
        match term {
            TemplateTerm::Sid(s) => s.name.to_string(),
            other => format!("{other:?}"),
        }
    }

    /// `@reverse` (keyword and a context term defined with `@reverse`) emits
    /// the inverse statement. The keyword used to become a predicate named
    /// `@reverse`, and the term form was written forward.
    #[test]
    fn reverse_properties_emit_the_inverse_statement() {
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "parent": {"@reverse": "ex:child", "@type": "@id"}
            },
            "@id": "ex:kid",
            "parent": "ex:mom",
            "@reverse": {"ex:child": {"@id": "ex:dad", "ex:name": "Dad"}}
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        let mut child: Vec<(String, String)> = txn
            .insert_templates
            .iter()
            .filter(|t| pred_local(t) == "child")
            .map(|t| (sid_local(&t.subject), sid_local(&t.object)))
            .collect();
        child.sort();
        assert_eq!(
            child,
            [
                ("dad".to_string(), "kid".to_string()),
                ("mom".to_string(), "kid".to_string())
            ]
        );
        assert!(
            txn.insert_templates.iter().any(|t| pred_local(t) == "name"),
            "the reverse value node's own statements are written"
        );
    }

    /// `@included` nodes are written in the owner's scope with no linking
    /// statement; `@index` carries none.
    #[test]
    fn included_nodes_share_the_owner_scope_and_index_is_dropped() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{
                "@id": "ex:a",
                "@graph": "ex:g",
                "@index": "ignored",
                "ex:p": 1,
                "@included": [{"@id": "ex:b", "ex:q": {"ex:r": 2}}]
            }]
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        let preds: Vec<String> = txn.insert_templates.iter().map(pred_local).collect();
        assert_eq!(txn.insert_templates.len(), 3, "{preds:?}");
        assert!(txn.insert_templates.iter().all(|t| t.graph == in_graph(G)));
        assert!(!preds.iter().any(|p| p.starts_with('@')), "{preds:?}");
    }

    /// L-B16: `@nest` merges into the enclosing node through the whole
    /// transaction path (expansion, then templates).
    #[test]
    fn nest_properties_belong_to_the_enclosing_node() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "@nest": {"ex:a": 1, "@nest": {"ex:b": 2}}
        });
        let txn = parse_doc(&doc, TxnType::Insert).unwrap();
        assert_eq!(txn.insert_templates.len(), 2);
        assert!(txn
            .insert_templates
            .iter()
            .all(|t| sid_local(&t.subject) == "s"));
    }

    /// L-B13: keys that merely start with `@` are ordinary property names,
    /// as before; keyword-form keys that are not supported on a node object
    /// are refused rather than written as a predicate named after the key.
    #[test]
    fn keyword_form_keys_refused_other_at_keys_unchanged() {
        let odata = json!({
            "@id": "http://example.org/s",
            "@odata.etag": "W/\"1\"",
            "http://example.org/p": 1
        });
        let txn = parse_doc(&odata, TxnType::Insert).unwrap();
        // Exactly the predicate the key always produced: the key, as an IRI.
        let odata_pred = test_registry().sid_for_iri("@odata.etag");
        assert_eq!(txn.insert_templates.len(), 2);
        assert!(
            txn.insert_templates
                .iter()
                .any(|t| matches!(&t.predicate, TemplateTerm::Sid(s) if *s == odata_pred)),
            "{:?}",
            txn.insert_templates
        );

        for key in ["@foo", "@language", "@direction", "@value"] {
            let mut doc = serde_json::Map::new();
            doc.insert("@id".into(), json!("http://example.org/s"));
            doc.insert("http://example.org/p".into(), json!(1));
            doc.insert(key.into(), json!("x"));
            let err = parse_doc(&Value::Object(doc), TxnType::Insert);
            match err {
                Err(e) => {
                    let msg = e.to_string();
                    assert!(
                        msg.starts_with("Parse error: ") || msg.starts_with("JSON-LD error: "),
                        "{key}: {msg}"
                    );
                }
                Ok(txn) => panic!("{key} must be refused, got {:?}", txn.insert_templates),
            }
        }
    }

    /// A transaction body's `opts.shapes` and `opts.uniqueProperties` reach
    /// the transaction on every surface that parses it (the HTTP server used
    /// to be the only one reading them), for inserts and updates alike; a
    /// caller's own options win, and a malformed value is refused.
    #[test]
    fn body_constraints_are_read_from_opts() {
        let shapes = json!({"@id": "http://example.org/Shape", "@type": "http://www.w3.org/ns/shacl#NodeShape"});
        let body = |extra: Value| {
            let mut doc = json!({
                "opts": {"shapes": shapes, "uniqueProperties": ["http://example.org/email"]},
                "@id": "http://example.org/a",
                "http://example.org/email": "a@x"
            });
            if let Value::Object(map) = extra {
                doc.as_object_mut().unwrap().extend(map);
            }
            doc
        };
        let txn = parse_doc(&body(json!({})), TxnType::Insert).unwrap();
        assert_eq!(txn.opts.shapes, Some(shapes.clone()));
        assert_eq!(
            txn.opts.unique_properties,
            Some(vec!["http://example.org/email".to_string()])
        );

        let update = json!({
            "opts": {"shapes": [shapes]},
            "insert": {"@id": "http://example.org/a", "http://example.org/p": 1}
        });
        let txn = parse_doc(&update, TxnType::Update).unwrap();
        assert_eq!(txn.opts.shapes, Some(json!([shapes])));

        // The caller's own options win over the body's.
        let mut ns = test_registry();
        let mine = json!({"@id": "http://example.org/Mine"});
        let txn = parse_transaction(
            &body(json!({})),
            TxnType::Insert,
            TxnOpts {
                shapes: Some(mine.clone()),
                ..TxnOpts::default()
            },
            &mut ns,
            TEST_LEDGER,
        )
        .unwrap();
        assert_eq!(txn.opts.shapes, Some(mine));

        for (opts, what) in [
            (json!({"shapes": "not a document"}), "shapes"),
            (json!({"shapes": [1]}), "shapes"),
            (
                json!({"uniqueProperties": "http://example.org/email"}),
                "uniqueProperties",
            ),
            (json!({"uniqueProperties": [1]}), "uniqueProperties"),
        ] {
            let doc =
                json!({"opts": opts, "@id": "http://example.org/a", "http://example.org/p": 1});
            let err = parse_doc(&doc, TxnType::Insert).unwrap_err().to_string();
            assert!(
                err.starts_with("Parse error: ") && err.contains(what),
                "{opts}: {err}"
            );
        }
    }

    /// A sample value for each reasoning key a query reads. Listing every key
    /// of [`REASONING_KEYS`] is checked, so a key the query parser gains is
    /// refused on a write and tested here before it ships.
    fn reasoning_samples() -> Vec<(&'static str, Value)> {
        let samples = vec![
            ("reasoning", json!("datalog")),
            (
                "rules",
                json!([{
                    "@context": {"ex": "http://example.org/"},
                    "where": {"@id": "?a", "@type": "ex:Account"},
                    "insert": {"@id": "?a", "@type": "ex:Candidate"}
                }]),
            ),
            ("ontology", json!({"@graph": []})),
            ("reasoningBudget", json!({"maxFacts": 10})),
            ("reasoningTime", json!("2026-01-01T00:00:00Z")),
            (
                "rulesFrom",
                json!("rules:main@t:1#http://example.org/rules"),
            ),
            ("reasoningFreshness", json!("exact")),
        ];
        let mut listed: Vec<&str> = samples.iter().map(|(key, _)| *key).collect();
        let mut keys = REASONING_KEYS.to_vec();
        listed.sort_unstable();
        keys.sort_unstable();
        assert_eq!(listed, keys, "list a sample for every reasoning key");
        samples
    }

    /// The update the issue reports: its where names a fact only a rule
    /// derives, so without reasoning it matches nothing.
    fn derived_fact_update(extra: Value) -> Value {
        let mut doc = json!({
            "@context": {"ex": "http://example.org/"},
            "where": {"@id": "?a", "@type": "ex:Candidate"},
            "insert": {"@id": "?a", "ex:flagged": true}
        });
        doc.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        doc
    }

    fn assert_refused_as_reasoning(result: Result<Txn>, shown: &str, what: &str) {
        let err = match result {
            Err(err) => err.to_string(),
            Ok(_) => panic!("{what}: a reasoning key on a write must be refused"),
        };
        assert!(
            err.starts_with("Parse error: ")
                && err.contains(&format!("`{shown}` applies to queries, not updates"))
                && err.contains("does not evaluate reasoning"),
            "{what}: {err}"
        );
    }

    /// A write evaluates no reasoning, so every reasoning key a query reads is
    /// refused on one rather than ignored: at the top level of an update and
    /// in `opts` on an update, an insert and an upsert.
    #[test]
    fn writes_refuse_reasoning_keys() {
        for (key, value) in reasoning_samples() {
            let top = derived_fact_update(json!({ key: value.clone() }));
            assert_refused_as_reasoning(parse_doc(&top, TxnType::Update), key, "update, top level");

            let in_opts = derived_fact_update(json!({"opts": { key: value.clone() }}));
            let shown = format!("opts.{key}");
            assert_refused_as_reasoning(
                parse_doc(&in_opts, TxnType::Update),
                &shown,
                "update, opts",
            );

            for txn_type in [TxnType::Insert, TxnType::Upsert] {
                let data = json!({
                    "@context": {"ex": "http://example.org/"},
                    "opts": { key: value.clone() },
                    "@id": "ex:a",
                    "ex:p": 1
                });
                assert_refused_as_reasoning(
                    parse_doc(&data, txn_type),
                    &shown,
                    &format!("{txn_type:?}, opts"),
                );
                let envelope = json!({
                    "@context": {"ex": "http://example.org/"},
                    "opts": { key: value.clone() },
                    "@graph": [{"@id": "ex:a", "ex:p": 1}]
                });
                assert_refused_as_reasoning(
                    parse_doc(&envelope, txn_type),
                    &shown,
                    &format!("{txn_type:?} envelope, opts"),
                );
            }

            // Graph insert and graph sync parse through the same funnel, and
            // check an empty document's options before skipping its parse.
            let data = json!({
                "@context": {"ex": "http://example.org/"},
                "opts": { key: value.clone() },
                "@id": "ex:a",
                "ex:p": 1
            });
            let empty = json!({"opts": { key: value.clone() }, "@graph": []});
            let target = GraphSel::Graph(G.to_string());
            let mut ns = test_registry();
            for (doc, what) in [(&data, "a node"), (&empty, "an empty @graph")] {
                assert_refused_as_reasoning(
                    parse_graph_insert(doc, &target, TxnOpts::default(), &mut ns, TEST_LEDGER),
                    &shown,
                    &format!("graph insert of {what}, opts"),
                );
                assert_refused_as_reasoning(
                    parse_sync_transaction(doc, &target, TxnOpts::default(), &mut ns, TEST_LEDGER),
                    &shown,
                    &format!("graph sync of {what}, opts"),
                );
            }
        }
    }

    /// A reasoning key is refused whatever its value: `"none"`, which asks for
    /// what a write does anyway, and values a query reads as no request at all
    /// (`null`) or as no mode (`["none"]`), as well as real modes. This
    /// matches the SPARQL pragma, refused on an update whatever its value.
    #[test]
    fn writes_refuse_reasoning_whatever_its_value() {
        for value in [
            json!("none"),
            json!("NONE"),
            json!(null),
            json!(["none"]),
            json!("rdfs"),
            json!(["rdfs", "owl2ql"]),
            json!("not-a-mode"),
            json!(true),
        ] {
            let top = derived_fact_update(json!({"reasoning": value.clone()}));
            assert_refused_as_reasoning(
                parse_doc(&top, TxnType::Update),
                "reasoning",
                &format!("update, top level, {value}"),
            );
            let in_opts = derived_fact_update(json!({"opts": {"reasoning": value.clone()}}));
            assert_refused_as_reasoning(
                parse_doc(&in_opts, TxnType::Update),
                "opts.reasoning",
                &format!("update, opts, {value}"),
            );
            let insert = json!({
                "@context": {"ex": "http://example.org/"},
                "opts": {"reasoning": value.clone()},
                "@id": "ex:a",
                "ex:p": 1
            });
            assert_refused_as_reasoning(
                parse_doc(&insert, TxnType::Insert),
                "opts.reasoning",
                &format!("insert, opts, {value}"),
            );
        }
    }

    /// An insert's top-level keys are its data: a node's `reasoning` property
    /// is a triple like any other, not a request for reasoning.
    #[test]
    fn an_insert_property_named_reasoning_is_data() {
        for txn_type in [TxnType::Insert, TxnType::Upsert] {
            let doc = json!({
                "@context": {"reasoning": "http://example.org/reasoning"},
                "@id": "http://example.org/a",
                "reasoning": "datalog"
            });
            let txn = parse_doc(&doc, txn_type).expect("a property named reasoning");
            assert_eq!(txn.insert_templates.len(), 1, "{txn_type:?}");
        }
    }

    /// L-B14/L-B16: every refusal this change introduces renders with a
    /// "Parse error: " or "JSON-LD error: " prefix, the classes clients map
    /// to a 400.
    #[test]
    fn new_refusals_render_as_parse_or_json_ld_errors() {
        let ctx = json!({"ex": "http://example.org/"});
        let cases: Vec<(&str, TxnType, Value)> = vec![
            (
                "invalid @graph value",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@graph": true, "ex:p": 1}),
            ),
            (
                "variable graph outside update templates",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@graph": "?g", "ex:p": 1}),
            ),
            (
                "relative graph name",
                TxnType::Insert,
                json!({"@id": "http://example.org/s", "@graph": "g1", "http://example.org/p": 1}),
            ),
            (
                "txn-meta keyword",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@graph": "txn-meta", "ex:p": 1}),
            ),
            (
                "blank named-graph name",
                TxnType::Insert,
                json!({"@id": "_:g", "@graph": [{"@id": "http://example.org/a", "http://example.org/p": 1}]}),
            ),
            (
                "graph object without @id below the top level",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "ex:p": {"@graph": [{"@id": "ex:a", "ex:q": 1}]}}),
            ),
            (
                "unknown keyword",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@foo": 1, "ex:p": 1}),
            ),
            (
                "node-level @language",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@language": "en", "ex:p": 1}),
            ),
            (
                "@nest with @id",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@nest": {"@id": "ex:o", "ex:p": 1}}),
            ),
            (
                "@reverse that is not a map",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:s", "@reverse": "ex:o"}),
            ),
            (
                "reserved annotation label",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "_:fluree_ann_0", "ex:p": 1}),
            ),
            (
                "variable update graph key",
                TxnType::Update,
                json!({"@context": ctx, "graph": "?g", "insert": {"@id": "ex:s", "ex:p": 1}}),
            ),
            (
                "graph-item name that is not a graph IRI",
                TxnType::Update,
                json!({"@context": ctx, "insert": [["graph", 7, {"@id": "ex:s", "ex:p": 1}]]}),
            ),
        ];
        for (what, txn_type, doc) in cases {
            let msg = parse_doc(&doc, txn_type)
                .map(|t| format!("accepted: {:?}", t.insert_templates))
                .unwrap_or_else(|e| e.to_string());
            assert!(
                msg.starts_with("Parse error: ") || msg.starts_with("JSON-LD error: "),
                "{what}: {msg}"
            );
        }
        let mut ns = test_registry();
        let msg = parse_graph_insert(
            &json!({"@context": ctx, "@id": "ex:s", "@graph": "ex:other", "ex:p": 1}),
            &GraphSel::Graph(G.to_string()),
            TxnOpts::default(),
            &mut ns,
            TEST_LEDGER,
        )
        .unwrap_err()
        .to_string();
        assert!(
            msg.starts_with("Parse error: "),
            "graph insert addressing a graph: {msg}"
        );
    }

    // ---------------------------------------------------------------------
    // Edge annotations follow the scope (B1c); one place writes the anchor.
    // ---------------------------------------------------------------------

    fn is_pred(t: &TripleTemplate, local: &str) -> bool {
        matches!(&t.predicate, TemplateTerm::Sid(s) if &*s.name == local)
    }

    /// The graphs of the edge `ex:worksFor`, of the `rdf:reifies` links
    /// naming it, and of the annotation's own `ex:role`, from one parsed
    /// document.
    fn annotation_graphs(
        txn: &Txn,
    ) -> (Vec<TemplateGraph>, Vec<TemplateGraph>, Vec<TemplateGraph>) {
        let graphs = |keep: &dyn Fn(&TripleTemplate) -> bool| -> Vec<TemplateGraph> {
            txn.insert_templates
                .iter()
                .filter(|t| keep(t))
                .map(|t| t.graph.clone())
                .collect()
        };
        let edge = graphs(&|t| is_pred(t, "worksFor"));
        let links = graphs(&|t| {
            matches!(
                (&t.predicate, &t.object),
                (TemplateTerm::Sid(p), TemplateTerm::TripleTerm(term))
                    if fluree_db_core::is_rdf_reifies(p)
                        && matches!(&term.p, TemplateTerm::Sid(tp) if &*tp.name == "worksFor")
            )
        });
        let role = graphs(&|t| is_pred(t, "role"));
        (edge, links, role)
    }

    fn annotated_edge() -> Value {
        json!({"@id": "ex:acme", "@annotation": {"ex:role": "Engineer"}})
    }

    /// A1, A2, A3, a node selector, and named-graph content: the edge, its
    /// annotation's `rdf:reifies` link, and the annotation's own statements
    /// all land in the same graph. A1 used to be refused; A2 and A3 wrote the
    /// annotation to the default graph.
    #[test]
    fn annotation_link_lands_in_the_edge_graph() {
        let ctx = json!({"ex": "http://example.org/"});
        let cases: Vec<(&str, TxnType, Value)> = vec![
            (
                "node selector",
                TxnType::Insert,
                json!({"@context": ctx, "@graph": [{"@id": "ex:alice", "@graph": "ex:g", "ex:worksFor": annotated_edge()}]}),
            ),
            (
                "A1: update graph key",
                TxnType::Update,
                json!({"@context": ctx, "graph": "ex:g", "insert": {"@id": "ex:alice", "ex:worksFor": annotated_edge()}}),
            ),
            (
                "A2: graph item",
                TxnType::Update,
                json!({"@context": ctx, "insert": [["graph", "ex:g", {"@id": "ex:alice", "ex:worksFor": annotated_edge()}]]}),
            ),
            (
                "A3: array selector",
                TxnType::Insert,
                json!({"@context": ctx, "@graph": [{"@id": "ex:alice", "@graph": ["ex:g"], "ex:worksFor": annotated_edge()}]}),
            ),
            (
                "named-graph content",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:g", "@graph": [{"@id": "ex:alice", "ex:worksFor": annotated_edge()}]}),
            ),
            (
                "P8a: nested node under a selector",
                TxnType::Insert,
                json!({"@context": ctx, "@graph": [{
                    "@id": "ex:carol", "@graph": "ex:g",
                    "ex:knows": {"@id": "ex:alice", "ex:worksFor": annotated_edge()}
                }]}),
            ),
        ];
        for (what, txn_type, doc) in cases {
            let txn = parse_doc(&doc, txn_type).unwrap_or_else(|e| panic!("{what}: {e}"));
            let (edge, links, role) = annotation_graphs(&txn);
            assert_eq!(edge, [in_graph(G)], "{what}: the edge");
            assert_eq!(links, [in_graph(G)], "{what}: exactly one link, beside it");
            assert_eq!(role, [in_graph(G)], "{what}: the annotation");
        }
    }

    /// At an insert document's root a bare `graph` key is the transaction's
    /// routing key, which the parser strips, not a graph selector: the
    /// annotation lowering must not scope the edge's annotation by it either,
    /// or the annotation would land in a graph its edge is not in.
    #[test]
    fn root_graph_routing_key_does_not_scope_annotations() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "graph": G,
            "@id": "ex:alice",
            "ex:worksFor": annotated_edge()
        });
        let txn = parse_doc(&doc, TxnType::Insert).expect("parse");
        let (edge, links, role) = annotation_graphs(&txn);
        assert_eq!(edge, [TemplateGraph::Default], "the edge");
        assert_eq!(links, [TemplateGraph::Default], "the link");
        assert_eq!(role, [TemplateGraph::Default], "the annotation");
    }

    /// A default-graph edge's annotation is in the default graph.
    #[test]
    fn default_graph_annotation_stays_in_the_default_graph() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:alice",
            "ex:worksFor": annotated_edge()
        });
        let (edge, links, role) = annotation_graphs(&parse_doc(&doc, TxnType::Insert).unwrap());
        assert_eq!(edge, [TemplateGraph::Default]);
        assert_eq!(links, [TemplateGraph::Default]);
        assert_eq!(role, [TemplateGraph::Default]);
    }

    /// W8: an annotation on a named graph's own property stays with the
    /// property in the enclosing graph; the sibling is not appended into the
    /// named graph's content.
    #[test]
    fn annotation_on_a_named_graph_node_property_stays_in_the_enclosing_graph() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:NG",
            "ex:worksFor": annotated_edge(),
            "@graph": [{"@id": "ex:a", "ex:p": 1}]
        });
        let (edge, links, role) = annotation_graphs(&parse_doc(&doc, TxnType::Insert).unwrap());
        assert_eq!(edge, [TemplateGraph::Default]);
        assert_eq!(links, [TemplateGraph::Default]);
        assert_eq!(role, [TemplateGraph::Default]);
    }

    /// Graph insert: the annotation and its link land in the request graph.
    #[test]
    fn graph_insert_puts_annotation_links_in_the_request_graph() {
        let mut ns = test_registry();
        let doc = json!({"@context": {"ex": "http://example.org/"}, "@id": "ex:alice", "ex:worksFor": annotated_edge()});
        let txn = parse_graph_insert(
            &doc,
            &GraphSel::Graph(G.to_string()),
            TxnOpts::default(),
            &mut ns,
            TEST_LEDGER,
        )
        .unwrap();
        let (edge, links, role) = annotation_graphs(&txn);
        assert_eq!(edge, [in_graph(G)]);
        assert_eq!(links, [in_graph(G)]);
        assert_eq!(role, [in_graph(G)]);
    }

    /// An edge annotation under a variable graph is refused while parsing,
    /// with a message that says so; flake generation used to fail on the
    /// reifier's `f:reifiesGraph ?g` anchor instead.
    #[test]
    fn annotations_under_a_variable_graph_are_refused() {
        let annotated = json!({"@id": "ex:o", "@annotation": {"ex:note": "x"}});
        for insert in [
            json!([["graph", "?g", {"@id": "?s", "ex:q": annotated}]]),
            json!({"@id": "?s", "@graph": "?g", "ex:q": annotated}),
        ] {
            let doc = json!({
                "@context": {"ex": "http://example.org/"},
                "where": [["graph", "?g", {"@id": "?s", "ex:p": "?o"}]],
                "insert": insert
            });
            let err = parse_doc(&doc, TxnType::Update).unwrap_err().to_string();
            assert!(
                err.starts_with("Parse error: ") && err.contains("variable graph"),
                "{doc}: {err}"
            );
        }
    }

    /// Annotation bundles land beside their edges by construction: the
    /// lowering includes each annotation node in its edge's subject node
    /// (`@included`), so the parser writes both in one scope. For every
    /// document shape that scopes an edge (a node selector, a named-graph
    /// object, an envelope, a `["graph", …]` item, an update's `graph` key,
    /// a nested node with its own selector, a reverse term), every
    /// `rdf:reifies` link names an edge asserted in the link's own graph.
    #[test]
    fn annotation_links_land_beside_their_edges() {
        use rustc_hash::FxHashSet;
        let ctx = json!({"ex": "http://example.org/", "childOf": {"@reverse": "ex:child"}});
        let ann = json!({"ex:since": 2020});
        let edge = |extra: Value| {
            let mut node = json!({"@id": "ex:a", "ex:knows": {"@id": "ex:b", "@annotation": ann}});
            if let (Value::Object(node), Value::Object(extra)) = (&mut node, extra) {
                node.extend(extra);
            }
            node
        };
        let docs: Vec<(&str, TxnType, Value)> = vec![
            (
                "default graph",
                TxnType::Insert,
                json!({"@context": ctx, "@graph": [edge(json!({}))]}),
            ),
            (
                "node selector",
                TxnType::Insert,
                json!({"@context": ctx, "@graph": [edge(json!({"@graph": "ex:g"}))]}),
            ),
            ("single node with selector", TxnType::Insert, {
                let mut d = edge(json!({"@graph": "ex:g"}));
                d["@context"] = ctx.clone();
                d
            }),
            (
                "named-graph object",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:g", "@graph": [edge(json!({}))]}),
            ),
            (
                "nested subject with its own selector",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:top", "ex:has": edge(json!({"@graph": "ex:g2"}))}),
            ),
            (
                "object with its own selector",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:a",
                    "ex:knows": {"@id": "ex:b", "@graph": "ex:g2", "@annotation": ann}}),
            ),
            (
                "update graph key",
                TxnType::Update,
                json!({"@context": ctx, "graph": "ex:g", "insert": edge(json!({}))}),
            ),
            (
                "update graph item",
                TxnType::Update,
                json!({"@context": ctx, "insert": [["graph", "ex:g", edge(json!({}))]]}),
            ),
            (
                "reverse term",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:kid", "@graph": "ex:g",
                    "childOf": {"@id": "ex:mom", "@annotation": ann}}),
            ),
            (
                "reverse keyword",
                TxnType::Insert,
                json!({"@context": ctx, "@id": "ex:kid", "@graph": "ex:g",
                    "@reverse": {"ex:child": {"@id": "ex:mom", "@annotation": ann}}}),
            ),
        ];
        for (what, txn_type, doc) in docs {
            let txn = parse_doc(&doc, txn_type).unwrap_or_else(|e| panic!("{what}: {e}"));
            let templates = &txn.insert_templates;
            // Terms and graphs by their debug form: test-only keys.
            let key = |v: &dyn std::fmt::Debug| format!("{v:?}");
            let mut links: Vec<(String, String, String)> = Vec::new();
            let mut edges: FxHashSet<(String, String, String)> = FxHashSet::default();
            for t in templates {
                let g = key(&t.graph);
                match (&t.predicate, &t.object) {
                    (TemplateTerm::Sid(p), TemplateTerm::TripleTerm(term))
                        if fluree_db_core::is_rdf_reifies(p) =>
                    {
                        links.push((key(&term.s), key(&term.p), g));
                    }
                    (p, _) => {
                        edges.insert((key(&t.subject), key(p), g));
                    }
                }
            }
            assert!(!links.is_empty(), "{what}: a link was written");
            for (s, p, graph) in &links {
                assert!(
                    edges.contains(&(s.clone(), p.clone(), graph.clone())),
                    "{what}: the link in {graph} names {s} {p}, not asserted there"
                );
            }
        }
    }

    /// A lone `@base` resolves references only, for the parser's checks and
    /// the parser alike: a key under it is a plain name, whatever the base.
    #[test]
    fn a_lone_base_leaves_keys_plain_names() {
        let f = fluree_vocab::fluree::DB;
        let p = fluree_vocab::db::REIFIES_SUBJECT;
        let edge = |key: &str| json!({"@id": "http://example.org/alice", key: {"@id": "http://example.org/bob"}});
        let based = |base: &str, key: &str| {
            let mut doc = edge(key);
            doc["@context"] = json!({"@base": base});
            doc
        };
        let cases = [
            (TxnType::Insert, based(f, p)),
            (TxnType::Upsert, based(f, p)),
            (
                TxnType::Insert,
                json!({"@context": {"@base": f}, "@graph": [edge(p)]}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"@base": f}, "insert": edge(p)}),
            ),
        ];
        for (txn_type, doc) in cases {
            let mut ns = test_registry();
            let txn = parse_transaction(&doc, txn_type, TxnOpts::default(), &mut ns, TEST_LEDGER)
                .unwrap_or_else(|e| panic!("{doc}: {e}"));
            let plain = ns.sid_for_iri(p);
            assert!(
                txn.insert_templates
                    .iter()
                    .all(|t| matches!(&t.predicate, TemplateTerm::Sid(s) if *s == plain)),
                "{doc}: {:?}",
                txn.insert_templates
            );
        }

        let doc = based("http://example.org/", "knows");
        let mut ns = test_registry();
        let txn = parse_transaction(
            &doc,
            TxnType::Insert,
            TxnOpts::default(),
            &mut ns,
            TEST_LEDGER,
        )
        .unwrap();
        let plain = ns.sid_for_iri("knows");
        assert!(matches!(
            txn.insert_templates.as_slice(),
            [t] if matches!(&t.predicate, TemplateTerm::Sid(s) if *s == plain)
        ));
    }

    /// Only `@context` is a context. A `context` key is data, so a prefix it
    /// defines resolves nothing.
    #[test]
    fn a_context_key_is_not_a_context() {
        let doc = json!({
            "context": {"ex": "http://example.org/"},
            "@id": "http://example.org/alice",
            "ex:knows": {"@id": "http://example.org/bob"}
        });
        let err = parse_doc(&doc, TxnType::Insert).expect_err("`ex` is undefined");
        assert!(err.to_string().contains("'ex:knows'"), "{err}");

        let doc = json!({"@id": "http://example.org/n1", "context": "meeting notes"});
        let txn = parse_doc(&doc, TxnType::Insert).expect("a plain property");
        assert!(
            matches!(
                txn.insert_templates.as_slice(),
                [t] if matches!(&t.predicate, TemplateTerm::Sid(p) if &*p.name == "context")
            ),
            "{:?}",
            txn.insert_templates
        );
    }

    /// The parser's checks read the IRIs the expander resolves, scoped
    /// contexts included, in every clause a transaction writes or reads.
    #[test]
    fn checks_read_terms_from_scoped_contexts() {
        let p = format!(
            "{}{}",
            fluree_vocab::fluree::DB,
            fluree_vocab::db::REIFIES_SUBJECT
        );
        let ex = "http://example.org/";
        let scoped = |iri: &str| json!({"x": {"@id": iri}});
        let property_scoped = |iri: &str| {
            json!({"@context": {"ex": ex, "q": {"@id": "ex:q", "@context": scoped(iri)}},
                   "@id": "ex:a", "q": {"@id": "ex:b", "x": {"@id": "ex:c"}}})
        };
        let type_scoped = |iri: &str| {
            json!({"@context": {"ex": ex, "T": {"@id": "ex:T", "@context": scoped(iri)}},
                   "@id": "ex:a", "@type": "T", "x": {"@id": "ex:c"}})
        };
        let cases = [
            (TxnType::Insert, property_scoped(&p)),
            (TxnType::Upsert, type_scoped(&p)),
            (
                TxnType::Insert,
                json!({"@context": {"ex": ex, "x": {"@id": p}}, "@id": "ex:a",
                       "ex:age": {"@value": 5, "@edge": {"x": {"@id": "ex:c"}}}}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"ex": ex, "T": {"@id": "ex:T", "@context": scoped(&p)}},
                       "insert": {"@id": "ex:a", "@type": "T", "x": {"@id": "ex:c"}}}),
            ),
            (
                TxnType::Update,
                json!({"@context": {"ex": ex, "x": {"@id": p}},
                       "where": {"@id": "?s", "x": "?o"},
                       "delete": {"@id": "?s", "ex:p": "?o"}}),
            ),
        ];
        for (txn_type, doc) in cases {
            let msg = match parse_doc(&doc, txn_type) {
                Ok(_) => panic!("{doc}: accepted"),
                Err(e) => e.to_string(),
            };
            assert!(
                msg.contains(fluree_vocab::db::REIFIES_SUBJECT),
                "{doc}: {msg}"
            );
        }

        // A scoped term naming an ordinary IRI is written.
        for doc in [
            property_scoped("http://example.org/x"),
            type_scoped("http://example.org/x"),
        ] {
            parse_doc(&doc, TxnType::Insert).unwrap_or_else(|e| panic!("{doc}: {e}"));
        }
    }

    /// An annotation's link names the predicate the edge is written under: a
    /// bare key resolves against `@vocab` for the link as for the edge, and
    /// under a lone `@base` is a plain name in both.
    #[test]
    fn an_annotation_links_the_predicate_its_edge_is_written_under() {
        let alice = "http://example.org/alice";
        let acme = json!({"@id": "http://example.org/acme", "@annotation": {"http://example.org/role": "E"}});
        let link_p = |txn: &Txn, deletes: bool| {
            let templates = if deletes {
                &txn.delete_templates
            } else {
                &txn.insert_templates
            };
            templates
                .iter()
                .find_map(|t| match &t.object {
                    TemplateTerm::TripleTerm(term) => match &term.p {
                        TemplateTerm::Sid(p) => Some(p.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .expect("a link")
        };
        for (ctx, iri) in [
            (
                json!({"@vocab": "http://v.example/"}),
                "http://v.example/worksFor",
            ),
            (json!({"@base": "http://example.org/doc"}), "worksFor"),
        ] {
            let mut ns = test_registry();
            let expected = ns.sid_for_iri(iri);

            let insert = json!({"@context": ctx, "@id": alice, "worksFor": acme});
            let txn = parse_transaction(
                &insert,
                TxnType::Insert,
                TxnOpts::default(),
                &mut ns,
                TEST_LEDGER,
            )
            .unwrap();
            assert_eq!(link_p(&txn, false), expected, "{insert}");
            assert!(
                txn.insert_templates
                    .iter()
                    .any(|t| matches!(&t.predicate, TemplateTerm::Sid(p) if *p == expected)),
                "{insert}"
            );

            let reifies = json!({"@context": ctx, "@id": "http://example.org/r",
                                 "@reifies": {"@id": alice, "worksFor": {"@id": "http://example.org/acme"}}});
            let txn = parse_transaction(
                &reifies,
                TxnType::Insert,
                TxnOpts::default(),
                &mut ns,
                TEST_LEDGER,
            )
            .unwrap();
            assert_eq!(link_p(&txn, false), expected, "{reifies}");

            let delete = json!({"@context": ctx, "delete": {"@id": alice, "worksFor": acme}});
            let txn = parse_transaction(
                &delete,
                TxnType::Update,
                TxnOpts::default(),
                &mut ns,
                TEST_LEDGER,
            )
            .unwrap();
            assert_eq!(link_p(&txn, true), expected, "{delete}");
        }
    }

    /// An insert's keys are data, whatever they are named: one keyed
    /// `insert`, `delete` and `upsert` is a node, not an update's clauses,
    /// and the checks read it as one. An update keeps its own reading: a
    /// context term named like a dataset key is not refused there.
    #[test]
    fn checks_read_the_transaction_as_its_type_says() {
        let term = |name: &str| format!("{}{name}", fluree_vocab::fluree::DB);
        let annotated = json!({"@id": "http://example.org/s", "http://example.org/p": {
            "@id": "http://example.org/o", "@annotation": {"http://example.org/label": "a"}}});
        let insert = json!({
            "@context": {
                "insert": term(fluree_vocab::db::REIFIES_SUBJECT),
                "delete": term(fluree_vocab::db::REIFIES_PREDICATE),
                "upsert": term(fluree_vocab::db::REIFIES_OBJECT)
            },
            "insert": annotated,
            "delete": {"@id": "http://example.org/q"},
            "upsert": {"@id": "http://example.org/o"}
        });
        let err =
            parse_doc(&insert, TxnType::Insert).expect_err("keys that name reserved predicates");
        assert!(err.to_string().contains(fluree_vocab::fluree::DB), "{err}");

        let update = json!({
            "@context": {"from": "http://example.org/from"},
            "from": "http://example.org/g",
            "insert": annotated
        });
        parse_doc(&update, TxnType::Update).expect("an annotated update with a dataset key");
    }

    /// An update reads a `@type` in `where` as it writes one in `insert`:
    /// against `@vocab`, else against `@base`. With no `@vocab` (here set to
    /// `null`, or a context array, which the lone-`@base` rule does not
    /// read), both resolve against the base.
    #[test]
    fn where_and_insert_resolve_a_type_alike() {
        use fluree_db_query::parse::{UnresolvedPattern, UnresolvedTerm};
        for ctx in [
            json!({"@base": "http://example.org/doc", "@vocab": null}),
            json!([{"@base": "http://example.org/doc"}]),
        ] {
            let doc = json!({
                "@context": ctx,
                "where": {"@id": "?s", "@type": "#Person"},
                "insert": {"@id": "?s", "@type": "#Person"}
            });
            let mut ns = test_registry();
            let txn = parse_transaction(
                &doc,
                TxnType::Update,
                TxnOpts::default(),
                &mut ns,
                TEST_LEDGER,
            )
            .unwrap();
            let read = txn
                .where_patterns
                .iter()
                .find_map(|p| match p {
                    UnresolvedPattern::Triple(t) => match &t.o {
                        UnresolvedTerm::Iri(iri) => Some(iri.to_string()),
                        _ => None,
                    },
                    _ => None,
                })
                .expect("a type pattern");
            let written = txn
                .insert_templates
                .iter()
                .find_map(|t| match &t.object {
                    TemplateTerm::Sid(s) => Some(format!(
                        "{}{}",
                        ns.get_prefix(s.namespace_code).unwrap_or(""),
                        s.name
                    )),
                    _ => None,
                })
                .expect("a type");
            assert_eq!(read, "http://example.org/doc#Person", "{doc}");
            assert_eq!(written, read, "{doc}");
        }
    }

    /// A key a scoped context defines names the edge's predicate in its
    /// annotation's link as it does in the edge: the link takes the IRI the
    /// expander resolved the key to, by a property-scoped context or by the
    /// subject's type-scoped one (which the nodes the subject holds, the
    /// annotation among them, do not see), in an insert and in a delete.
    #[test]
    fn an_annotation_links_a_scoped_term_as_its_edge_names_it() {
        let annotated = |ann: Value| json!({"@id": "http://example.org/o", "@annotation": ann});
        let label = json!({"http://example.org/label": "a"});
        let property_scoped = json!({
            "@context": {
                "@vocab": "http://outer.example/",
                "child": {"@id": "http://example.org/child", "@context": {"p": "http://inner.example/p"}}
            },
            "@id": "http://example.org/parent",
            "child": {"@id": "http://example.org/s", "p": annotated(label.clone())}
        });
        let type_scoped = |ann: Value| {
            json!({
                "@id": "http://example.org/s",
                "@type": "Emp",
                "p": annotated(ann)
            })
        };
        let context = json!({
            "@vocab": "http://outer.example/",
            "Emp": {"@id": "http://example.org/Emp", "@context": {"p": "http://inner.example/p"}}
        });
        let mut type_scoped_insert = type_scoped(label);
        type_scoped_insert["@context"] = context.clone();
        let type_scoped_delete = json!({
            "@context": context,
            "delete": type_scoped(json!({"@id": "http://example.org/ann"}))
        });
        for (doc, txn_type) in [
            (property_scoped, TxnType::Insert),
            (type_scoped_insert, TxnType::Insert),
            (type_scoped_delete, TxnType::Update),
        ] {
            let mut ns = test_registry();
            let txn = parse_transaction(&doc, txn_type, TxnOpts::default(), &mut ns, TEST_LEDGER)
                .unwrap_or_else(|e| panic!("{doc}: {e}"));
            let expected = ns.sid_for_iri("http://inner.example/p");
            let templates = match txn_type {
                TxnType::Update => &txn.delete_templates,
                _ => &txn.insert_templates,
            };
            let link = templates
                .iter()
                .find_map(|t| match &t.object {
                    TemplateTerm::TripleTerm(term) => match &term.p {
                        TemplateTerm::Sid(p) => Some(p.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .unwrap_or_else(|| panic!("a link: {doc}"));
            assert_eq!(link, expected, "{doc}");
            if txn_type == TxnType::Insert {
                assert!(
                    templates
                        .iter()
                        .any(|t| matches!(&t.predicate, TemplateTerm::Sid(p) if *p == expected)),
                    "{doc}"
                );
            }
        }
    }
    /// In an update's templates a value that starts with `?` is a variable
    /// only when the `where` or `values` mentions it, in any form (a bind
    /// expression, the `where` a retraction by selector adds); otherwise it
    /// is the string. A node, property, type or graph is an IRI, which cannot
    /// start with `?`, so one nothing mentions is refused.
    #[test]
    fn an_update_reads_a_value_as_a_variable_only_where_something_binds_it() {
        let ctx = json!({"ex": "http://example.org/"});
        let where_ = json!({"@id": "?s", "ex:p": "?o"});
        let parse = |doc: &Value| {
            let mut ns = test_registry();
            parse_transaction(
                doc,
                TxnType::Update,
                TxnOpts::default(),
                &mut ns,
                TEST_LEDGER,
            )
            .map(|txn| (txn, ns))
            .map_err(|e| e.to_string())
        };
        // The object the insert writes under `ex:q`.
        let written = |doc: Value| {
            let (txn, mut ns) = parse(&doc).unwrap_or_else(|e| panic!("{doc}: {e}"));
            let q = ns.sid_for_iri("http://example.org/q");
            let object = txn
                .insert_templates
                .iter()
                .find(|t| matches!(&t.predicate, TemplateTerm::Sid(p) if *p == q))
                .map(|t| t.object.clone())
                .unwrap_or_else(|| panic!("ex:q in {doc}"));
            (doc, object)
        };
        for doc in [
            json!({"@context": ctx, "where": where_, "insert": {"@id": "ex:c", "ex:q": "?hello"}}),
            json!({"@context": ctx, "where": where_, "insert": {"@id": "ex:c", "ex:q": {"@value": "?hello"}}}),
            json!({"@context": ctx, "insert": {"@id": "ex:c", "ex:q": "?hello"}}),
        ] {
            let (doc, object) = written(doc);
            assert!(
                matches!(&object, TemplateTerm::Value(FlakeValue::String(v)) if v == "?hello"),
                "{doc}: {object:?}"
            );
        }
        for doc in [
            json!({"@context": ctx, "where": where_, "insert": {"@id": "?s", "ex:q": "?o"}}),
            json!({"@context": ctx, "where": [where_, ["bind", "?label", "(str ?o)"]],
                   "insert": {"@id": "?s", "ex:q": "?label"}}),
            json!({"@context": ctx, "values": ["?v", ["a", "b"]],
                   "insert": {"@id": "ex:c", "ex:q": "?v"}}),
            json!({"@context": ctx,
                   "delete": {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob", "@annotation": {"ex:role": "?r"}}},
                   "insert": {"@id": "ex:alice", "ex:q": "?r"}}),
        ] {
            let (doc, object) = written(doc);
            assert!(matches!(object, TemplateTerm::Var(_)), "{doc}: {object:?}");
        }
        parse(&json!({"@context": ctx, "where": [["graph", "?g", where_]],
                      "insert": [["graph", "?g", {"@id": "?s", "ex:q": "?o"}]]}))
        .unwrap();

        for (doc, refusal) in [
            (
                json!({"@context": ctx, "where": where_, "delete": {"@id": "?x", "ex:p": "v"}}),
                "?x in the update's delete",
            ),
            (
                json!({"@context": ctx, "insert": {"@id": "?s", "ex:p": "v"}}),
                "?s in the update's insert",
            ),
            (
                json!({"@context": ctx, "where": where_, "insert": {"@id": "ex:c", "ex:r": {"@id": "?other"}}}),
                "?other in the update's insert",
            ),
        ] {
            let err = parse(&doc).map(|_| ()).expect_err(&doc.to_string());
            assert!(err.contains(refusal), "{doc}: {err}");
        }
    }
}
