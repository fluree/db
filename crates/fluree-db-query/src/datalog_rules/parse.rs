//! Rule parsing: JSON-LD `{where, insert}` rules and SPARQL `CONSTRUCT … WHERE`
//! rules, from stored `f:rule` values or the query-time `rules` array.
//!
//! The body goes through the same parser and lowering as a query's `WHERE`
//! clause; the heads are parsed here. See docs/design/rules-engine.md.

use super::{rule_iri, validate, DatalogRule, HeadTerm, RuleBody, RuleFootprint, RuleHead};
use crate::error::{QueryError, Result};
use crate::ir::reasoning::ReasoningConfig;
use crate::ir::{Query, QueryOutput, Ref, Term, TriplePattern};
use crate::lang_support::SparqlRuleParts;
use crate::parse::ast::UnresolvedQuery;
use crate::parse::policy::resolve_parse_policy;
use crate::parse::{
    extract_path_aliases, lower_query, parse_where_with_counters, IriEncoder, JsonLdParseCtx,
    SelectMode,
};
use crate::var_registry::VarRegistry;
use fluree_db_core::edge::id_datatype_sid;
use fluree_db_core::value::FlakeValue;
use fluree_db_core::{DatatypeConstraint, LedgerSnapshot, Sid};
use fluree_graph_json_ld::context::Direction;
use fluree_graph_json_ld::{parse_context, TypeValue};
use fluree_vocab::namespaces::{RDF, XSD};
use fluree_vocab::{rdf_names, xsd_names};
use serde_json::Value as JsonValue;
use std::sync::Arc;

fn invalid(rule: &str, what: impl std::fmt::Display) -> QueryError {
    QueryError::InvalidQuery(format!("datalog rule {rule}: {what}"))
}

/// Recognize a SPARQL typed-value object
/// `{"@type": "f:sparql", "@value": "CONSTRUCT ..."}` (compact or full
/// `https://ns.flur.ee/db#sparql` type IRI). Returns the SPARQL source.
fn as_sparql_typed_value(json: &JsonValue) -> Option<&str> {
    let obj = json.as_object()?;
    let type_str = obj.get("@type")?.as_str()?;
    if type_str != "f:sparql" && type_str != fluree_vocab::fluree::SPARQL {
        return None;
    }
    obj.get("@value")?.as_str()
}

/// Parse one entry of a query's `rules` array.
///
/// Accepted shapes:
/// 1. A rule body: `{"@context": …, "where": …, "insert": …}`
/// 2. A stored-rule document: `{"@id": "…", "f:rule": {"@value": {…}}}`
///    (the `f:rule` value may also be the SPARQL typed value below)
/// 3. A SPARQL typed value: `{"@type": "f:sparql", "@value": "CONSTRUCT …"}`
pub fn parse_query_time_rule(
    json: &JsonValue,
    snapshot: &LedgerSnapshot,
    index: usize,
) -> Result<DatalogRule> {
    let f_rule = json
        .get("f:rule")
        .or_else(|| json.get(fluree_vocab::fluree::RULE));
    // The rule's `@id` names it; an unnamed rule gets its position.
    let rule_id = match json.get("@id").and_then(|v| v.as_str()) {
        Some(id) => Sid::new(0, query_time_rule_iri(id, json, f_rule)),
        None => Sid::new(0, format!("_:query_rule_{index}")),
    };

    if let Some(f_rule) = f_rule {
        if let Some(source) = as_sparql_typed_value(f_rule) {
            return parse_sparql_rule(&rule_id, source, snapshot, RuleOrigin::QueryTime);
        }
        let rule_value = f_rule.get("@value").unwrap_or(f_rule);
        return parse_jsonld_rule(
            &rule_id,
            rule_value,
            snapshot,
            &rule_value.to_string(),
            RuleOrigin::QueryTime,
        );
    }

    if let Some(source) = as_sparql_typed_value(json) {
        return parse_sparql_rule(&rule_id, source, snapshot, RuleOrigin::QueryTime);
    }
    parse_jsonld_rule(
        &rule_id,
        json,
        snapshot,
        &json.to_string(),
        RuleOrigin::QueryTime,
    )
}

/// The IRI a query-time rule's `@id` names: expanded against the rule's
/// `@context` (the one beside the `@id`, or, for a stored-rule document that
/// has none, the rule value's own). A stored rule is named by its subject's
/// full IRI, and one IRI names one rule, so a compact `@id` has to be expanded
/// to be found the same as the stored rule it names. An `@id` the context
/// does not expand, or one beside a context that does not parse (which the
/// rule is refused for where its body is parsed), stands as written.
fn query_time_rule_iri(id: &str, json: &JsonValue, f_rule: Option<&JsonValue>) -> String {
    let context_of = |value: &JsonValue| {
        value
            .get("@context")
            .or_else(|| value.get("context"))
            .cloned()
    };
    context_of(json)
        .or_else(|| context_of(f_rule?.get("@value")?))
        .and_then(|context| parse_context(&context).ok())
        .map_or_else(
            || id.to_string(),
            |context| fluree_graph_json_ld::expand_iri_with_vocab(id, &context, false),
        )
}

/// Where a rule came from, which decides how strictly ledger-state-dependent
/// checks are applied.
///
/// A stored rule is re-validated on every reasoning query, long after it was
/// written, against a ledger whose namespaces change. A check that consults
/// that state can therefore flip a stored rule between valid and invalid
/// without the rule's text changing — and one invalid stored rule fails every
/// datalog query on the ledger. A query-time rule has none of that: the author
/// is present, the feedback is immediate, and nothing persists.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum RuleOrigin {
    /// An `f:rule` value read back from the ledger.
    Stored,
    /// Supplied inline with the query.
    QueryTime,
}

/// Parse a JSON-LD rule `{ "@context", "where", "insert" }`.
pub(super) fn parse_jsonld_rule(
    rule_id: &Sid,
    json: &JsonValue,
    snapshot: &LedgerSnapshot,
    source: &str,
    origin: RuleOrigin,
) -> Result<DatalogRule> {
    let label = rule_iri(snapshot, rule_id);
    let obj = json.as_object().ok_or_else(|| {
        invalid(
            &label,
            "a rule must be a JSON object with `where` and `insert` clauses",
        )
    })?;

    let context_val = obj
        .get("@context")
        .or_else(|| obj.get("context"))
        .cloned()
        .unwrap_or(JsonValue::Null);
    fluree_graph_json_ld::note_lone_base(&context_val);
    let context = parse_context(&context_val)
        .map_err(|e| invalid(&label, format!("invalid @context: {e}")))?;
    let policy = resolve_parse_policy(None, obj);
    let path_aliases = extract_path_aliases(&context_val, &context, policy)
        .map_err(|e| invalid(&label, format!("invalid @context: {e}")))?;
    let ctx = JsonLdParseCtx::new(context.clone(), path_aliases, policy);

    let where_val = obj
        .get("where")
        .ok_or_else(|| invalid(&label, "missing `where` clause"))?;
    let insert_val = obj
        .get("insert")
        .ok_or_else(|| invalid(&label, "missing `insert` clause"))?;

    // The body is an ordinary WHERE clause.
    validate::reject_unknown_keyword_keys(where_val, &label)?;
    let mut unresolved = UnresolvedQuery::new(context);
    let (mut subject_counter, mut nested_counter) = (0u32, 0u32);
    parse_where_with_counters(
        where_val,
        &ctx,
        &mut unresolved,
        &mut subject_counter,
        &mut nested_counter,
        true,
    )
    .map_err(|e| invalid(&label, format!("invalid where clause: {e}")))?;
    validate::lint_unresolved_filters(&unresolved.patterns, &label)?;

    let mut vars = VarRegistry::new();
    let query = lower_query(unresolved, snapshot, &mut vars, SelectMode::Many)
        .map_err(|e| invalid(&label, format!("invalid where clause: {e}")))?;

    let heads = parse_heads(insert_val, &ctx, snapshot, &vars, &label)?;
    build_rule(
        rule_id.clone(),
        label,
        query,
        vars,
        heads,
        source,
        snapshot,
        origin,
    )
}

/// Parse a SPARQL `CONSTRUCT … WHERE …` rule. The CONSTRUCT template is the
/// head, the WHERE clause is the body.
pub(super) fn parse_sparql_rule(
    rule_id: &Sid,
    source: &str,
    snapshot: &LedgerSnapshot,
    origin: RuleOrigin,
) -> Result<DatalogRule> {
    let label = rule_iri(snapshot, rule_id);
    let support = crate::lang_support::sparql_support().ok_or_else(|| {
        QueryError::Internal(
            "SPARQL rule support is not registered in this process; \
             cannot parse f:sparql datalog rule"
                .to_string(),
        )
    })?;
    let SparqlRuleParts { mut query, vars } =
        (support.lower_rule)(source, snapshot).map_err(|e| invalid(&label, e))?;

    let template = match std::mem::replace(&mut query.output, QueryOutput::Ask) {
        QueryOutput::Construct(template) => template,
        _ => {
            return Err(invalid(
                &label,
                "SPARQL rules must be CONSTRUCT ... WHERE ... queries; the CONSTRUCT \
                 template is the rule head (insert) and the WHERE clause is the rule body",
            ))
        }
    };
    if !template.bnode_vars.is_empty() {
        return Err(invalid(
            &label,
            "the CONSTRUCT template contains blank nodes; a rule head cannot mint fresh \
             nodes (every round would mint new ones and the fixpoint would never end)",
        ));
    }
    if !template.term_templates().is_empty() {
        return Err(invalid(
            &label,
            "the CONSTRUCT template writes a triple term; a rule head cannot",
        ));
    }
    if template.patterns().is_empty() {
        return Err(invalid(
            &label,
            "the CONSTRUCT template has no triple patterns",
        ));
    }
    if !template.reifications().is_empty() {
        return Err(invalid(
            &label,
            "the CONSTRUCT template annotates an edge; a rule head derives plain triples \
             only, so it cannot mint an edge annotation",
        ));
    }
    let heads = template
        .patterns()
        .iter()
        .enumerate()
        .map(|(i, tp)| {
            let mut head = head_from_triple(tp, snapshot, &label)?;
            head.graph = match template.graph(i) {
                None => None,
                Some(Ref::Iri(iri)) => Some(named_head_graph(iri.to_string(), &label)?),
                Some(Ref::Sid(sid)) => {
                    let iri = snapshot
                        .decode_sid(sid)
                        .ok_or_else(|| invalid(&label, "cannot decode the template's graph IRI"))?;
                    Some(named_head_graph(iri, &label)?)
                }
                Some(Ref::Var(_)) => {
                    return Err(invalid(
                        &label,
                        "the CONSTRUCT template's GRAPH is a variable; a rule head derives \
                         into a fixed graph, so name it with a constant IRI",
                    ))
                }
            };
            Ok(head)
        })
        .collect::<Result<Vec<_>>>()?;

    build_rule(
        rule_id.clone(),
        label,
        query,
        vars,
        heads,
        source,
        snapshot,
        origin,
    )
}

/// Validate the parsed pieces and assemble the rule.
#[allow(clippy::too_many_arguments)]
fn build_rule(
    id: Sid,
    label: String,
    mut query: Query,
    vars: VarRegistry,
    heads: Vec<RuleHead>,
    source: &str,
    snapshot: &LedgerSnapshot,
    origin: RuleOrigin,
) -> Result<DatalogRule> {
    if heads.is_empty() {
        return Err(invalid(&label, "the insert clause derives no triples"));
    }
    if query.patterns.is_empty() && query.post_values.is_none() {
        return Err(invalid(&label, "the where clause has no patterns"));
    }
    validate::validate_body(&query, snapshot, &label, origin)?;
    let body_vars = validate::body_vars(&query);
    validate::check_range_restriction(&heads, &body_vars, &vars, &label)?;
    validate::check_negation_safety(&query.patterns, &vars, &label)?;
    validate::warn_iri_vs_literal(&query, &vars, &label);

    // The body projects every variable it binds; a rule has no modifiers of
    // its own and never triggers nested reasoning.
    query.output = QueryOutput::select_all(body_vars);
    query.reasoning = ReasoningConfig::default();
    query.limit = None;
    query.offset = None;
    query.ordering.clear();
    query.order_binds.clear();
    query.grouping = None;

    let footprint = RuleFootprint::of(&query, &heads, snapshot);
    Ok(DatalogRule {
        id,
        name: label,
        body: RuleBody { query, vars },
        heads,
        footprint,
        source: Arc::from(source),
    })
}

// ---------------------------------------------------------------------------
// JSON-LD heads
// ---------------------------------------------------------------------------

fn parse_heads(
    insert: &JsonValue,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    vars: &VarRegistry,
    label: &str,
) -> Result<Vec<RuleHead>> {
    let mut heads = Vec::new();
    match insert {
        JsonValue::Object(map) => parse_head_node(map, ctx, snapshot, vars, label, &mut heads)?,
        JsonValue::Array(items) => {
            for item in items {
                match item {
                    JsonValue::Object(map) => {
                        parse_head_node(map, ctx, snapshot, vars, label, &mut heads)?;
                    }
                    other => {
                        return Err(invalid(
                            label,
                            format!("insert clause entries must be objects, got {other}"),
                        ))
                    }
                }
            }
        }
        other => {
            return Err(invalid(
                label,
                format!("insert clause must be an object or an array of objects, got {other}"),
            ))
        }
    }
    Ok(heads)
}

/// Parse one insert node into `heads`. A node names the graph its triples
/// are derived into the way a transaction node does, with `"@graph": "<iri>"`;
/// a JSON-LD named graph object `{"@id": <iri>, "@graph": [nodes]}` puts its
/// nodes there. Nodes nested in object position inherit the graph.
fn parse_head_node(
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    vars: &VarRegistry,
    label: &str,
    heads: &mut Vec<RuleHead>,
) -> Result<()> {
    if let Some(JsonValue::Array(nodes)) = map.get("@graph") {
        let graph = match map.get("@id") {
            Some(id) => Some(head_graph(id, ctx, label)?),
            None => None,
        };
        for node in nodes {
            let first = heads.len();
            match node {
                JsonValue::Object(inner) => {
                    parse_head_node(inner, ctx, snapshot, vars, label, heads)?;
                }
                other => {
                    return Err(invalid(
                        label,
                        format!("insert @graph entries must be objects, got {other}"),
                    ))
                }
            }
            assign_graph(&mut heads[first..], graph.as_ref());
        }
        return Ok(());
    }
    let graph = match map.get("@graph") {
        Some(value) => Some(head_graph(value, ctx, label)?),
        None => None,
    };
    let first = heads.len();
    parse_head_triples(map, ctx, snapshot, vars, label, heads)?;
    assign_graph(&mut heads[first..], graph.as_ref());
    Ok(())
}

/// Give every head that names no graph of its own `graph`.
fn assign_graph(heads: &mut [RuleHead], graph: Option<&Arc<str>>) {
    if let Some(graph) = graph {
        for head in heads.iter_mut().filter(|h| h.graph.is_none()) {
            head.graph = Some(graph.clone());
        }
    }
}

/// A head's graph: a constant IRI, compact or absolute, or `{"@id": …}`.
fn head_graph(value: &JsonValue, ctx: &JsonLdParseCtx, label: &str) -> Result<Arc<str>> {
    let raw = match value {
        JsonValue::String(s) => s.as_str(),
        JsonValue::Object(map) => map.get("@id").and_then(JsonValue::as_str).ok_or_else(|| {
            invalid(
                label,
                format!("a head's @graph must name an IRI, got {value}"),
            )
        })?,
        other => {
            return Err(invalid(
                label,
                format!("a head's @graph must name an IRI, got {other}"),
            ))
        }
    };
    if raw.starts_with('?') {
        return Err(invalid(
            label,
            format!(
                "a rule head derives into a fixed graph; `{raw}` is a variable. Name the \
                 graph with a constant IRI"
            ),
        ));
    }
    let (iri, _) = ctx
        .expand_id(raw)
        .map_err(|e| invalid(label, format!("invalid graph IRI `{raw}`: {e}")))?;
    named_head_graph(iri, label)
}

/// A head graph IRI, refusing the name of the default graph: deriving into
/// the graph the rules run against means naming no graph.
fn named_head_graph(iri: String, label: &str) -> Result<Arc<str>> {
    if iri == fluree_db_core::graph_registry::DEFAULT_GRAPH_IRI {
        return Err(invalid(
            label,
            format!(
                "a rule head names the default graph <{iri}>; leave the graph out to derive \
                 into the graph the rules run against"
            ),
        ));
    }
    Ok(iri.into())
}

/// The triples of one insert node, its own `@graph` aside.
fn parse_head_triples(
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    vars: &VarRegistry,
    label: &str,
    heads: &mut Vec<RuleHead>,
) -> Result<()> {
    let id_val = map.get("@id").ok_or_else(|| {
        invalid(
            label,
            "every node in an insert pattern needs an @id (an anonymous node has no \
             subject to derive facts about)",
        )
    })?;
    let subject = head_ref_term(id_val, ctx, snapshot, vars, label, false)?;

    for (key, value) in map {
        match key.as_str() {
            "@id" | "@context" | "@graph" => continue,
            "@annotation" | "@edge" | "@reifies" => {
                return Err(invalid(
                    label,
                    format!(
                        "insert patterns cannot use `{key}` yet: a rule head derives plain \
                         triples only, so it cannot mint an edge annotation (reifier minting \
                         in rule heads is tracked as a follow-up in docs/design/rules-engine.md)"
                    ),
                ));
            }
            "@type" => {
                let predicate = HeadTerm::Sid(Sid::new(RDF, rdf_names::TYPE));
                for item in json_values(value) {
                    let object = head_ref_term(item, ctx, snapshot, vars, label, true)?;
                    heads.push(RuleHead {
                        subject: subject.clone(),
                        predicate: predicate.clone(),
                        object,
                        graph: None,
                    });
                }
            }
            k if k.starts_with('@') => {
                return Err(invalid(
                    label,
                    format!("unsupported keyword `{k}` in an insert pattern"),
                ));
            }
            k if k.starts_with('?') => {
                let predicate = HeadTerm::Var(head_var(k, vars, label)?);
                for item in json_values(value) {
                    let object = head_object_term(item, ctx, snapshot, vars, label, false, heads)?;
                    heads.push(RuleHead {
                        subject: subject.clone(),
                        predicate: predicate.clone(),
                        object,
                        graph: None,
                    });
                }
            }
            k => {
                let (iri, entry) = ctx
                    .expand_vocab(k)
                    .map_err(|e| invalid(label, format!("invalid predicate `{k}`: {e}")))?;
                let coerce_id = entry
                    .as_ref()
                    .and_then(|e| e.type_.as_ref())
                    .is_some_and(|t| matches!(t, TypeValue::Id));
                let predicate = HeadTerm::Sid(encode_iri(&iri, snapshot, label)?);
                for item in json_values(value) {
                    let object =
                        head_object_term(item, ctx, snapshot, vars, label, coerce_id, heads)?;
                    heads.push(RuleHead {
                        subject: subject.clone(),
                        predicate: predicate.clone(),
                        object,
                        graph: None,
                    });
                }
            }
        }
    }
    Ok(())
}

fn json_values(value: &JsonValue) -> Vec<&JsonValue> {
    match value {
        JsonValue::Array(items) => items.iter().collect(),
        other => vec![other],
    }
}

fn head_var(name: &str, vars: &VarRegistry, label: &str) -> Result<crate::var_registry::VarId> {
    vars.get(name).ok_or_else(|| {
        invalid(
            label,
            format!(
                "the insert pattern uses `{name}` which the where clause never binds; every \
                 variable used in `insert` must also appear in `where` (a where/insert typo \
                 is the usual cause)"
            ),
        )
    })
}

fn encode_iri(iri: &str, snapshot: &LedgerSnapshot, label: &str) -> Result<Sid> {
    IriEncoder::encode_iri(snapshot, iri)
        .ok_or_else(|| invalid(label, format!("cannot encode IRI <{iri}>")))
}

/// A subject / `@type` / reference position: a variable or an IRI.
fn head_ref_term(
    value: &JsonValue,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    vars: &VarRegistry,
    label: &str,
    vocab: bool,
) -> Result<HeadTerm> {
    match value {
        JsonValue::String(s) if s.starts_with('?') => Ok(HeadTerm::Var(head_var(s, vars, label)?)),
        JsonValue::String(s) => {
            let iri = if vocab {
                ctx.expand_vocab(s).map(|(iri, _)| iri)
            } else {
                ctx.expand_id(s).map(|(iri, _)| iri)
            }
            .map_err(|e| invalid(label, format!("invalid IRI `{s}`: {e}")))?;
            Ok(HeadTerm::Sid(encode_iri(&iri, snapshot, label)?))
        }
        JsonValue::Object(map) => match map.get("@id") {
            Some(id) => head_ref_term(id, ctx, snapshot, vars, label, false),
            None => Err(invalid(
                label,
                format!("expected a variable or an IRI reference, got {value}"),
            )),
        },
        other => Err(invalid(
            label,
            format!("expected a variable or an IRI, got {other}"),
        )),
    }
}

/// An object position: variable, reference, or literal (scalar or
/// `@value` object).
fn head_object_term(
    value: &JsonValue,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    vars: &VarRegistry,
    label: &str,
    coerce_id: bool,
    heads: &mut Vec<RuleHead>,
) -> Result<HeadTerm> {
    match value {
        JsonValue::String(s) if s.starts_with('?') => Ok(HeadTerm::Var(head_var(s, vars, label)?)),
        JsonValue::String(s) if coerce_id => {
            head_ref_term(value, ctx, snapshot, vars, label, false)
                .map_err(|_| invalid(label, format!("invalid IRI `{s}`")))
        }
        JsonValue::String(s) => Ok(literal(
            FlakeValue::String(s.clone()),
            Sid::new(XSD, xsd_names::STRING),
            None,
        )),
        JsonValue::Bool(b) => Ok(literal(
            FlakeValue::Boolean(*b),
            Sid::new(XSD, xsd_names::BOOLEAN),
            None,
        )),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(literal(
                    FlakeValue::Long(i),
                    Sid::new(XSD, xsd_names::INTEGER),
                    None,
                ))
            } else if let Some(f) = n.as_f64() {
                Ok(literal(
                    FlakeValue::Double(f),
                    Sid::new(XSD, xsd_names::DOUBLE),
                    None,
                ))
            } else {
                Err(invalid(label, format!("unsupported number {n}")))
            }
        }
        JsonValue::Object(map) => {
            let canonical = ctx
                .context
                .canonical_literal_aliases(map)
                .map_err(|err| invalid(label, err.to_string()))?;
            let map = canonical.as_ref().unwrap_or(map);
            if let Some(inner) = map.get("@value") {
                return head_value_object(inner, map, ctx, snapshot, label);
            }
            if map.contains_key("@id") {
                // A referenced node may carry its own properties: derive
                // those too (`{"@id": "?b", "ex:flag": true}`).
                if map.keys().any(|k| k != "@id") {
                    parse_head_node(map, ctx, snapshot, vars, label, heads)?;
                }
                return head_ref_term(value, ctx, snapshot, vars, label, false);
            }
            if map.contains_key("@annotation") || map.contains_key("@edge") {
                return Err(invalid(
                    label,
                    "insert patterns cannot use `@annotation` yet: a rule head derives plain \
                     triples only, so it cannot mint an edge annotation (reifier minting in \
                     rule heads is tracked as a follow-up in docs/design/rules-engine.md)",
                ));
            }
            Err(invalid(
                label,
                "every node in an insert pattern needs an @id (an anonymous node has no \
                 subject to derive facts about)",
            ))
        }
        other => Err(invalid(
            label,
            format!("unsupported value {other} in an insert pattern"),
        )),
    }
}

fn head_value_object(
    inner: &JsonValue,
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    snapshot: &LedgerSnapshot,
    label: &str,
) -> Result<HeadTerm> {
    // `@direction` joins the language tag, as a transaction stores it.
    let direction = map
        .get("@direction")
        .map(Direction::parse)
        .transpose()
        .map_err(|e| invalid(label, e.to_string()))?;
    if map.contains_key("@type") && direction.is_some_and(|d| d != Direction::Clear) {
        return Err(invalid(
            label,
            "a value object with @type cannot have a base direction",
        ));
    }
    if let Some(lang) = map.get("@language").and_then(|l| l.as_str()) {
        let JsonValue::String(s) = inner else {
            return Err(invalid(label, "a language-tagged @value must be a string"));
        };
        let lang = fluree_db_core::normalize_lang_tag(lang);
        let tag: Arc<str> = Arc::from(Direction::language_tag(&lang, direction).as_ref());
        let datatype = DatatypeConstraint::LangTag(tag.clone()).datatype().clone();
        return coerced_literal(
            FlakeValue::String(s.clone()),
            datatype,
            Some(tag),
            snapshot,
            label,
        );
    }
    let explicit_dt = match map.get("@type").and_then(|t| t.as_str()) {
        Some("@id") => {
            let JsonValue::String(s) = inner else {
                return Err(invalid(label, "an @id-typed @value must be a string"));
            };
            let (iri, _) = ctx
                .expand_id(s)
                .map_err(|e| invalid(label, format!("invalid IRI `{s}`: {e}")))?;
            return Ok(HeadTerm::Sid(encode_iri(&iri, snapshot, label)?));
        }
        Some(t) => {
            let (iri, _) = ctx
                .expand_vocab(t)
                .map_err(|e| invalid(label, format!("invalid datatype `{t}`: {e}")))?;
            Some(encode_iri(&iri, snapshot, label)?)
        }
        None => None,
    };
    let (value, default_dt) = match inner {
        JsonValue::String(s) => (
            FlakeValue::String(s.clone()),
            Sid::new(XSD, xsd_names::STRING),
        ),
        JsonValue::Bool(b) => (FlakeValue::Boolean(*b), Sid::new(XSD, xsd_names::BOOLEAN)),
        JsonValue::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => (FlakeValue::Long(i), Sid::new(XSD, xsd_names::INTEGER)),
            (None, Some(f)) => (FlakeValue::Double(f), Sid::new(XSD, xsd_names::DOUBLE)),
            _ => return Err(invalid(label, format!("unsupported number {n}"))),
        },
        other => {
            return Err(invalid(
                label,
                format!("unsupported @value {other} in an insert pattern"),
            ))
        }
    };
    coerced_literal(
        value,
        explicit_dt.unwrap_or(default_dt),
        None,
        snapshot,
        label,
    )
}

/// Build a head literal whose value and datatype were derived together, and so
/// agree by construction (a JSON string with `xsd:string`, a JSON number with
/// `xsd:integer`). Nothing to reconcile.
fn literal(value: FlakeValue, datatype: Sid, lang: Option<Arc<str>>) -> HeadTerm {
    HeadTerm::Literal {
        value,
        datatype,
        lang,
    }
}

/// Build a head literal whose datatype the author DECLARED, coercing the value
/// to it.
///
/// Without this a head writes the value exactly as it was spelled, tagged with
/// a datatype it does not match: `{"@value": "2024-01-01", "@type": "xsd:date"}`
/// derived a `FlakeValue::String` whose datatype said `xsd:date`. It reads back
/// wrong in ways that are hard to attribute — `DATATYPE(?d)` says date, but
/// `YEAR(?d)` is unbound, range comparisons against real dates do not line up,
/// and the fact does not dedup against the same value asserted through a
/// transaction, which coerces. The query lowering has always coerced template
/// literals; rule heads are templates too, so they go through the same
/// conversion, at parse time, on both surfaces.
///
/// Language-tagged strings are exempt: `rdf:langString` is a string by
/// definition and has no other representation to coerce to.
fn coerced_literal(
    value: FlakeValue,
    datatype: Sid,
    lang: Option<Arc<str>>,
    snapshot: &LedgerSnapshot,
    label: &str,
) -> Result<HeadTerm> {
    if lang.is_some() {
        return Ok(HeadTerm::Literal {
            value,
            datatype,
            lang,
        });
    }
    let Some(datatype_iri) = snapshot.decode_sid(&datatype) else {
        // An unregistered datatype cannot be coerced against; the head's
        // datatype Sid was minted from an IRI the caller already resolved, so
        // this is only reachable for a namespace the ledger has never seen.
        return Ok(HeadTerm::Literal {
            value,
            datatype,
            lang,
        });
    };
    let value =
        crate::parse::lower::coerce_value_by_datatype(value, &datatype_iri).map_err(|e| {
            invalid(
                label,
                format!(
                    "the insert clause has a literal that is not a valid <{datatype_iri}>: {e}. \
                 A head derives the value as written, so a value its datatype does not \
                 accept would be stored mislabelled"
                ),
            )
        })?;
    Ok(HeadTerm::Literal {
        value,
        datatype,
        lang,
    })
}

// ---------------------------------------------------------------------------
// SPARQL heads
// ---------------------------------------------------------------------------

fn head_from_triple(
    tp: &TriplePattern,
    snapshot: &LedgerSnapshot,
    label: &str,
) -> Result<RuleHead> {
    let subject = head_from_ref(&tp.s, snapshot, label)?;
    let predicate = head_from_ref(&tp.p, snapshot, label)?;
    let object = match &tp.o {
        Term::Var(v) => HeadTerm::Var(*v),
        Term::Sid(sid) => HeadTerm::Sid(sid.clone()),
        Term::Iri(iri) => HeadTerm::Sid(encode_iri(iri, snapshot, label)?),
        Term::Value(value) => {
            let datatype = tp
                .dtc
                .as_ref()
                .map(|d| d.datatype().clone())
                .unwrap_or_else(|| default_datatype(value));
            let lang = tp.dtc.as_ref().and_then(|d| d.lang_tag().map(Arc::from));
            coerced_literal(value.clone(), datatype, lang, snapshot, label)?
        }
    };
    Ok(RuleHead {
        subject,
        predicate,
        object,
        graph: None,
    })
}

fn head_from_ref(r: &Ref, snapshot: &LedgerSnapshot, label: &str) -> Result<HeadTerm> {
    Ok(match r {
        Ref::Var(v) => HeadTerm::Var(*v),
        Ref::Sid(sid) => HeadTerm::Sid(sid.clone()),
        Ref::Iri(iri) => HeadTerm::Sid(encode_iri(iri, snapshot, label)?),
    })
}

/// Datatype for a template literal that carries no explicit constraint.
fn default_datatype(value: &FlakeValue) -> Sid {
    match value {
        FlakeValue::Ref(_) => id_datatype_sid(),
        FlakeValue::Long(_) | FlakeValue::BigInt(_) => Sid::new(XSD, xsd_names::INTEGER),
        FlakeValue::Double(_) => Sid::new(XSD, xsd_names::DOUBLE),
        FlakeValue::Decimal(_) => Sid::new(XSD, xsd_names::DECIMAL),
        FlakeValue::Boolean(_) => Sid::new(XSD, xsd_names::BOOLEAN),
        _ => Sid::new(XSD, xsd_names::STRING),
    }
}
