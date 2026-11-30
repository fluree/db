//! Node-map parsing for WHERE and CONSTRUCT templates
//!
//! JSON-LD node-map format: {"@id": "?s", "ex:name": "?name", ...}
//!
//! This module is shared between WHERE clause parsing and CONSTRUCT template parsing.

use super::ast::{
    UnresolvedDatatypeConstraint, UnresolvedIndexSearchPattern, UnresolvedIndexSearchTarget,
    UnresolvedPathExpr, UnresolvedPattern, UnresolvedQuery, UnresolvedTerm, UnresolvedTermObject,
    UnresolvedTermPattern, UnresolvedTriplePattern, UnresolvedVectorSearchPattern,
    UnresolvedVectorSearchTarget,
};
use super::error::{ParseError, Result};
use super::graph_name::{classify_written_graph_name, WrittenGraphName};
use super::policy::JsonLdParseCtx;
use fluree_graph_json_ld::context::Direction;
use fluree_graph_json_ld::{expand_iri, ParsedContext, TypeValue};
use fluree_vocab::search_iris;
use serde_json::Value as JsonValue;
use std::sync::Arc;

/// Result of parsing an index search result specification.
struct IndexSearchResultVars {
    /// The variable for the document/result ID
    id: Arc<str>,
    /// Optional variable for the search score
    score: Option<Arc<str>>,
    /// Optional variable for the ledger alias
    ledger: Option<Arc<str>>,
}

/// Shared context for parsing properties within a WHERE clause.
///
/// Bundles the common parameters needed for property parsing to reduce
/// argument count in recursive calls.
struct PropertyParseContext<'a> {
    /// Bundled JSON-LD parse context (context + path aliases + policy)
    ctx: &'a JsonLdParseCtx,
    /// Counter for generating unique nested pattern variables
    nested_counter: &'a mut u32,
    /// Whether to allow variable objects (for history queries)
    object_var_parsing: bool,
}

/// rdf:type IRI constant (re-exported from vocab crate for convenience)
pub(crate) use fluree_vocab::rdf::TYPE as RDF_TYPE;

/// JSON-LD-star annotation keyword. Names the annotation block attached
/// to an object position. Treated as a literal key (not subject to
/// `@context` expansion), matching how `@id` / `@type` / `@graph` are
/// handled.
const ANNOTATION_KEY: &str = "@annotation";

/// Alias for [`ANNOTATION_KEY`], oriented at LPG / Cypher imports. Both
/// keys are accepted at parse time and normalize to the same IR variant.
const EDGE_KEY: &str = "@edge";

/// Annotation-rooted query keyword: names the base triple that the
/// enclosing node-map reifies. Used to drive the reverse-direction
/// scan (annotation → edge).
const REIFIES_KEY: &str = "@reifies";

/// True when `key` is one of the recognized annotation block keys.
fn is_annotation_key(key: &str) -> bool {
    key == ANNOTATION_KEY || key == EDGE_KEY
}

/// Check if a string is a variable (starts with '?')
pub(super) fn is_variable(s: &str) -> bool {
    s.starts_with('?')
}

/// Look up a value in a JSON map by matching each key against a full IRI.
///
/// Keys are expanded through the JSON-LD `ParsedContext` so that compact forms
/// like `"f:searchText"` resolve to the full IRI `https://ns.flur.ee/db#searchText`.
/// Users can use any prefix (or the full IRI) as long as their `@context` maps it.
fn map_get_by_iri<'a>(
    map: &'a serde_json::Map<String, JsonValue>,
    iri: &str,
    context: &ParsedContext,
) -> Option<&'a JsonValue> {
    // Fast path: exact full IRI match
    if let Some(v) = map.get(iri) {
        return Some(v);
    }
    // Expand each key through context and check
    for (key, val) in map {
        if expand_iri(key, context) == iri {
            return Some(val);
        }
    }
    None
}

// ============================================================================
// Helper functions to reduce duplication in parse_property
// ============================================================================

/// Build a triple pattern handling reverse predicates and optional datatype.
///
/// This consolidates the repeated pattern of:
/// - Reversing subject/object for @reverse predicates
/// - Adding datatype constraint when present
#[inline]
fn build_triple_pattern(
    subject: &UnresolvedTerm,
    predicate: UnresolvedTerm,
    object: UnresolvedTerm,
    is_reverse: bool,
    dt_iri: Option<&str>,
) -> UnresolvedTriplePattern {
    if is_reverse {
        UnresolvedTriplePattern::new(object, predicate, subject.clone())
    } else if let Some(dt) = dt_iri {
        UnresolvedTriplePattern::with_dt(subject.clone(), predicate, object, dt)
    } else {
        UnresolvedTriplePattern::new(subject.clone(), predicate, object)
    }
}

/// Add a BIND pattern for a metadata function (datatype, t, op, lang).
///
/// Creates: `BIND(func(?object_var) AS ?bind_var)`
///
/// Returns `Ok(true)` if the pattern was added (caller should mark pattern_added),
/// or an error if the object is not a variable.
fn add_metadata_bind_pattern(
    func_name: &str,
    bind_var: Arc<str>,
    object: &UnresolvedTerm,
    query: &mut UnresolvedQuery,
    pattern: &UnresolvedTriplePattern,
    pattern_added: &mut bool,
    error_context: &str,
) -> Result<()> {
    use crate::parse::ast::UnresolvedExpression;

    if !object.is_var() {
        return Err(ParseError::InvalidWhere(format!(
            "{error_context} requires @value to be a variable"
        )));
    }

    let func_expr = UnresolvedExpression::Call {
        func: Arc::from(func_name),
        args: vec![UnresolvedExpression::var(object.as_var().unwrap())],
    };
    let bind_pattern = UnresolvedPattern::Bind {
        var: bind_var,
        expr: func_expr,
    };

    if !*pattern_added {
        query.add_pattern(pattern.clone());
        *pattern_added = true;
    }
    query.patterns.push(bind_pattern);

    Ok(())
}

/// Add a FILTER pattern for a constant comparison (e.g., `op(?val) = true`).
///
/// Creates: `FILTER(func(?object_var) = constant)`. The constant is
/// supplied as an already-built `UnresolvedExpression` so callers can
/// pick the right literal type (string for `@type`/`@language`,
/// boolean for `@op`).
fn add_metadata_filter_pattern(
    func_name: &str,
    constant: crate::parse::ast::UnresolvedExpression,
    object: &UnresolvedTerm,
    query: &mut UnresolvedQuery,
    pattern: &UnresolvedTriplePattern,
    pattern_added: &mut bool,
    error_context: &str,
) -> Result<()> {
    use crate::parse::ast::UnresolvedExpression;

    if !object.is_var() {
        return Err(ParseError::InvalidWhere(format!(
            "{error_context} requires @value to be a variable"
        )));
    }

    let func_expr = UnresolvedExpression::Call {
        func: Arc::from(func_name),
        args: vec![UnresolvedExpression::var(object.as_var().unwrap())],
    };
    let filter_expr = UnresolvedExpression::Call {
        func: Arc::from("="),
        args: vec![func_expr, constant],
    };
    let filter_pattern = UnresolvedPattern::Filter(filter_expr);

    if !*pattern_added {
        query.add_pattern(pattern.clone());
        *pattern_added = true;
    }
    query.patterns.push(filter_pattern);

    Ok(())
}

/// Check if a node-map is a BM25 index search pattern.
///
/// Index search patterns have a `f:graphSource` key and at least one of:
/// `f:searchText`, `f:searchLimit`, `f:searchResult`
/// But NOT `f:queryVector` or `f:distanceMetric` (those are vector search patterns).
///
/// All keys are resolved through JSON-LD context expansion, so users can write
/// compact forms like `"f:searchText"` or full IRIs.
fn is_index_search_pattern(
    map: &serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
) -> bool {
    map_get_by_iri(map, search_iris::GRAPH_SOURCE, context).is_some()
        && (map_get_by_iri(map, search_iris::SEARCH_TEXT, context).is_some()
            || map_get_by_iri(map, search_iris::SEARCH_LIMIT, context).is_some()
            || map_get_by_iri(map, search_iris::SEARCH_RESULT, context).is_some())
        && map_get_by_iri(map, search_iris::QUERY_VECTOR, context).is_none()
        && map_get_by_iri(map, search_iris::DISTANCE_METRIC, context).is_none()
}

/// Check if a node-map is a vector search pattern.
///
/// Vector search patterns have `f:graphSource` and either `f:queryVector` or `f:distanceMetric`.
///
/// All keys are resolved through JSON-LD context expansion.
fn is_vector_search_pattern(
    map: &serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
) -> bool {
    map_get_by_iri(map, search_iris::GRAPH_SOURCE, context).is_some()
        && (map_get_by_iri(map, search_iris::QUERY_VECTOR, context).is_some()
            || map_get_by_iri(map, search_iris::DISTANCE_METRIC, context).is_some())
}

/// Check if a node-map is a bare subject variable: `{"@id": "?s"}` with no other properties.
/// Used to detect "select all subjects" queries that need a full-scan pattern.
fn is_bare_subject_variable(
    map: &serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
) -> bool {
    if map.len() != 1 {
        return false;
    }
    let id_val = map.get("@id").or_else(|| map.get(context.id_key.as_str()));
    matches!(id_val, Some(v) if v.as_str().is_some_and(is_variable))
}

/// Parse an index search pattern from a node-map.
///
/// Index search pattern syntax (with `"f": "https://ns.flur.ee/db#"` in `@context`):
/// ```json
/// {
///   "f:graphSource": "my-search:main",
///   "f:searchText": "software engineer",
///   "f:searchLimit": 10,
///   "f:searchResult": "?doc"
/// }
/// ```
///
/// Or with nested result:
/// ```json
/// {
///   "f:graphSource": "my-search:main",
///   "f:searchText": "software engineer",
///   "f:searchResult": {
///     "f:resultId": "?doc",
///     "f:resultScore": "?score",
///     "f:resultLedger": "?source"
///   }
/// }
/// ```
fn parse_index_search_pattern(
    map: &serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
    query: &mut UnresolvedQuery,
) -> Result<()> {
    // Extract f:graphSource - the graph source alias (required)
    let graph_source_id = map_get_by_iri(map, search_iris::GRAPH_SOURCE, context)
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ParseError::InvalidWhere("index search: 'f:graphSource' must be a string".to_string())
        })?;

    // Extract f:searchText - the search query (required)
    let target_val = map_get_by_iri(map, search_iris::SEARCH_TEXT, context).ok_or_else(|| {
        ParseError::InvalidWhere("index search: 'f:searchText' is required".to_string())
    })?;

    let target = match target_val.as_str() {
        Some(s) if is_variable(s) => UnresolvedIndexSearchTarget::Var(Arc::from(s)),
        Some(s) => UnresolvedIndexSearchTarget::Const(Arc::from(s)),
        None => {
            return Err(ParseError::InvalidWhere(
                "index search: 'f:searchText' must be a string or variable".to_string(),
            ));
        }
    };

    // Extract f:searchLimit (optional)
    let limit = map_get_by_iri(map, search_iris::SEARCH_LIMIT, context)
        .and_then(|v| v.as_u64().map(|n| n as usize));

    // Extract f:searchResult (required) - can be a variable or nested object
    let result_val = map_get_by_iri(map, search_iris::SEARCH_RESULT, context).ok_or_else(|| {
        ParseError::InvalidWhere("index search: 'f:searchResult' is required".to_string())
    })?;

    let result_vars = parse_index_search_result(result_val, context)?;

    // Extract f:syncBeforeQuery (optional, default false)
    let sync = map_get_by_iri(map, search_iris::SYNC_BEFORE_QUERY, context)
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);

    // Extract f:timeoutMs (optional)
    let timeout =
        map_get_by_iri(map, search_iris::TIMEOUT_MS, context).and_then(serde_json::Value::as_u64);

    let mut pattern =
        UnresolvedIndexSearchPattern::new(graph_source_id, target, result_vars.id.as_ref());

    if let Some(limit) = limit {
        pattern = pattern.with_limit(limit);
    }
    if let Some(sv) = result_vars.score {
        pattern = pattern.with_score_var(sv.as_ref());
    }
    if let Some(lv) = result_vars.ledger {
        pattern = pattern.with_ledger_var(lv.as_ref());
    }
    if sync {
        pattern = pattern.with_sync(true);
    }
    if let Some(t) = timeout {
        pattern = pattern.with_timeout(t);
    }

    query.patterns.push(UnresolvedPattern::IndexSearch(pattern));
    Ok(())
}

/// Parse a vector search pattern from a node-map.
///
/// Vector search pattern syntax (with `"f": "https://ns.flur.ee/db#"` in `@context`):
/// ```json
/// {
///   "f:graphSource": "embeddings:main",
///   "f:queryVector": [0.1, 0.2, 0.3],
///   "f:distanceMetric": "cosine",
///   "f:searchLimit": 10,
///   "f:searchResult": "?doc"
/// }
/// ```
///
/// Or with variable vector:
/// ```json
/// {
///   "f:graphSource": "embeddings:main",
///   "f:queryVector": "?queryVec",
///   "f:distanceMetric": "dot",
///   "f:searchResult": {"f:resultId": "?doc", "f:resultScore": "?score"}
/// }
/// ```
fn parse_vector_search_pattern(
    map: &serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
    query: &mut UnresolvedQuery,
) -> Result<()> {
    // Extract f:graphSource (required)
    let graph_source_id = map_get_by_iri(map, search_iris::GRAPH_SOURCE, context)
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            ParseError::InvalidWhere("vector search: 'f:graphSource' must be a string".to_string())
        })?;

    // Extract f:queryVector - the query vector (required)
    let vector_val = map_get_by_iri(map, search_iris::QUERY_VECTOR, context).ok_or_else(|| {
        ParseError::InvalidWhere("vector search: 'f:queryVector' is required".to_string())
    })?;

    let target = match vector_val {
        JsonValue::String(s) if is_variable(s) => {
            UnresolvedVectorSearchTarget::Var(Arc::from(s.as_str()))
        }
        JsonValue::Array(arr) => {
            // Parse as constant vector
            let mut vec = Vec::with_capacity(arr.len());
            for v in arr {
                let num = v.as_f64().ok_or_else(|| {
                    ParseError::InvalidWhere(
                        "vector search: f:queryVector array must contain numbers".to_string(),
                    )
                })?;
                vec.push(num as f32);
            }
            UnresolvedVectorSearchTarget::Const(vec)
        }
        _ => {
            return Err(ParseError::InvalidWhere(
                "vector search: 'f:queryVector' must be a variable or array of numbers".to_string(),
            ));
        }
    };

    // Extract f:distanceMetric (optional, defaults to "cosine")
    let metric = map_get_by_iri(map, search_iris::DISTANCE_METRIC, context)
        .and_then(|v| v.as_str())
        .unwrap_or("cosine");

    // Extract f:searchLimit (optional)
    let limit = map_get_by_iri(map, search_iris::SEARCH_LIMIT, context)
        .and_then(|v| v.as_u64().map(|n| n as usize));

    // Extract f:searchResult (required) - can be a variable or nested object
    let result_val = map_get_by_iri(map, search_iris::SEARCH_RESULT, context).ok_or_else(|| {
        ParseError::InvalidWhere("vector search: 'f:searchResult' is required".to_string())
    })?;

    let result_vars = parse_index_search_result(result_val, context)?;

    // Extract f:syncBeforeQuery (optional, default false)
    let sync = map_get_by_iri(map, search_iris::SYNC_BEFORE_QUERY, context)
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);

    // Extract f:timeoutMs (optional)
    let timeout =
        map_get_by_iri(map, search_iris::TIMEOUT_MS, context).and_then(serde_json::Value::as_u64);

    let mut pattern = UnresolvedVectorSearchPattern::new(
        graph_source_id,
        target,
        metric,
        result_vars.id.as_ref(),
    );

    if let Some(limit) = limit {
        pattern = pattern.with_limit(limit);
    }
    if let Some(sv) = result_vars.score {
        pattern = pattern.with_score_var(sv.as_ref());
    }
    if let Some(lv) = result_vars.ledger {
        pattern = pattern.with_ledger_var(lv.as_ref());
    }
    if sync {
        pattern = pattern.with_sync(true);
    }
    if let Some(t) = timeout {
        pattern = pattern.with_timeout(t);
    }

    query
        .patterns
        .push(UnresolvedPattern::VectorSearch(pattern));
    Ok(())
}

/// Parse the `f:searchResult` value (variable or nested object with id/score/ledger).
fn parse_index_search_result(
    result_val: &JsonValue,
    context: &ParsedContext,
) -> Result<IndexSearchResultVars> {
    match result_val {
        // Simple variable: "?doc"
        JsonValue::String(s) => {
            if !is_variable(s) {
                return Err(ParseError::InvalidWhere(
                    "search result variable must start with ?".to_string(),
                ));
            }
            Ok(IndexSearchResultVars {
                id: Arc::from(s.as_str()),
                score: None,
                ledger: None,
            })
        }
        // Nested object: {"f:resultId": "?doc", "f:resultScore": "?score", ...}
        JsonValue::Object(obj) => {
            let id_str = map_get_by_iri(obj, search_iris::RESULT_ID, context)
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    ParseError::InvalidWhere(
                        "nested search result must have 'f:resultId'".to_string(),
                    )
                })?;

            if !is_variable(id_str) {
                return Err(ParseError::InvalidWhere(
                    "f:resultId must be a variable".to_string(),
                ));
            }

            let score_var = map_get_by_iri(obj, search_iris::RESULT_SCORE, context)
                .and_then(|v| v.as_str())
                .map(Arc::from);

            let ledger_var = map_get_by_iri(obj, search_iris::RESULT_LEDGER, context)
                .and_then(|v| v.as_str())
                .map(Arc::from);

            Ok(IndexSearchResultVars {
                id: Arc::from(id_str),
                score: score_var,
                ledger: ledger_var,
            })
        }
        _ => Err(ParseError::InvalidWhere(
            "f:searchResult must be a variable or object".to_string(),
        )),
    }
}

/// A node's own `@graph` selector, the GRAPH sugar both node parsers share:
/// `parse` reads the node's other entries (in the written order), in the
/// graph the selector names, or as they are when it names the `where`'s own
/// default graph. `false` (nothing parsed) when the node has no selector.
fn in_node_graph(
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
    parse: impl FnOnce(&serde_json::Map<String, JsonValue>, &mut UnresolvedQuery) -> Result<()>,
) -> Result<bool> {
    let Some((graph_key, raw)) = node_graph_selector(map, &ctx.context)? else {
        return Ok(false);
    };
    let inner_map: serde_json::Map<String, JsonValue> = map
        .iter()
        .filter(|(k, _)| k.as_str() != graph_key)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    match resolve_where_graph(raw, ctx)? {
        WhereGraph::Default => parse(&inner_map, query)?,
        WhereGraph::Named(name) => {
            let mut inner = UnresolvedQuery::new(ctx.context.clone());
            ctx.in_graph_scope(|| parse(&inner_map, &mut inner))?;
            query
                .patterns
                .push(UnresolvedPattern::graph(name, inner.patterns));
        }
    }
    Ok(true)
}

/// Parse a node-map (single where clause object)
///
/// Extracts triple patterns from JSON-LD node-map format.
/// Used for both WHERE clauses and CONSTRUCT templates.
pub fn parse_node_map(
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
    subject_counter: &mut u32,
    nested_counter: &mut u32,
    object_var_parsing: bool,
) -> Result<()> {
    let context = &ctx.context;

    // A node-level `@graph` selector is GRAPH sugar: this node's patterns
    // (and those of the nodes nested in it) match in the named graph, as
    // `["graph", <iri>, {…this node…}]` does. The name resolves exactly as
    // the same key does in an insert or delete (`resolve_where_graph`), so
    // one document means one graph by it. (It used to be read as a predicate
    // named `@graph`, so the pattern matched nothing.)
    if in_node_graph(map, ctx, query, |inner_map, query| {
        parse_node_map(
            inner_map,
            ctx,
            query,
            subject_counter,
            nested_counter,
            object_var_parsing,
        )
    })? {
        return Ok(());
    }

    // Check for vector search pattern first (has f:queryVector)
    if is_vector_search_pattern(map, context) {
        return parse_vector_search_pattern(map, context, query);
    }

    // Check for BM25 index search pattern (has f:graphSource + f:searchText)
    if is_index_search_pattern(map, context) {
        return parse_index_search_pattern(map, context, query);
    }

    // Annotation-rooted query: the enclosing node-map describes the
    // annotation subject, and `@reifies` names the base triple. Lower to
    // `UnresolvedPattern::AnnotationTarget`.
    if map.contains_key(REIFIES_KEY) {
        return parse_annotation_target(
            map,
            ctx,
            query,
            subject_counter,
            nested_counter,
            object_var_parsing,
        );
    }

    // Bare subject variable: {"@id": "?s"} with no other properties.
    // Emit a full-scan triple (?s ?p ?o) so the subject variable is bound.
    // This handles the "select all subjects" query: {"where": {"@id": "?s"}}.
    // TODO: ideally this would use a subject-only scan pattern to avoid binding
    // the unused ?p/?o variables; that requires a new pattern type.
    if is_bare_subject_variable(map, context) {
        let id_val = map
            .get("@id")
            .or_else(|| map.get(context.id_key.as_str()))
            .expect("bare subject checked by is_bare_subject_variable");
        let subject = parse_subject(id_val, ctx)?;
        let p_var = UnresolvedTerm::var(format!("?__p{}", *nested_counter));
        let o_var = UnresolvedTerm::var(format!("?__o{}", *nested_counter));
        *nested_counter += 1;
        query.add_pattern(UnresolvedTriplePattern::new(subject, p_var, o_var));
        return Ok(());
    }

    // Determine subject: explicit @id (or aliased @id) or generated unique variable
    let subject = if let Some(id_val) = map.get("@id").or_else(|| map.get(context.id_key.as_str()))
    {
        parse_subject(id_val, ctx)?
    } else {
        // Generate unique implicit subject variable with reserved prefix to avoid collision
        // with user-provided variables (e.g. ?__s0, ?__s1, etc.)
        let var_name = format!("?__s{}", *subject_counter);
        *subject_counter += 1;
        UnresolvedTerm::var(&var_name)
    };

    // Process each property in the node-map
    for (key, value) in map {
        // Skip @id (already processed; include aliased @id)
        if key == "@id" || key == context.id_key.as_str() {
            continue;
        }

        // Nested @context in node-maps is not supported
        if key == "@context" || key == "context" {
            return Err(ParseError::InvalidWhere(
                "nested @context in where clause is not supported; define context at the query root"
                    .to_string(),
            ));
        }

        // Handle @type specially
        if key == "@type" || key == "type" || Some(key.as_str()) == context.type_key.as_str().into()
        {
            parse_type_property(value, &subject, ctx, query, object_var_parsing)?;
            continue;
        }

        // Regular property
        let mut prop_ctx = PropertyParseContext {
            ctx,
            nested_counter,
            object_var_parsing,
        };
        parse_property(key, value, &subject, query, &mut prop_ctx)?;
    }

    Ok(())
}

/// The graph a where node-map selects with a node-level `@graph` (the keyword
/// or a context alias of it; a bare `graph` key stays a property in a
/// pattern), with the key it was found under.
fn node_graph_selector<'m>(
    map: &'m serde_json::Map<String, JsonValue>,
    context: &ParsedContext,
) -> Result<Option<(&'m str, &'m str)>> {
    let Some((key, value)) = map.iter().find(|(k, _)| {
        k.as_str() == "@graph" || context.get(k).and_then(|e| e.id.as_deref()) == Some("@graph")
    }) else {
        return Ok(None);
    };
    match fluree_graph_json_ld::classify_graph_value(value) {
        fluree_graph_json_ld::GraphValue::Selector(name) => Ok(Some((key.as_str(), name))),
        fluree_graph_json_ld::GraphValue::Content(_) => Err(ParseError::InvalidWhere(
            "a node with `@graph` content (a JSON-LD named graph) is not a where pattern; \
             use [\"graph\", <name>, <pattern>]"
                .to_string(),
        )),
        fluree_graph_json_ld::GraphValue::Invalid(why) => {
            Err(ParseError::InvalidWhere(why.to_string()))
        }
    }
}

/// A `where` pattern cannot leave the graph an enclosing selector chose, so
/// `default` there (which in a template would escape it) is refused.
fn default_cannot_leave_a_graph() -> ParseError {
    ParseError::InvalidWhere(
        "\"@graph\": \"default\" cannot leave the graph an enclosing \"@graph\" or \
         [\"graph\", …] selects; write that pattern outside it"
            .to_string(),
    )
}

/// The graph a `where` node selects.
enum WhereGraph {
    /// The where's default graph.
    Default,
    /// A GRAPH pattern's name: a variable, an alias, or a graph IRI.
    Named(String),
}

/// Resolve a `where` node's graph name by the order templates use
/// ([`classify_written_graph_name`]): a variable; a `fromNamed` alias (kept
/// as written, the pattern resolves it against the dataset to the IRI a
/// template writes); the keywords `default`, `config` and `txn-meta` (the
/// last two need the ledger, which an update's `where` knows; elsewhere they
/// are names as written); else the name expanded against the `@context`, an
/// absolute IRI. A name that expands to no absolute IRI is kept as written:
/// in a query it can name a `fromNamed` alias the parser does not see.
fn resolve_where_graph(raw: &str, ctx: &JsonLdParseCtx) -> Result<WhereGraph> {
    use fluree_db_core::graph_registry::{config_graph_iri, txn_meta_graph_iri};
    use WrittenGraphName as W;

    let env = &ctx.graph_names;
    let ledger_graph = |iri: fn(&str) -> String| match env.ledger_id.as_deref() {
        Some(ledger) => WhereGraph::Named(iri(ledger)),
        None => WhereGraph::Named(raw.to_string()),
    };
    Ok(
        match classify_written_graph_name(
            raw,
            &env.aliases,
            &ctx.context,
            ctx.policy.strict_compact_iri,
        )? {
            W::Var(var) => WhereGraph::Named(var.to_string()),
            W::Alias { alias, .. } => WhereGraph::Named(alias.to_string()),
            // `default` is the ledger's default graph, as in a template. It
            // is the WHERE's own default graph unless the update reads
            // another (`graph`, `from`); then the where reads it as
            // `GRAPH <urn:default>`. Either way a where pattern cannot leave
            // an enclosing graph for it.
            W::Default if ctx.in_any_graph_scope() => return Err(default_cannot_leave_a_graph()),
            W::Default if env.default_by_name => {
                ctx.note_reads_ledger_default();
                WhereGraph::Named(fluree_db_core::DEFAULT_GRAPH_IRI.to_string())
            }
            W::Default => WhereGraph::Default,
            W::Config => ledger_graph(config_graph_iri),
            W::TxnMeta => ledger_graph(txn_meta_graph_iri),
            W::Expanded(iri) if fluree_db_core::dataset_ref::GraphIri::parse(&iri).is_ok() => {
                WhereGraph::Named(iri)
            }
            W::Expanded(_) => WhereGraph::Named(raw.to_string()),
        },
    )
}

/// Parse the subject (@id value)
fn parse_subject(id_val: &JsonValue, ctx: &JsonLdParseCtx) -> Result<UnresolvedTerm> {
    let id_str = id_val
        .as_str()
        .ok_or_else(|| ParseError::InvalidWhere("@id must be a string".to_string()))?;

    if is_variable(id_str) {
        Ok(UnresolvedTerm::var(id_str))
    } else {
        // Expand IRI using context with vocab=false to use @base for subject IRIs
        let (expanded, _) = ctx.expand_id(id_str)?;
        Ok(UnresolvedTerm::iri(expanded))
    }
}

/// Parse @type property
fn parse_type_property(
    value: &JsonValue,
    subject: &UnresolvedTerm,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
    object_var_parsing: bool,
) -> Result<()> {
    let predicate = UnresolvedTerm::iri(RDF_TYPE);

    match value {
        JsonValue::String(s) => {
            let object = parse_type_value(s, ctx, object_var_parsing)?;
            query.add_pattern(UnresolvedTriplePattern::new(
                subject.clone(),
                predicate,
                object,
            ));
        }
        JsonValue::Array(arr) => {
            // Multiple types - all items must be strings
            for item in arr {
                let s = item.as_str().ok_or_else(|| {
                    ParseError::InvalidWhere("@type array items must be strings".to_string())
                })?;
                let object = parse_type_value(s, ctx, object_var_parsing)?;
                query.add_pattern(UnresolvedTriplePattern::new(
                    subject.clone(),
                    predicate.clone(),
                    object,
                ));
            }
        }
        _ => {
            return Err(ParseError::InvalidWhere(
                "@type must be a string or array of strings".to_string(),
            ));
        }
    }

    Ok(())
}

/// Parse a regular property
fn parse_property(
    key: &str,
    value: &JsonValue,
    subject: &UnresolvedTerm,
    query: &mut UnresolvedQuery,
    ctx: &mut PropertyParseContext<'_>,
) -> Result<()> {
    // Check if key is a @path alias from @context
    if let Some(path_expr) = ctx.ctx.path_aliases.get(key) {
        return parse_path_alias_usage(path_expr, value, subject, ctx.ctx, query);
    }

    // Keep JSON-typed property payloads opaque. All other object patterns use
    // the normal literal parser after resolving any value/language aliases.
    let canonical = if ctx.ctx.context.has_literal_aliases {
        match value.as_object() {
            Some(map)
                if !ctx
                    .ctx
                    .context
                    .get(key)
                    .is_some_and(|term| term.type_ == Some(TypeValue::Json)) =>
            {
                ctx.ctx
                    .context
                    .canonical_literal_aliases(map)?
                    .map(JsonValue::Object)
            }
            _ => None,
        }
    } else {
        None
    };
    let value = canonical.as_ref().unwrap_or(value);

    // Check if predicate is a variable (e.g., "?p")
    let (predicate, context_entry, is_reverse) = if is_variable(key) {
        // Variable predicates must bind to references (variables or @id),
        // not literal constants. In history mode, allow value objects with @value (variable)
        // plus metadata bindings like @t/@op.
        let is_valid_object = match value {
            JsonValue::String(s) if is_variable(s) => true,
            JsonValue::Object(map) if map.contains_key("@id") => true,
            JsonValue::Object(map) if map.contains_key("@value") => match map.get("@value") {
                Some(JsonValue::String(s)) if is_variable(s) => true,
                Some(JsonValue::Object(o)) if o.contains_key("@id") => true,
                _ => false,
            },
            _ => false,
        };
        if !is_valid_object {
            return Err(ParseError::InvalidWhere(
                "variable predicate requires object to be a variable or @id reference".to_string(),
            ));
        }
        (UnresolvedTerm::var(key), None, false)
    } else {
        // Expand the property IRI and get context entry
        let (expanded_iri, entry) = ctx.ctx.expand_vocab(key)?;

        // If the term is defined with @reverse in @context, interpret this predicate as reversed:
        // {"@id":"?s","parent":"?x"} where parent is @reverse ex:child
        // becomes (?x ex:child ?s)
        let (pred_iri, is_reverse) = entry
            .as_ref()
            .and_then(|e| e.reverse.as_ref())
            .map(|rev| {
                // JSON-LD allows "@reverse": "@type" as a special keyword mapping.
                // Our engine represents @type as rdf:type.
                if rev == "@type" || rev == "type" || rev.as_str() == ctx.ctx.context.type_key {
                    (RDF_TYPE.to_string(), true)
                } else {
                    (rev.clone(), true)
                }
            })
            .unwrap_or((expanded_iri, false));

        (UnresolvedTerm::iri(&pred_iri), entry, is_reverse)
    };

    // A `null` term names no property; matching nothing, or dropping the
    // pattern, would each answer a different query than the one written.
    if context_entry.as_ref().is_some_and(|e| e.null_mapping) {
        return Err(ParseError::InvalidWhere(format!(
            "'{key}' is defined as null in the @context and names no property"
        )));
    }

    let term_type = context_entry.as_ref().and_then(|e| e.type_.as_ref());

    // A `@json` term's value is one JSON literal, whatever its shape, as a
    // transaction writes it. Pattern syntax keeps its meaning: a variable,
    // a value object, an annotation.
    if term_type == Some(&TypeValue::Json) {
        let is_pattern_syntax = match value {
            JsonValue::String(s) => ctx.object_var_parsing && is_variable(s),
            JsonValue::Object(obj) => {
                ["@value", "@language", "@variable", ANNOTATION_KEY, EDGE_KEY]
                    .iter()
                    .any(|k| obj.contains_key(*k))
            }
            JsonValue::Null => true,
            _ => false,
        };
        if !is_pattern_syntax {
            let document = fluree_graph_ir::canonicalize_json_value(value);
            query.add_pattern(build_triple_pattern(
                subject,
                predicate,
                UnresolvedTerm::string(document),
                is_reverse,
                Some(fluree_vocab::rdf::JSON),
            ));
            return Ok(());
        }
    }

    // A string value is a reference when the term is typed `@id` or
    // `@vocab`, resolved as a write resolves it. rdf:type always expects a
    // class, read as a `@type` is.
    let mut string_value = match term_type {
        Some(TypeValue::Id) => StringValue::Id,
        Some(TypeValue::Vocab) => StringValue::Vocab,
        _ => StringValue::Literal,
    };
    if matches!(predicate, UnresolvedTerm::Iri(ref iri) if iri.as_ref() == RDF_TYPE) {
        string_value = StringValue::Vocab;
    }

    // Get datatype IRI from context if present
    let dt_iri: Option<Arc<str>> = context_entry.as_ref().and_then(|e| {
        e.type_.as_ref().and_then(|t| {
            if let TypeValue::Iri(iri) = t {
                Some(Arc::from(iri.as_str()))
            } else {
                None
            }
        })
    });

    // Handle value objects like {"@value": ..., "@type": ..., "@language": ..., "@t": ...} (typed literals in WHERE)
    if let JsonValue::Object(obj) = value {
        if obj.contains_key("@value") || obj.contains_key("@language") {
            // Literal value-objects may now carry `@annotation` / `@edge`.
            // Route those into the literal-edge-annotation lowering so
            // the base edge's `dtc` is preserved and a
            // `Pattern::EdgeAnnotation` is emitted instead of a plain
            // triple. Reverse-direction literal annotations are still
            // deferred (would place a literal in the subject slot).
            let has_ann = obj.contains_key(ANNOTATION_KEY) || obj.contains_key(EDGE_KEY);
            if has_ann {
                if is_reverse {
                    return Err(ParseError::InvalidWhere(
                        "reverse-direction edge annotations on literal-valued objects are \
                         deferred (v1); use the forward form"
                            .to_string(),
                    ));
                }
                return parse_literal_edge_annotation(
                    subject,
                    predicate,
                    dt_iri.as_deref(),
                    obj,
                    query,
                    ctx,
                );
            }
            let parsed = parse_value_object(obj, ctx.ctx, ctx.object_var_parsing)?;
            let object = parsed.term;
            let pattern_dtc = value_object_dtc(parsed.dtc, &object, dt_iri.as_deref());

            // Build the triple pattern
            let pattern = if is_reverse {
                UnresolvedTriplePattern::new(object.clone(), predicate, subject.clone())
            } else {
                let mut p =
                    UnresolvedTriplePattern::new(subject.clone(), predicate, object.clone());
                p.dtc = pattern_dtc;
                p
            };

            // Track whether we've added the pattern (to avoid double-adding)
            let mut pattern_added = false;

            // Handle @type variable: BIND(datatype(?val) AS ?type)
            if let Some(dt_var) = parsed.dt_var {
                add_metadata_bind_pattern(
                    "datatype",
                    dt_var,
                    &object,
                    query,
                    &pattern,
                    &mut pattern_added,
                    "@type variable binding",
                )?;
            }

            // Handle @t variable: BIND(t(?val) AS ?t)
            if let Some(t_var) = parsed.t_var {
                add_metadata_bind_pattern(
                    "t",
                    t_var,
                    &object,
                    query,
                    &pattern,
                    &mut pattern_added,
                    "@t variable binding",
                )?;
            }

            // Handle @op: variable creates BIND, boolean constant creates FILTER.
            if let Some(op_ann) = parsed.op_var {
                match op_ann {
                    OpAnnotation::Variable(var) => {
                        // BIND(op(?val) AS ?op)
                        add_metadata_bind_pattern(
                            "op",
                            var,
                            &object,
                            query,
                            &pattern,
                            &mut pattern_added,
                            "@op variable binding",
                        )?;
                    }
                    OpAnnotation::Constant(b) => {
                        // FILTER(op(?val) = true|false)
                        add_metadata_filter_pattern(
                            "op",
                            crate::parse::ast::UnresolvedExpression::boolean(b),
                            &object,
                            query,
                            &pattern,
                            &mut pattern_added,
                            "@op filter",
                        )?;
                    }
                }
            }

            // Handle @language variable: BIND(LANG(?val) AS ?lang)
            // (constant @language is already folded into pattern.dtc above)
            if let Some(lang_var) = parsed.lang_var {
                add_metadata_bind_pattern(
                    "lang",
                    lang_var,
                    &object,
                    query,
                    &pattern,
                    &mut pattern_added,
                    "@language variable binding",
                )?;
            }

            // Add pattern if not already added by any of the above
            if !pattern_added {
                query.add_pattern(pattern);
            }

            return Ok(());
        }
    }

    // Handle nested node-maps (object values)
    if let JsonValue::Object(nested_map) = value {
        if nested_map.contains_key("@variable") {
            // Explicit variable wrapper should be treated as a value.
        } else if nested_map.contains_key(ANNOTATION_KEY) || nested_map.contains_key(EDGE_KEY) {
            // Edge annotation attached to the object position. Lower to
            // `UnresolvedPattern::EdgeAnnotation`.
            return parse_edge_annotation(
                subject,
                predicate,
                is_reverse,
                dt_iri.as_deref(),
                nested_map,
                query,
                ctx,
            );
        } else if let Some(term) = nested_map
            .get("@id")
            .or_else(|| nested_map.get(ctx.ctx.context.id_key.as_str()))
            .filter(|id| id.is_object())
        {
            // A triple term as the value: `{"@id": {"@id": s, p: o}}`.
            if is_reverse || nested_map.len() > 1 {
                return Err(ParseError::InvalidWhere(
                    "a triple term ({\"@id\": {...}}) is a value: it cannot be a \
                     subject or carry properties"
                        .to_string(),
                ));
            }
            let id_key = ctx.ctx.context.id_key.as_str();
            if !term
                .get("@id")
                .or_else(|| term.get(id_key))
                .is_some_and(JsonValue::is_string)
            {
                return Err(ParseError::InvalidWhere(
                    "a triple term must name its subject with @id".to_string(),
                ));
            }
            let term = parse_reifies_edge(
                term,
                "a triple term",
                ctx.ctx,
                // The term names its subject, so nothing mints one.
                &mut 0,
                ctx.nested_counter,
                ctx.object_var_parsing,
            )?;
            query.patterns.push(UnresolvedPattern::TripleTermValue {
                subject: subject.clone(),
                predicate,
                term,
            });
            return Ok(());
        } else {
            // Determine the nested subject:
            // - If nested object has an explicit @id, use it (var or IRI).
            // - Otherwise generate an implicit variable (?__n0, ?__n1, ...).
            //
            // IMPORTANT: If we used a generated var while the nested object has an explicit @id,
            // we'd break correlation between the connecting triple and the nested properties.
            let nested_subject = if let Some(id_val) = nested_map.get("@id") {
                parse_subject(id_val, ctx.ctx)?
            } else {
                let nested_subject_name = format!("?__n{}", *ctx.nested_counter);
                *ctx.nested_counter += 1;
                UnresolvedTerm::var(&nested_subject_name)
            };

            // ORDERING: Emit connecting triple FIRST.
            // This ensures deterministic join order for the planner.
            let connecting_pattern = build_triple_pattern(
                subject,
                predicate,
                nested_subject.clone(),
                is_reverse,
                dt_iri.as_deref(),
            );
            query.add_pattern(connecting_pattern);

            // Parse nested object's properties (after connecting triple)
            parse_nested_node_map(
                nested_map,
                &nested_subject,
                ctx.ctx,
                query,
                ctx.nested_counter,
                ctx.object_var_parsing,
            )?;

            return Ok(());
        }
    }

    // Parse the object value (non-nested case)
    let object = parse_json_value(value, string_value, ctx.ctx, ctx.object_var_parsing)?;

    let mut pattern =
        build_triple_pattern(subject, predicate, object, is_reverse, dt_iri.as_deref());
    if !is_reverse
        && matches!(term_type, None | Some(TypeValue::Uncoerced))
        && matches!(string_value, StringValue::Literal)
        && value
            .as_str()
            .is_some_and(|s| !(ctx.object_var_parsing && is_variable(s)))
    {
        if let Some(tag) = ctx.ctx.context.string_language(context_entry.as_ref()) {
            pattern.dtc = Some(UnresolvedDatatypeConstraint::LangTag(Arc::from(
                tag.as_ref(),
            )));
        }
    }
    query.add_pattern(pattern);

    Ok(())
}

// ============================================================================
// Edge annotation parsing (M0 surface)
// ============================================================================
//
// Lowers JSON-LD-star-style annotation syntax into the AST variants
// `UnresolvedPattern::EdgeAnnotation` (forward / inline form, triggered by
// `@annotation` or `@edge`) and `UnresolvedPattern::AnnotationTarget`
// (reverse / annotation-rooted form, triggered by `@reifies`).
//
// At M0 these patterns parse cleanly but the operator layer returns
// `QueryError::UnsupportedFeature`. Storage support and execution
// arrive in M1.

/// Parse an annotation-rooted node-map (the surrounding map contains
/// `@reifies`).
///
/// Contract:
/// 1. The enclosing node's `@id` (if present) names the annotation
///    subject. Absent → mint a synthetic variable.
/// 2. The `@reifies` value is itself a node-map describing exactly
///    *one* base triple `(s, p, o)`. Multi-triple reifiers are deferred.
/// 3. Every other (non-`@`-keyword) property on the enclosing node is
///    parsed as a fact about the annotation subject, captured as the
///    `body`.
/// 4. Exactly one `@reifies` per enclosing node-map.
fn parse_annotation_target(
    map: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
    subject_counter: &mut u32,
    nested_counter: &mut u32,
    object_var_parsing: bool,
) -> Result<()> {
    let context = &ctx.context;

    // Annotation subject — explicit @id or synthetic variable.
    let annotation =
        if let Some(id_val) = map.get("@id").or_else(|| map.get(context.id_key.as_str())) {
            parse_subject(id_val, ctx)?
        } else {
            let var_name = format!("?__ann{}", *subject_counter);
            *subject_counter += 1;
            UnresolvedTerm::var(&var_name)
        };

    // Extract the @reifies value and lower it to a triple pattern.
    let reifies_val = map.get(REIFIES_KEY).expect("caller checked @reifies");
    let edge = parse_reifies_edge(
        reifies_val,
        REIFIES_KEY,
        ctx,
        subject_counter,
        nested_counter,
        object_var_parsing,
    )?;

    // Body patterns: the rest of the surrounding node, minus the
    // structural keys (`@id`, `@context`, `@reifies`). Annotation
    // subjects cannot themselves be re-annotated in v1, so reject
    // `@annotation`/`@edge` at this layer.
    let body = parse_annotation_body(
        map,
        &annotation,
        ctx,
        nested_counter,
        object_var_parsing,
        /* skip_keys */ &[REIFIES_KEY],
    )?;

    query.patterns.push(UnresolvedPattern::AnnotationTarget {
        annotation,
        edge,
        body,
    });
    Ok(())
}

/// Parse an edge-rooted annotation: the nested object on `predicate`'s
/// object position carries `@annotation` (or its `@edge` alias).
///
/// The base edge is `(subject, predicate, nested_subject)`; the
/// annotation block is the value of `@annotation`/`@edge`.
fn parse_edge_annotation(
    subject: &UnresolvedTerm,
    predicate: UnresolvedTerm,
    is_reverse: bool,
    dt_iri: Option<&str>,
    nested_map: &serde_json::Map<String, JsonValue>,
    query: &mut UnresolvedQuery,
    ctx: &mut PropertyParseContext<'_>,
) -> Result<()> {
    // The nested object's @id (or synthetic) is the base triple's
    // object. Honor `@id` aliases declared in `@context` (e.g.
    // `"id": "@id"`), matching the regular node-map parser.
    let id_key = ctx.ctx.context.id_key.as_str();
    let nested_subject =
        if let Some(id_val) = nested_map.get("@id").or_else(|| nested_map.get(id_key)) {
            parse_subject(id_val, ctx.ctx)?
        } else {
            let nested_subject_name = format!("?__n{}", *ctx.nested_counter);
            *ctx.nested_counter += 1;
            UnresolvedTerm::var(&nested_subject_name)
        };

    let edge = build_triple_pattern(
        subject,
        predicate,
        nested_subject.clone(),
        is_reverse,
        dt_iri,
    );

    // Reject the deferred shape: annotations on an object that also
    // carries free-form predicate properties alongside `@annotation`.
    // The clean form is "@id + @annotation only" on the object node.
    // (User can express extra object-side facts as ordinary nested
    // node-maps without `@annotation` — the M0 surface keeps the
    // annotation block isolated to avoid ambiguity about which
    // properties belong to the base object vs. the annotation.)
    for (k, _) in nested_map {
        if k == "@id" || k == id_key || is_annotation_key(k) || k == "@context" {
            continue;
        }
        return Err(ParseError::InvalidWhere(format!(
            "edge annotation: extra property '{k}' alongside @annotation on the object node \
             is deferred (v1); express object-side facts in a separate triple"
        )));
    }

    // Find the annotation block. Both keys are accepted; only one is
    // permitted.
    let ann_block = match (nested_map.get(ANNOTATION_KEY), nested_map.get(EDGE_KEY)) {
        (Some(_), Some(_)) => {
            return Err(ParseError::InvalidWhere(
                "edge annotation: cannot specify both @annotation and @edge on the same object"
                    .to_string(),
            ));
        }
        (Some(v), None) | (None, Some(v)) => v,
        (None, None) => {
            unreachable!("caller ensured an annotation key is present");
        }
    };

    let JsonValue::Object(ann_map) = ann_block else {
        return Err(ParseError::InvalidWhere(format!(
            "{ANNOTATION_KEY} value must be a JSON object (annotation node-map)"
        )));
    };

    // Annotation subject: explicit @id (or aliased @id) or synthetic
    // variable. We mint the synthetic name from `nested_counter` so
    // it shares the same namespace and doesn't collide.
    let annotation = if let Some(id_val) = ann_map.get("@id").or_else(|| ann_map.get(id_key)) {
        parse_subject(id_val, ctx.ctx)?
    } else {
        let var_name = format!("?__ann_n{}", *ctx.nested_counter);
        *ctx.nested_counter += 1;
        UnresolvedTerm::var(&var_name)
    };

    // Body patterns: the annotation block's properties (other than
    // @id / @context). Annotation-of-annotation is deferred.
    let body = parse_annotation_body(
        ann_map,
        &annotation,
        ctx.ctx,
        ctx.nested_counter,
        ctx.object_var_parsing,
        /* skip_keys */ &[],
    )?;

    query.patterns.push(UnresolvedPattern::EdgeAnnotation {
        edge,
        annotation,
        body,
    });
    Ok(())
}

/// Lower a JSON-LD-star edge annotation attached to a literal value-
/// object: `{"@value": ..., ?"@type": ..., ?"@language": ...,
/// "@annotation": {...}}`.
///
/// Mirrors [`parse_edge_annotation`] but threads the literal through
/// `parse_value_object` so the base edge carries an
/// `UnresolvedDatatypeConstraint` derived from the value object's own
/// `@type` or `@language`. Without that constraint,
/// same-lexical literals of different datatypes (or languages) would
/// cross-match annotations through the `f:reifiesObject` lookup.
///
/// The forward direction is the only shape accepted — a reverse-
/// direction literal would put a literal in the subject slot of the
/// reverse triple, which has no meaning in RDF.
fn parse_literal_edge_annotation(
    subject: &UnresolvedTerm,
    predicate: UnresolvedTerm,
    dt_iri: Option<&str>,
    value_obj: &serde_json::Map<String, JsonValue>,
    query: &mut UnresolvedQuery,
    ctx: &mut PropertyParseContext<'_>,
) -> Result<()> {
    if value_obj.contains_key(ANNOTATION_KEY) && value_obj.contains_key(EDGE_KEY) {
        return Err(ParseError::InvalidWhere(
            "edge annotation: cannot specify both @annotation and @edge on the same object"
                .to_string(),
        ));
    }

    // Pull the annotation block out of a clone of the value object so
    // `parse_value_object` doesn't see (and ignore) the annotation
    // key. The remaining keys must be the canonical literal-shape set
    // (`@value`, `@type`, `@language`, plus the existing metadata-bind
    // extensions handled below the annotation path).
    let mut stripped: serde_json::Map<String, JsonValue> = value_obj.clone();
    let ann_block = stripped
        .remove(ANNOTATION_KEY)
        .or_else(|| stripped.remove(EDGE_KEY))
        .ok_or_else(|| {
            ParseError::InvalidWhere(
                "literal edge annotation: caller guaranteed annotation key presence".to_string(),
            )
        })?;

    // Whitelist the remaining keys to the canonical JSON-LD literal
    // shape. `parse_value_object` is permissive — it recognizes
    // known keys (`@value`, `@type`, `@language`, plus aliases) and
    // silently ignores stray keys. The ref-object annotation path
    // rejects extra properties alongside `@annotation` as a deferred
    // shape; mirror that strictness here so a query like
    // `{"@value": "Alice", "ex:other": "?x", "@annotation": ...}`
    // doesn't appear to parse while dropping `ex:other`.
    //
    // The metadata-binding extensions (`@t`, `@op`, plus variable-
    // valued `@type`/`@language`) are rejected separately after
    // `parse_value_object` runs — they live outside the literal
    // shape and need a different downstream rejection because they
    // affect query semantics, not just structure.
    for k in stripped.keys() {
        let allowed = matches!(
            k.as_str(),
            "@value"
                | "value"
                | "@type"
                | "type"
                | "@language"
                | "language"
                | "@direction"
                | "@t"
                | "@op"
        );
        if !allowed {
            return Err(ParseError::InvalidWhere(format!(
                "edge annotation: extra property '{k}' alongside @annotation on a literal \
                 value object is deferred (v1); express object-side facts in a separate triple"
            )));
        }
    }

    let parsed = parse_value_object(&stripped, ctx.ctx, ctx.object_var_parsing)?;

    // The metadata-binding extensions (`@type: "?var"`, `@language:
    // "?var"`, `@t`, `@op`) attach BIND / FILTER patterns alongside
    // the literal in the non-annotation path. Combining them with
    // `@annotation` would require routing both into a single
    // `Pattern::EdgeAnnotation` while keeping the BIND/FILTER scoped
    // to the base edge — a shape that hasn't been designed yet.
    // Reject explicitly so users get a clear error rather than
    // silently unbound metadata vars.
    if parsed.dt_var.is_some()
        || parsed.lang_var.is_some()
        || parsed.t_var.is_some()
        || parsed.op_var.is_some()
    {
        return Err(ParseError::InvalidWhere(
            "edge annotation on a literal value object cannot also use metadata-binding \
             extensions (@type / @language variables, @t, @op) in the same value object; \
             split these into a separate triple"
                .to_string(),
        ));
    }

    let object = parsed.term;
    let pattern_dtc = value_object_dtc(parsed.dtc, &object, dt_iri);

    let mut edge = UnresolvedTriplePattern::new(subject.clone(), predicate, object);
    edge.dtc = pattern_dtc;

    let JsonValue::Object(ann_map) = &ann_block else {
        return Err(ParseError::InvalidWhere(format!(
            "{ANNOTATION_KEY} value must be a JSON object (annotation node-map)"
        )));
    };

    let id_key = ctx.ctx.context.id_key.as_str();
    let annotation = if let Some(id_val) = ann_map.get("@id").or_else(|| ann_map.get(id_key)) {
        parse_subject(id_val, ctx.ctx)?
    } else {
        let var_name = format!("?__ann_n{}", *ctx.nested_counter);
        *ctx.nested_counter += 1;
        UnresolvedTerm::var(&var_name)
    };

    let body = parse_annotation_body(
        ann_map,
        &annotation,
        ctx.ctx,
        ctx.nested_counter,
        ctx.object_var_parsing,
        /* skip_keys */ &[],
    )?;

    query.patterns.push(UnresolvedPattern::EdgeAnnotation {
        edge,
        annotation,
        body,
    });
    Ok(())
}

/// Lower a node-map describing one triple (an `@reifies` value, or a
/// triple-term value's `@id`) to its pattern; its object may be a triple
/// term.
///
/// Reuses the regular `parse_node_map` machinery via a buffer, then
/// asserts the result is exactly one triple. `what` names the form in
/// errors.
fn parse_reifies_edge(
    value: &JsonValue,
    what: &str,
    ctx: &JsonLdParseCtx,
    subject_counter: &mut u32,
    nested_counter: &mut u32,
    object_var_parsing: bool,
) -> Result<UnresolvedTermPattern> {
    let JsonValue::Object(rmap) = value else {
        return Err(ParseError::InvalidWhere(format!(
            "{what} must be a node-map describing the base triple"
        )));
    };

    let mut buffer = UnresolvedQuery::new(ctx.context.clone());
    parse_node_map(
        rmap,
        ctx,
        &mut buffer,
        subject_counter,
        nested_counter,
        object_var_parsing,
    )?;

    if buffer.patterns.len() != 1 {
        return Err(ParseError::InvalidWhere(format!(
            "{what} must describe exactly one base triple (got {} patterns); \
             multi-triple reifiers are deferred to v2",
            buffer.patterns.len()
        )));
    }

    match buffer.patterns.into_iter().next().unwrap() {
        UnresolvedPattern::Triple(tp) => Ok(tp.into()),
        UnresolvedPattern::TripleTermValue {
            subject,
            predicate,
            term,
        } => Ok(UnresolvedTermPattern {
            s: subject,
            p: predicate,
            o: UnresolvedTermObject::Term(Box::new(term)),
        }),
        _ => Err(ParseError::InvalidWhere(format!(
            "{what} must describe a basic triple pattern; \
             property paths, lists, and other shapes are deferred to v2"
        ))),
    }
}

/// Parse the body of an annotation node-map (the properties other than
/// the structural `@`-keywords) into a flat `Vec<UnresolvedPattern>`.
///
/// Skips `@id`, `@context`, and any keys in `skip_keys`. Rejects
/// re-annotation (`@annotation`/`@edge` on the body subject) and
/// nested `@reifies` for v1.
fn parse_annotation_body(
    map: &serde_json::Map<String, JsonValue>,
    body_subject: &UnresolvedTerm,
    ctx: &JsonLdParseCtx,
    nested_counter: &mut u32,
    object_var_parsing: bool,
    skip_keys: &[&str],
) -> Result<Vec<UnresolvedPattern>> {
    let mut buffer = UnresolvedQuery::new(ctx.context.clone());
    let id_key = ctx.context.id_key.as_str();

    for (key, value) in map {
        if key == "@id" || key == id_key || key == "@context" || skip_keys.iter().any(|k| k == key)
        {
            continue;
        }
        if is_annotation_key(key) {
            return Err(ParseError::InvalidWhere(format!(
                "{key} on an annotation body is deferred (v1); \
                 annotation-of-annotation is not supported yet"
            )));
        }
        if key == REIFIES_KEY {
            return Err(ParseError::InvalidWhere(
                "@reifies inside an annotation body is not supported (v1); \
                 nested triple-term values are deferred to v2"
                    .to_string(),
            ));
        }
        // Reject annotation keywords nested anywhere inside a property's
        // value as well — annotation-of-annotation and triple-term values
        // are both deferred. Surface a clear error before lowering tries
        // to recurse.
        scan_for_deferred_annotation_keywords(value)?;
        if key == "@type"
            || key == "type"
            || Some(key.as_str()) == ctx.context.type_key.as_str().into()
        {
            parse_type_property(value, body_subject, ctx, &mut buffer, object_var_parsing)?;
            continue;
        }

        let mut prop_ctx = PropertyParseContext {
            ctx,
            nested_counter,
            object_var_parsing,
        };
        parse_property(key, value, body_subject, &mut buffer, &mut prop_ctx)?;
    }

    Ok(buffer.patterns)
}

/// Recursively scan `value` for `@annotation` / `@edge` / `@reifies`
/// keys. Used inside annotation-body parsing to reject deferred shapes
/// (annotation-of-annotation, nested triple-term values).
fn scan_for_deferred_annotation_keywords(value: &JsonValue) -> Result<()> {
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map {
                if is_annotation_key(k) {
                    return Err(ParseError::InvalidWhere(format!(
                        "{k} nested inside an annotation body is deferred (v1); \
                         annotation-of-annotation is not supported yet"
                    )));
                }
                if k == REIFIES_KEY {
                    return Err(ParseError::InvalidWhere(
                        "@reifies nested inside an annotation body is not supported (v1); \
                         nested triple-term values are deferred to v2"
                            .to_string(),
                    ));
                }
                scan_for_deferred_annotation_keywords(v)?;
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                scan_for_deferred_annotation_keywords(item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Parsed value object result
struct ParsedValueObject {
    /// The parsed term (value or variable)
    term: UnresolvedTerm,
    /// Constant datatype or language-tag constraint (mutually exclusive by construction)
    dtc: Option<UnresolvedDatatypeConstraint>,
    /// Language variable (if @language is "?var")
    lang_var: Option<Arc<str>>,
    /// Datatype variable (if @type is "?var")
    dt_var: Option<Arc<str>>,
    /// Transaction time variable (if @t is "?var")
    t_var: Option<Arc<str>>,
    /// Operation annotation for history queries — either a variable
    /// binding or a boolean constant filter (`true` = assert,
    /// `false` = retract).
    op_var: Option<OpAnnotation>,
}

/// A value object's datatype constraint. A constant `@value` is taken as
/// written, as a transaction writes it: JSON-LD gives a term's `@type` only
/// to a bare value. A variable stands where a bare value would, so it keeps
/// the term's datatype, as `"?v"` does.
fn value_object_dtc(
    explicit: Option<UnresolvedDatatypeConstraint>,
    object: &UnresolvedTerm,
    term_dt: Option<&str>,
) -> Option<UnresolvedDatatypeConstraint> {
    explicit.or_else(|| {
        term_dt
            .filter(|_| object.is_var())
            .map(|iri| UnresolvedDatatypeConstraint::Explicit(Arc::from(iri)))
    })
}

/// `@op` annotation parsed from a value object.
///
/// `Variable` produces a `BIND(op(?v) AS ?out)`; `Constant` produces a
/// `FILTER(op(?v) = <bool>)`. The on-disk `Flake.op` is a boolean, so
/// the user-facing surface mirrors that — assert is `true`, retract is
/// `false`.
#[derive(Debug, Clone)]
enum OpAnnotation {
    Variable(Arc<str>),
    Constant(bool),
}

fn parse_value_object(
    obj: &serde_json::Map<String, JsonValue>,
    ctx: &JsonLdParseCtx,
    object_var_parsing: bool,
) -> Result<ParsedValueObject> {
    let value_val = obj
        .get("@value")
        .ok_or_else(|| ParseError::InvalidWhere("value object must contain @value".to_string()))?;

    // Optional @type - can be a constant IRI or a variable like "?type"
    let explicit_dt_raw: Option<Arc<str>> =
        obj.get("@type").and_then(|t| t.as_str()).map(Arc::from);

    let (explicit_dt, explicit_dt_var): (Option<Arc<str>>, Option<Arc<str>>) =
        if let Some(ref dt) = explicit_dt_raw {
            if is_variable(dt) {
                // @type is a variable like "?type" - we'll bind it with DATATYPE() function
                (None, Some(dt.clone()))
            } else if dt.as_ref() == "@id" {
                (Some(Arc::from("@id")), None)
            } else {
                // @type is a constant IRI: the literal matches that datatype only
                let expanded = ctx.expand_type(dt)?;
                (Some(Arc::from(expanded.as_str())), None)
            }
        } else {
            (None, None)
        };

    // Optional @language (can be a constant string or a variable like "?lang")
    let explicit_lang: Option<Arc<str>> =
        obj.get("@language").and_then(|l| l.as_str()).map(Arc::from);

    // Split @language into constant vs variable
    let (constant_lang, lang_var): (Option<Arc<str>>, Option<Arc<str>>) = match explicit_lang {
        Some(ref l) if is_variable(l) => (None, Some(l.clone())),
        other => (other, None),
    };

    // `@direction` joins the language tag, as a transaction stores it; with
    // no language it is dropped there, so it is here.
    let constant_lang = if let Some(d) = obj.get("@direction") {
        let direction = Direction::parse(d).map_err(|e| ParseError::InvalidWhere(e.to_string()))?;
        if explicit_dt.is_some() && direction != Direction::Clear {
            return Err(ParseError::InvalidWhere(
                "a value object with @type cannot have a base direction".into(),
            ));
        }
        constant_lang
            .map(|lang| Arc::from(Direction::language_tag(&lang, Some(direction)).as_ref()))
    } else {
        constant_lang
    };

    // Validate: a value object cannot have both a constant non-langString @type and
    // any @language (constant or variable). Per JSON-LD spec §9.5 / RDF 1.1, @type
    // and @language are mutually exclusive. A constant @type of rdf:langString is
    // allowed with @language since it's redundant but not contradictory.
    if let Some(ref dt) = explicit_dt {
        let has_any_lang = constant_lang.is_some() || lang_var.is_some();
        if has_any_lang && dt.as_ref() != fluree_vocab::rdf::LANG_STRING {
            return Err(ParseError::InvalidWhere(
                "a value object cannot have both @type and @language; \
                 use @type for typed literals or @language for language-tagged strings"
                    .to_string(),
            ));
        }
    }

    // Build the combined datatype constraint from constant @type / @language.
    // @language takes precedence (LangTag implies rdf:langString).
    let dtc = constant_lang
        .map(UnresolvedDatatypeConstraint::LangTag)
        .or_else(|| {
            explicit_dt
                .clone()
                .map(UnresolvedDatatypeConstraint::Explicit)
        });

    // Optional @t - Fluree-specific transaction time binding (must be a variable like "?t")
    let explicit_t_var: Option<Arc<str>> = if let Some(t_val) = obj.get("@t") {
        let t_str = t_val.as_str().ok_or_else(|| {
            ParseError::InvalidWhere("@t must be a string variable (e.g., \"?t\")".to_string())
        })?;
        if is_variable(t_str) {
            Some(Arc::from(t_str))
        } else {
            return Err(ParseError::InvalidWhere(
                "@t must be a variable (e.g., \"?t\"), not a constant value".to_string(),
            ));
        }
    } else {
        None
    };

    // Optional @op - Fluree-specific operation binding for history queries.
    // Variable form (`"?op"`) creates a BIND that binds to a boolean
    // (`true` = assert, `false` = retract); constant form (`true` or
    // `false`) creates a FILTER selecting only matching events.
    let explicit_op_var: Option<OpAnnotation> = if let Some(op_val) = obj.get("@op") {
        match op_val {
            JsonValue::String(s) if is_variable(s) => {
                Some(OpAnnotation::Variable(Arc::from(s.as_str())))
            }
            JsonValue::Bool(b) => Some(OpAnnotation::Constant(*b)),
            _ => {
                return Err(ParseError::InvalidWhere(
                    "@op must be a variable (e.g., \"?op\") or a boolean constant (true = assert, false = retract)"
                        .to_string(),
                ));
            }
        }
    } else {
        None
    };

    // If @type is @id, treat @value as IRI/ref. Both `@t` and `@op` are
    // permitted here: ref-valued object bindings carry the same history
    // metadata as literals (see `Binding::Sid { t, op }`), so the
    // parser-generated `BIND(t(?v) AS ?t)` / `BIND(op(?v) AS ?op)`
    // resolve uniformly.
    if matches!(explicit_dt.as_deref(), Some("@id")) {
        let s = value_val.as_str().ok_or_else(|| {
            ParseError::InvalidWhere("@value must be a string when @type is @id".to_string())
        })?;
        return Ok(ParsedValueObject {
            term: parse_object_value(s, ctx, object_var_parsing)?,
            dtc: None,
            lang_var: None,
            dt_var: None,
            t_var: explicit_t_var,
            op_var: explicit_op_var,
        });
    }

    // Otherwise parse @value as a literal (or a variable string like "?x")
    let term = match value_val {
        JsonValue::String(s) => {
            if is_variable(s) {
                UnresolvedTerm::var(s)
            } else {
                UnresolvedTerm::string(s)
            }
        }
        JsonValue::Number(n) => {
            if let Some(i) = fluree_graph_ir::json_integer(n) {
                UnresolvedTerm::long(i)
            } else if let Some(f) = n.as_f64() {
                UnresolvedTerm::double(f)
            } else {
                return Err(ParseError::InvalidWhere(format!(
                    "Unsupported number type in @value: {n}"
                )));
            }
        }
        JsonValue::Bool(b) => UnresolvedTerm::boolean(*b),
        JsonValue::Array(items) => UnresolvedTerm::Literal(super::values::parse_vector_literal(
            items,
            explicit_dt.as_deref(),
        )?),
        _ => {
            return Err(ParseError::InvalidWhere(
                "@value must be a string, number, bool, or array (vector)".to_string(),
            ))
        }
    };

    Ok(ParsedValueObject {
        term,
        dtc,
        lang_var,
        dt_var: explicit_dt_var,
        t_var: explicit_t_var,
        op_var: explicit_op_var,
    })
}

/// Parse a nested node-map (object value in a property)
///
/// This is similar to `parse_node_map` but uses an already-determined subject
/// (the nested subject variable generated by the parent property).
fn parse_nested_node_map(
    map: &serde_json::Map<String, JsonValue>,
    subject: &UnresolvedTerm,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
    nested_counter: &mut u32,
    object_var_parsing: bool,
) -> Result<()> {
    let context = &ctx.context;

    // A nested node's own `@graph` selects the graph its patterns match in,
    // as a nested selector scopes a node in an insert or delete. The edge to
    // it stays in the enclosing node's graph.
    if in_node_graph(map, ctx, query, |inner_map, query| {
        parse_nested_node_map(
            inner_map,
            subject,
            ctx,
            query,
            nested_counter,
            object_var_parsing,
        )
    })? {
        return Ok(());
    }

    // Check for explicit @id in nested object - it overrides the generated subject
    let actual_subject = if let Some(id_val) = map.get("@id") {
        parse_subject(id_val, ctx)?
    } else {
        subject.clone()
    };

    // Process each property in the nested node-map
    for (key, value) in map {
        // Skip @id (already processed)
        if key == "@id" {
            continue;
        }

        // Nested @context is not supported
        if key == "@context" || key == "context" {
            return Err(ParseError::InvalidWhere(
                "nested @context in where clause is not supported; define context at the query root"
                    .to_string(),
            ));
        }

        // Handle @type specially
        if key == "@type" || key == "type" || Some(key.as_str()) == context.type_key.as_str().into()
        {
            parse_type_property(value, &actual_subject, ctx, query, object_var_parsing)?;
            continue;
        }

        // Regular property (may be recursively nested)
        let mut prop_ctx = PropertyParseContext {
            ctx,
            nested_counter,
            object_var_parsing,
        };
        parse_property(key, value, &actual_subject, query, &mut prop_ctx)?;
    }

    Ok(())
}

/// Parse an object value (string that might be a variable or IRI)
/// A `@type` value: a variable, or the class IRI resolved as the expander
/// resolves a `@type` on write.
fn parse_type_value(
    s: &str,
    ctx: &JsonLdParseCtx,
    object_var_parsing: bool,
) -> Result<UnresolvedTerm> {
    if is_variable(s) {
        return Ok(if object_var_parsing {
            UnresolvedTerm::var(s)
        } else {
            UnresolvedTerm::string(s)
        });
    }
    Ok(UnresolvedTerm::iri(ctx.expand_type(s)?))
}

fn parse_object_value(
    s: &str,
    ctx: &JsonLdParseCtx,
    object_var_parsing: bool,
) -> Result<UnresolvedTerm> {
    if is_variable(s) {
        if object_var_parsing {
            Ok(UnresolvedTerm::var(s))
        } else {
            Ok(UnresolvedTerm::string(s))
        }
    } else {
        // A reference, resolved as an `@id`.
        let (expanded, _) = ctx.expand_id(s)?;
        Ok(UnresolvedTerm::iri(expanded))
    }
}

/// How a property's string value is read.
#[derive(Clone, Copy)]
enum StringValue {
    Literal,
    /// A reference under a term typed `@id`: resolved as an `@id`, against
    /// `@base`.
    Id,
    /// A reference under a term typed `@vocab`, or a class: resolved as a
    /// `@type`, against `@vocab` and otherwise `@base`.
    Vocab,
}

/// Parse a JSON value to an UnresolvedTerm
fn parse_json_value(
    value: &JsonValue,
    string_value: StringValue,
    ctx: &JsonLdParseCtx,
    object_var_parsing: bool,
) -> Result<UnresolvedTerm> {
    match value {
        JsonValue::String(s) => {
            if is_variable(s) {
                if object_var_parsing {
                    Ok(UnresolvedTerm::var(s))
                } else {
                    Ok(UnresolvedTerm::string(s))
                }
            } else {
                match string_value {
                    StringValue::Literal => Ok(UnresolvedTerm::string(s)),
                    StringValue::Id => Ok(UnresolvedTerm::iri(ctx.expand_id(s)?.0)),
                    StringValue::Vocab => Ok(UnresolvedTerm::iri(ctx.expand_type(s)?)),
                }
            }
        }
        JsonValue::Number(n) => {
            if let Some(i) = fluree_graph_ir::json_integer(n) {
                Ok(UnresolvedTerm::long(i))
            } else if let Some(f) = n.as_f64() {
                Ok(UnresolvedTerm::double(f))
            } else {
                Err(ParseError::InvalidWhere(format!(
                    "Unsupported number type: {n}"
                )))
            }
        }
        JsonValue::Bool(b) => Ok(UnresolvedTerm::boolean(*b)),
        JsonValue::Null => Err(ParseError::InvalidWhere(
            "null values not supported in where clause".to_string(),
        )),
        JsonValue::Object(map) => {
            if let Some(var_val) = map.get("@variable") {
                let var = var_val.as_str().ok_or_else(|| {
                    ParseError::InvalidWhere("@variable must be a string".to_string())
                })?;
                if !is_variable(var) {
                    return Err(ParseError::InvalidWhere(
                        "@variable value must start with '?'".to_string(),
                    ));
                }
                return Ok(UnresolvedTerm::var(var));
            }
            // Phase 2+: nested objects for property paths
            Err(ParseError::InvalidWhere(
                "Nested objects not yet supported (Phase 2)".to_string(),
            ))
        }
        JsonValue::Array(_) => {
            // Could be used for values lists in future
            Err(ParseError::InvalidWhere(
                "Arrays in property values not yet supported".to_string(),
            ))
        }
    }
}

/// Parse a property path pattern from a `@path` alias.
///
/// The path expression was already parsed during `@context` extraction.
/// Here we parse the object value (must be a variable or IRI) and emit
/// an `UnresolvedPattern::Path` pattern.
fn parse_path_alias_usage(
    path_expr: &UnresolvedPathExpr,
    value: &JsonValue,
    subject: &UnresolvedTerm,
    ctx: &JsonLdParseCtx,
    query: &mut UnresolvedQuery,
) -> Result<()> {
    // Parse the object value - must be a variable or IRI, not a literal
    let object = match value {
        JsonValue::String(s) => {
            if is_variable(s) {
                UnresolvedTerm::var(s)
            } else {
                // Treat as IRI reference (property paths traverse refs)
                let (expanded, _) = ctx.expand_id(s)?;
                UnresolvedTerm::iri(expanded)
            }
        }
        JsonValue::Object(map) => {
            // Support {"@id":"ex:foo"}
            let id_val = map.get("@id").ok_or_else(|| {
                ParseError::InvalidWhere(
                    "Property path object must be a variable or IRI".to_string(),
                )
            })?;
            let id_str = id_val.as_str().ok_or_else(|| {
                ParseError::InvalidWhere(
                    "Property path object must be a variable or IRI".to_string(),
                )
            })?;
            if is_variable(id_str) {
                UnresolvedTerm::var(id_str)
            } else {
                let (expanded, _) = ctx.expand_id(id_str)?;
                UnresolvedTerm::iri(expanded)
            }
        }
        _ => {
            return Err(ParseError::InvalidWhere(
                "Property path object must be a variable or IRI".to_string(),
            ));
        }
    };

    query.patterns.push(UnresolvedPattern::Path {
        subject: subject.clone(),
        path: path_expr.clone(),
        object,
    });

    Ok(())
}
