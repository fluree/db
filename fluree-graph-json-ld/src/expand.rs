use crate::context::{Container, ContextEntry, Direction, ParsedContext, TypeValue};
use crate::error::{JsonLdError, Result};
use crate::iri::{self, UnresolvedIriDisposition};
use serde_json::{json, Map, Value as JsonValue};
use std::borrow::Cow;

/// Check if a value is a variable (starts with ?)
fn is_variable(s: &str) -> bool {
    s.starts_with('?')
}

/// Attempts exact match with a compact-iri in context.
/// Returns (full_iri, context_entry) if successful.
fn match_exact(compact_iri: &str, context: &ParsedContext) -> Option<(String, ContextEntry)> {
    context.get(compact_iri).map(|entry| {
        let iri = entry
            .id
            .clone()
            .or_else(|| entry.reverse.clone())
            .unwrap_or_else(|| compact_iri.to_string());
        (iri, entry.clone())
    })
}

/// Attempts prefix match with a compact-iri.
/// Returns (full_iri, context_entry) if successful.
fn match_prefix(compact_iri: &str, context: &ParsedContext) -> Option<(String, ContextEntry)> {
    let (prefix, suffix) = iri::split_prefix(compact_iri)?;
    if prefix == "_" {
        return None;
    }
    let namespace = context.get(prefix)?.prefix_iri()?;
    // A prefix supplies only the namespace. Coercions and containers belong
    // to the property itself, not the prefix used to spell it.
    Some((format!("{namespace}{suffix}"), ContextEntry::default()))
}

/// Uses default vocab/base if compact-iri doesn't look like an IRI.
/// Returns (full_iri, context_entry) if successful.
fn match_default(
    compact_iri: &str,
    context: &ParsedContext,
    vocab: bool,
) -> Option<(String, ContextEntry)> {
    if is_variable(compact_iri) {
        return Some((compact_iri.to_string(), ContextEntry::default()));
    }

    let default_match = if vocab {
        context.vocab.as_ref()
    } else {
        context.base.as_ref()
    };

    default_match.and_then(|default| {
        if !iri::any_iri(compact_iri) && !compact_iri.starts_with('@') {
            // A term is `@vocab` joined to the term; a reference resolves
            // against `@base` (RFC 3986), as Turtle's do.
            let full_iri = if vocab {
                format!("{default}{compact_iri}")
            } else {
                if context.reject_unmapped_terms && !iri::valid_reference(compact_iri) {
                    return None;
                }
                fluree_vocab::iri::resolve_iri(default, compact_iri)
            };
            Some((
                full_iri.clone(),
                ContextEntry {
                    id: Some(full_iri),
                    ..Default::default()
                },
            ))
        } else {
            None
        }
    })
}

/// Expand details: returns (expanded_iri, context_entry)
/// If vocab is true, uses @vocab for properties/classes.
/// If vocab is false, uses @base for @id values.
pub fn details(
    compact_iri: &str,
    context: &ParsedContext,
    vocab: bool,
) -> (String, Option<ContextEntry>) {
    // Try exact match first
    if let Some((iri, entry)) = match_exact(compact_iri, context) {
        return (iri, Some(entry));
    }

    // Try prefix match
    if let Some((iri, entry)) = match_prefix(compact_iri, context) {
        return (iri, Some(entry));
    }

    // Try default vocab/base
    if let Some((iri, entry)) = match_default(compact_iri, context, vocab) {
        return (iri, Some(entry));
    }

    // No match - return as-is
    if compact_iri.starts_with('@') {
        (
            compact_iri.to_string(),
            Some(ContextEntry {
                id: Some(compact_iri.to_string()),
                ..Default::default()
            }),
        )
    } else {
        (compact_iri.to_string(), None)
    }
}

/// Expand a single IRI
pub fn iri(compact_iri: &str, context: &ParsedContext, vocab: bool) -> String {
    details(compact_iri, context, vocab).0
}

/// Reject an unresolved IRI if it looks like a compact IRI with a missing
/// prefix, naming the fix when `context` defines the prefix as a term that
/// is not one.
fn guard_unresolved(value: &str, context: &ParsedContext) -> Result<()> {
    if let UnresolvedIriDisposition::RejectLikelyCompact { prefix } =
        iri::check_unresolved_iri(value)
    {
        let value = value.to_string();
        Err(if context.get(&prefix).is_some() {
            JsonLdError::NotAPrefix { value, prefix }
        } else {
            JsonLdError::UnresolvedCompactIri { value, prefix }
        })
    } else {
        Ok(())
    }
}

/// Like [`details`] but rejects unresolved compact-looking IRIs.
///
/// Use this at JSON-LD boundaries where every IRI position should either
/// resolve through `@context` or be a recognisable absolute IRI.
pub fn details_checked(
    compact_iri: &str,
    context: &ParsedContext,
    vocab: bool,
) -> Result<(String, Option<ContextEntry>)> {
    let result = details(compact_iri, context, vocab);
    if result.1.is_none() {
        guard_unresolved(&result.0, context)?;
    }
    Ok(result)
}

/// Like [`iri`] but rejects unresolved compact-looking IRIs.
pub fn iri_checked(compact_iri: &str, context: &ParsedContext, vocab: bool) -> Result<String> {
    let (expanded, entry) = details(compact_iri, context, vocab);
    if entry.is_none() {
        guard_unresolved(&expanded, context)?;
    }
    Ok(expanded)
}

// ── Internal dispatch: strict=true → checked, strict=false → unchecked ──

/// Check a property or class after normal term and vocabulary resolution.
pub(crate) fn check_mapped_term(written: &str, expanded: &str) -> Result<()> {
    if crate::is_keyword_form(expanded) || is_variable(expanded) || expanded.starts_with("_:") {
        return Ok(());
    }
    if !fluree_vocab::iri::is_absolute_iri(expanded) {
        // A term mapped to an unmapped IRI (a `@reverse` naming one, say):
        // the IRI is what needs defining.
        return Err(if written == expanded {
            JsonLdError::UnmappedTerm {
                term: written.into(),
            }
        } else {
            JsonLdError::UnmappedTermIri {
                term: written.into(),
                iri: expanded.into(),
            }
        });
    }
    iri::validate_absolute(expanded)
}

/// A string that names a node: an `@id`, or a value coerced to one. One in
/// keyword form (`"@ignoreMe"`) names none: JSON-LD drops it, and Fluree
/// refuses it, as it refuses such a key on a node.
pub fn node_reference(s: &str, ctx: &ParsedContext, strict: bool) -> Result<String> {
    if crate::is_keyword_form(s) {
        return Err(JsonLdError::KeywordAsNodeReference {
            value: s.to_string(),
        });
    }
    let expanded = iri_dispatch(s, ctx, false, strict)?;
    if ctx.reject_unmapped_terms && !expanded.starts_with("_:") && !is_variable(&expanded) {
        iri::validate_absolute(&expanded)?;
    }
    Ok(expanded)
}

fn iri_dispatch(s: &str, ctx: &ParsedContext, vocab: bool, strict: bool) -> Result<String> {
    if strict {
        iri_checked(s, ctx, vocab)
    } else {
        Ok(iri(s, ctx, vocab))
    }
}

fn details_dispatch(
    s: &str,
    ctx: &ParsedContext,
    vocab: bool,
    strict: bool,
) -> Result<(String, Option<ContextEntry>)> {
    if strict {
        details_checked(s, ctx, vocab)
    } else {
        Ok(details(s, ctx, vocab))
    }
}

/// `s` resolved as JSON-LD resolves a `@type` value: a term or compact IRI,
/// else relative to `@vocab`, else to `@base`, as an `@id` is.
pub(crate) fn vocab_or_base(
    s: &str,
    ctx: &ParsedContext,
    strict: bool,
) -> Result<(String, Option<ContextEntry>)> {
    let result = resolve_type(s, ctx, strict)?;
    if ctx.reject_unmapped_terms && !result.1.as_ref().is_some_and(|e| e.null_mapping) {
        check_mapped_term(s, &result.0)?;
    }
    Ok(result)
}

fn resolve_type(
    s: &str,
    ctx: &ParsedContext,
    strict: bool,
) -> Result<(String, Option<ContextEntry>)> {
    Ok(match details(s, ctx, true) {
        // No term, prefix or `@vocab` matched, so only `@base` can.
        (expanded, None) => match match_default(s, ctx, false) {
            Some((iri, entry)) => (iri, Some(entry)),
            None => {
                if strict {
                    guard_unresolved(&expanded, ctx)?;
                }
                (expanded, None)
            }
        },
        found => found,
    })
}

/// Resolve an explicit literal datatype. Only the supported value-object
/// shorthands may occupy this position without an absolute IRI.
pub fn literal_datatype(value: &str, ctx: &ParsedContext, strict: bool) -> Result<String> {
    let (iri, entry) = resolve_type(value, ctx, strict || ctx.check_datatype_prefixes)?;
    if ctx.reject_unmapped_terms {
        if entry.is_some_and(|e| e.null_mapping) {
            return Err(JsonLdError::UnmappedTerm { term: value.into() });
        }
        if iri == "@fulltext" {
            return Ok(fluree_vocab::fluree::FULL_TEXT.into());
        }
        if !matches!(iri.as_str(), "@id" | "@json" | "@vector") {
            iri::validate_absolute(&iri)?;
        }
    }
    Ok(iri)
}

fn coerced_datatype(
    value: &str,
    entry: Option<&ContextEntry>,
    ctx: &ParsedContext,
    strict: bool,
) -> Result<JsonValue> {
    if ctx.reject_unmapped_terms {
        if !entry.is_some_and(|term| term.datatype_resolved) {
            return literal_datatype(value, ctx, strict).map(JsonValue::String);
        }
        iri::validate_absolute(value)?;
    }
    Ok(JsonValue::String(value.to_owned()))
}

/// A `@type` value's IRI, or a string a `"@type": "@vocab"` term coerces;
/// `None` for a term defined as `null`, which names no IRI.
fn vocab_value_iri(s: &str, ctx: &ParsedContext, strict: bool) -> Result<Option<String>> {
    let (iri, entry) = vocab_or_base(s, ctx, strict)?;
    Ok((!entry.is_some_and(|e| e.null_mapping)).then_some(iri))
}

/// [`vocab_value_iri`] for a value that names a node: a class, or a string
/// a `"@type": "@vocab"` term coerces. One in keyword form names none, so it
/// is refused, as in `node_reference`.
fn vocab_node_iri(s: &str, ctx: &ParsedContext, strict: bool) -> Result<Option<String>> {
    let iri = vocab_value_iri(s, ctx, strict)?;
    match iri {
        Some(iri) if crate::is_keyword_form(&iri) => {
            Err(JsonLdError::KeywordAsNodeReference { value: iri })
        }
        iri => Ok(iri),
    }
}

/// Detect a context-coerced `@vector` declaration (long or shorthand form).
fn is_vector_type(type_val: Option<&TypeValue>) -> bool {
    matches!(
        type_val,
        Some(TypeValue::Iri(t))
            if t == "@vector" || t == fluree_vocab::fluree::EMBEDDING_VECTOR
    )
}

/// Whether `entry`'s container is a list.
fn has_list_container(entry: Option<&ContextEntry>) -> bool {
    entry
        .and_then(|e| e.container.as_ref())
        .is_some_and(|containers| containers.contains(&Container::List))
}

/// Keep Fluree's unprefixed list/set shorthand unless the active context
/// gives the key its own meaning.
fn is_container_item(
    map: &Map<String, JsonValue>,
    keyword: &str,
    short: &str,
    context: &ParsedContext,
    entry: Option<&ContextEntry>,
) -> bool {
    (map.len() == 1
        || (map.len() == 2 && (map.contains_key("@index") || map.contains_key("index"))))
        && (map.contains_key(keyword)
            || (map.contains_key(short)
                && entry
                    .and_then(|e| e.context.as_ref())
                    .and_then(|ctx| ctx.get(short))
                    .or_else(|| context.get(short))
                    .is_none_or(|term| term.id.as_deref() == Some(keyword))))
}

/// Apply the list container after expansion, so a JSON document stays one member.
fn apply_list_container(values: Vec<JsonValue>, entry: Option<&ContextEntry>) -> Vec<JsonValue> {
    if has_list_container(entry) {
        let mut list = Map::new();
        list.insert("@list".into(), JsonValue::Array(values));
        vec![JsonValue::Object(list)]
    } else {
        values
    }
}

/// Parse a value based on its type and context info. `context` expands the
/// value; `nodes` is the context a node object in it starts from, without a
/// type's scoped context that does not propagate.
fn parse_node_value(
    value: &JsonValue,
    entry: Option<&ContextEntry>,
    context: &ParsedContext,
    nodes: &ParsedContext,
    path: &Path<'_>,
    strict: bool,
) -> Result<Vec<JsonValue>> {
    guard_depth(path)?;
    let type_val = entry.and_then(|e| e.type_.as_ref());
    let id_val = entry.and_then(|e| e.id.as_deref());

    match value {
        // A term typed `@json` makes its whole value one JSON literal,
        // whatever its shape. A string `@value` on a JSON literal is read
        // as an already serialized document, so a string goes in serialized:
        // `"hello"` is the JSON string, not the text `hello`.
        _ if type_val == Some(&TypeValue::Json) => {
            let literal = match value {
                JsonValue::String(_) => JsonValue::String(crate::normalize::normalize(value)),
                _ => value.clone(),
            };
            let mut obj = Map::new();
            obj.insert("@value".to_string(), literal);
            obj.insert("@type".to_string(), json!("@json"));
            Ok(apply_list_container(vec![JsonValue::Object(obj)], entry))
        }

        JsonValue::Null => Ok(vec![]),

        JsonValue::Bool(b) => {
            let mut obj = Map::new();
            obj.insert("@value".to_string(), JsonValue::Bool(*b));
            if let Some(TypeValue::Iri(t)) = type_val {
                obj.insert(
                    "@type".to_string(),
                    coerced_datatype(t, entry, context, strict)?,
                );
            }
            Ok(vec![JsonValue::Object(obj)])
        }

        JsonValue::Number(n) => {
            let mut obj = Map::new();
            obj.insert("@value".to_string(), JsonValue::Number(n.clone()));
            if let Some(TypeValue::Iri(t)) = type_val {
                obj.insert(
                    "@type".to_string(),
                    coerced_datatype(t, entry, context, strict)?,
                );
            }
            Ok(vec![JsonValue::Object(obj)])
        }

        JsonValue::String(s) => {
            // Check for @id or @type expansion
            if id_val == Some("@id") {
                return Ok(vec![JsonValue::String(node_reference(s, context, strict)?)]);
            }
            if id_val == Some("@type") {
                return Ok(vec![JsonValue::String(iri_dispatch(
                    s, context, false, strict,
                )?)]);
            }

            // Check if type is @id (value should be expanded as IRI)
            if type_val == Some(&TypeValue::Id) {
                let mut obj = Map::new();
                obj.insert(
                    "@id".to_string(),
                    JsonValue::String(node_reference(s, context, strict)?),
                );
                return Ok(vec![JsonValue::Object(obj)]);
            }

            if type_val == Some(&TypeValue::Vocab) {
                return Ok(vocab_node_iri(s, context, strict)?
                    .map(|iri| json!({"@id": iri}))
                    .into_iter()
                    .collect());
            }

            let mut obj = Map::new();
            obj.insert("@value".to_string(), JsonValue::String(s.clone()));

            // A term's datatype excludes any language, the default one
            // included; a term's own `@language`, even `null`, overrides
            // the default.
            if let Some(TypeValue::Iri(t)) = type_val {
                obj.insert(
                    "@type".to_string(),
                    coerced_datatype(t, entry, context, strict)?,
                );
            } else if let Some(lang) = context.string_language(entry) {
                obj.insert(
                    "@language".to_string(),
                    JsonValue::String(lang.into_owned()),
                );
            }

            Ok(vec![JsonValue::Object(obj)])
        }

        JsonValue::Array(arr) => {
            // Context-coerced `@vector` (or `f:embeddingVector`) array values
            // expand to ONE value-object whose `@value` is the array — matching
            // the explicit `{"@value": [...], "@type": "@vector"}` form. Without
            // this, the array would be split into N scalar @value objects, each
            // tagged with the vector datatype, which downstream commits as
            // VECTOR_ID flakes pointing at scalar arena handles (storage corruption).
            if is_vector_type(type_val) {
                let mut obj = Map::new();
                obj.insert("@value".to_string(), JsonValue::Array(arr.clone()));
                obj.insert(
                    "@type".to_string(),
                    json!(fluree_vocab::fluree::EMBEDDING_VECTOR),
                );
                return Ok(vec![JsonValue::Object(obj)]);
            }

            let mut results = Vec::new();
            let mut scoped_nodes = None;
            for (i, item) in arr.iter().enumerate() {
                let item_path = path.index(i);

                if let JsonValue::Array(_) = item {
                    // In a list container an array is a list of its own
                    // (JSON-LD 1.1 lists of lists); elsewhere it is refused.
                    if !has_list_container(entry) {
                        return Err(JsonLdError::NestedSequence {
                            idx: item_path.to_vec(),
                        });
                    }
                    results.extend(parse_node_value(
                        item, entry, context, nodes, &item_path, strict,
                    )?);
                    continue;
                }

                match item {
                    JsonValue::Object(map)
                        if !is_container_item(map, "@list", "list", context, entry)
                            && !is_container_item(map, "@set", "set", context, entry) =>
                    {
                        results.push(expand_nested_node(
                            map,
                            entry,
                            context,
                            nodes,
                            &mut scoped_nodes,
                            &item_path,
                            strict,
                        )?);
                    }
                    _ => results.extend(parse_node_value(
                        item, entry, context, nodes, &item_path, strict,
                    )?),
                }
            }

            Ok(apply_list_container(results, entry))
        }

        JsonValue::Object(map) => {
            // Check for @list
            if is_container_item(map, "@list", "list", context, entry) {
                let list_val = map.get("@list").or_else(|| map.get("list")).unwrap();
                let list_path = path.key("@list");
                let mut expanded =
                    parse_node_value(list_val, entry, context, nodes, &list_path, strict)?;
                // A list container wraps the array it expands in a list,
                // which this object already is.
                if has_list_container(entry) && list_val.is_array() {
                    if let [JsonValue::Object(inner)] = expanded.as_slice() {
                        if let Some(JsonValue::Array(items)) = inner.get("@list") {
                            expanded = items.clone();
                        }
                    }
                }
                let mut obj = Map::new();
                obj.insert("@list".to_string(), JsonValue::Array(expanded));
                return Ok(vec![JsonValue::Object(obj)]);
            }

            // Check for @set (flatten it)
            if is_container_item(map, "@set", "set", context, entry) {
                let set_val = map.get("@set").or_else(|| map.get("set")).unwrap();
                return parse_node_value(set_val, entry, context, nodes, &path.key("@set"), strict);
            }

            if entry.and_then(|e| e.container.as_ref()).is_some()
                && (map.contains_key("@value")
                    || (map.contains_key("value") && !context.contains("value")))
            {
                return Ok(vec![expand_nested_node(
                    map, entry, context, nodes, &mut None, path, strict,
                )?]);
            }

            // Check for @container: @language
            if let Some(e) = entry {
                if let Some(ref containers) = e.container {
                    if containers.contains(&Container::Language) {
                        let mut results = Vec::new();
                        for (lang, v) in map {
                            let tag = if lang == "@none"
                                || context.get(lang).and_then(|term| term.id.as_deref())
                                    == Some("@none")
                            {
                                None
                            } else {
                                if context.reject_unmapped_terms {
                                    crate::context::check_language(lang)?;
                                }
                                Some(Direction::language_tag(
                                    lang,
                                    e.direction.or(context.direction),
                                ))
                            };
                            let values = v
                                .as_array()
                                .map(Vec::as_slice)
                                .unwrap_or_else(|| std::slice::from_ref(v));
                            for val in values {
                                let text = match val.as_object() {
                                    Some(obj) => obj
                                        .get("@value")
                                        .or_else(|| obj.get("value"))
                                        .and_then(JsonValue::as_str),
                                    None => val.as_str(),
                                };
                                if let Some(text) = text {
                                    let mut obj = Map::new();
                                    obj.insert("@value".into(), json!(text));
                                    if let Some(lang) = &tag {
                                        obj.insert("@language".into(), json!(lang));
                                    }
                                    results.push(JsonValue::Object(obj));
                                }
                            }
                        }
                        return Ok(results);
                    }
                }
            }

            // `@container: @index`: the keys only index the values, which
            // expand as the property's values.
            if let Some(e) = entry.filter(|e| {
                e.container
                    .as_ref()
                    .is_some_and(|c| c.contains(&Container::Index))
            }) {
                // The keys would become values of the index property;
                // refused rather than dropped.
                if let Some(property) = &e.index {
                    return Err(JsonLdError::InvalidContext {
                        message: format!(
                            "a property-valued @index (\"{property}\") is not supported"
                        ),
                    });
                }
                let unindexed = ContextEntry {
                    container: e.container.as_ref().map(|containers| {
                        containers
                            .iter()
                            .filter(|c| **c != Container::Index)
                            .cloned()
                            .collect()
                    }),
                    ..e.clone()
                };
                let mut results = Vec::new();
                for (index, item) in map {
                    results.extend(parse_node_value(
                        item,
                        Some(&unindexed),
                        context,
                        nodes,
                        &path.key(index),
                        strict,
                    )?);
                }
                return Ok(results);
            }

            Ok(vec![expand_nested_node(
                map, entry, context, nodes, &mut None, path, strict,
            )?])
        }
    }
}

/// A node object a property holds, expanded against `nodes` with the
/// property's scoped context applied. A lone `{"@id": …}` reference stays in
/// `context`, as the expansion algorithm keeps it in the typed node's.
fn expand_nested_node(
    map: &Map<String, JsonValue>,
    entry: Option<&ContextEntry>,
    context: &ParsedContext,
    nodes: &ParsedContext,
    scoped_nodes: &mut Option<ParsedContext>,
    path: &Path<'_>,
    strict: bool,
) -> Result<JsonValue> {
    let with_scoped = |start: &ParsedContext, scoped: &ParsedContext| {
        let mut merged = start.clone();
        apply_scoped_context(&mut merged, scoped);
        merged
    };
    guard_depth(path)?;
    // A type-scoped context still applies to references and value objects.
    let use_active = !std::ptr::eq(context, nodes)
        && ((map.len() == 1 && map.keys().all(|k| k == "@id" || *k == context.id_key))
            || map.contains_key("@value")
            || map.contains_key("value")
            || (context.has_literal_aliases
                && map.keys().any(|k| {
                    context.get(k).and_then(|term| term.id.as_deref()) == Some("@value")
                })));
    let ctx = match (entry.and_then(|e| e.context.as_deref()), use_active) {
        (None, true) => Cow::Borrowed(context),
        (None, false) => Cow::Borrowed(nodes),
        (Some(scoped), true) => Cow::Owned(with_scoped(context, scoped)),
        (Some(scoped), false) => {
            Cow::Borrowed(&*scoped_nodes.get_or_insert_with(|| with_scoped(nodes, scoped)))
        }
    };
    let local;
    let ctx = if let Some(definition) = get_context(map) {
        local = ParsedContext::parse(Some(&ctx), definition)?;
        &local
    } else {
        &*ctx
    };
    let canonical = ctx.canonical_literal_aliases(map)?;
    let members = canonical.as_ref().unwrap_or(map);
    if let Some(val) = members
        .get("@value")
        .or_else(|| members.get("value").filter(|_| !ctx.contains("value")))
    {
        return parse_value_object(val, members, ctx, nodes, path, strict);
    }
    expand_object(map, ctx, path, strict)
}

/// Read the explicit datatype and language of a value object. Transaction
/// metadata and inline VALUES also read these fields outside node expansion.
pub fn literal_members<'a>(
    val: &JsonValue,
    map: &'a Map<String, JsonValue>,
    context: &ParsedContext,
) -> Result<(Option<&'a str>, Option<&'a str>)> {
    let string_member = |key: &'static str, short| -> Result<Option<&str>> {
        match map.get(key).or_else(|| map.get(short)) {
            Some(JsonValue::String(s)) => Ok(Some(s)),
            Some(_) if context.reject_unmapped_terms => Err(JsonLdError::InvalidKeywordValue {
                keyword: key,
                reason: "expected a string in a value object",
            }),
            _ => Ok(None),
        }
    };
    let mut datatype = string_member("@type", "type")?;
    // Aliases of @type are class names on nodes and datatypes here. Only
    // look for one after recognizing a value object in a context with one.
    if context.type_key != "@type" {
        for (key, value) in map {
            if key != "@type"
                && key != "type"
                && context.get(key).and_then(|e| e.id.as_deref()) == Some("@type")
            {
                if datatype.is_some() {
                    return Err(JsonLdError::InvalidKeywordValue {
                        keyword: "@type",
                        reason: "multiple keys expand to the same keyword",
                    });
                }
                datatype = Some(value.as_str().ok_or(JsonLdError::InvalidKeywordValue {
                    keyword: "@type",
                    reason: "expected a datatype IRI string",
                })?);
            }
        }
    }
    let language = string_member("@language", "language")?;
    if let Some(tag) = language {
        if datatype.is_some() {
            return Err(JsonLdError::LanguageWithType);
        }
        if context.reject_unmapped_terms {
            crate::context::check_language(tag)?;
            if !val.is_string() && !val.is_null() {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@language",
                    reason: "a language-tagged value must be a string",
                });
            }
        }
    }
    Ok((datatype, language))
}

/// Parse a @value object
fn parse_value_object(
    val: &JsonValue,
    map: &Map<String, JsonValue>,
    context: &ParsedContext,
    nodes: &ParsedContext,
    path: &Path<'_>,
    strict: bool,
) -> Result<JsonValue> {
    let (datatype, lang) = literal_members(val, map, context)?;
    let type_iri = datatype
        .map(|t| literal_datatype(t, context, strict))
        .transpose()?;
    // A value object typed `@id` gets its own message below, which names
    // its fix: a string IRI.
    if (val.is_array() || val.is_object())
        && type_iri.as_deref() != Some("@id")
        && !holds_structured_value(type_iri.as_deref(), val)
    {
        return Err(JsonLdError::InvalidValueObject {
            at: path.to_json(),
            reason: "a value object whose @value is an array or a map needs its own \
                     \"@type\": \"@json\" (or \"@vector\" for an array); a value object \
                     takes no datatype from its term",
        });
    }
    let direction = map.get("@direction").map(Direction::parse).transpose()?;

    if type_iri.is_some() && direction.is_some_and(|d| d != Direction::Clear) {
        return Err(JsonLdError::InvalidKeywordValue {
            keyword: "@direction",
            reason: "a value object with @type cannot have a base direction",
        });
    }
    // Build result
    let mut obj = Map::new();

    if type_iri.as_deref() == Some("@id") {
        let Some(iri) = val.as_str() else {
            return Err(JsonLdError::InvalidValueObject {
                at: path.to_json(),
                reason: "a value object typed @id names an IRI, so its @value must be a string",
            });
        };
        let iri_val = node_reference(iri, context, strict)?;
        obj.insert("@id".to_string(), JsonValue::String(iri_val));
    } else {
        obj.insert("@value".to_string(), val.clone());

        if let Some(t) = type_iri {
            obj.insert("@type".to_string(), JsonValue::String(t));
        } else if let Some(l) = lang {
            let tag = Direction::language_tag(l, direction);
            obj.insert("@language".to_string(), JsonValue::String(tag.into_owned()));
        }
    }

    // `{"@value": …, "@annotation": {…}}`: the annotation describes a
    // reifier of the triple this value completes, and expands as a node does.
    // `@edge` is a transaction's alias for it, kept under its own name as it
    // is on a node reference.
    for key in ["@annotation", "@edge"] {
        if let Some(annotation) = map.get(key) {
            let expanded = match expand_node_internal(annotation, nodes, &path.key(key), strict)? {
                JsonValue::Array(nodes) => nodes,
                node => vec![node],
            };
            obj.insert(key.to_string(), JsonValue::Array(expanded));
        }
    }
    keep_lifetime_shorthand(map, &mut obj);

    Ok(JsonValue::Object(obj))
}

/// `@ttl` / `@expiresAt`: a transaction's shorthand for the lifetime of the
/// value they are on, kept as written for the transaction to read.
const LIFETIME_KEYS: [&str; 2] = ["@ttl", "@expiresAt"];

fn keep_lifetime_shorthand(map: &Map<String, JsonValue>, result: &mut Map<String, JsonValue>) {
    for key in LIFETIME_KEYS {
        if let Some(value) = map.get(key) {
            result.insert(key.to_string(), value.clone());
        }
    }
}

/// Whether a value object typed `type_iri` may hold `val`, an array or a map:
/// a JSON literal holds either, a vector only an array. Refused here, a map
/// under a vector type fails every reader alike; a bulk import reaches no
/// vector parser to refuse it.
fn holds_structured_value(type_iri: Option<&str>, val: &JsonValue) -> bool {
    match type_iri {
        Some("@json" | fluree_vocab::rdf::JSON) => true,
        Some("@vector" | fluree_vocab::fluree::EMBEDDING_VECTOR) => val.is_array(),
        _ => false,
    }
}

/// Alternate spelling to check when a context aliases the type keyword.
fn type_mapping(context: &ParsedContext) -> Option<&str> {
    if context.type_key == "@type" {
        return None;
    }
    context.get(&context.type_key)?.id.as_deref()
}

/// Parse @type values and return expanded types with potentially updated
/// context, and whether the types' scoped contexts reach the node objects
/// nested in the node: only one marked `"@propagate": true` does.
fn parse_type<'c>(
    node_map: &Map<String, JsonValue>,
    context: &'c ParsedContext,
    type_id: Option<&str>,
    strict: bool,
) -> Result<(Vec<String>, Cow<'c, ParsedContext>, bool)> {
    let type_val = node_map
        .get(&context.type_key)
        .or_else(|| type_id.and_then(|key| node_map.get(key)));

    if let Some(type_val) = type_val {
        // A value object where a node goes is refused later, as no node; its
        // `@type` is a datatype, not a class.
        let resolve = if node_map.contains_key("@value") {
            vocab_value_iri
        } else {
            vocab_node_iri
        };
        let types: Vec<String> = match type_val {
            JsonValue::String(s) => resolve(s, context, strict)?.into_iter().collect(),
            JsonValue::Array(arr) => {
                let mut result = Vec::with_capacity(arr.len());
                for v in arr {
                    if let Some(s) = v.as_str() {
                        result.extend(resolve(s, context, strict)?);
                    } else if context.reject_unmapped_terms {
                        return Err(JsonLdError::InvalidKeywordValue {
                            keyword: "@type",
                            reason: "expected a class IRI string",
                        });
                    }
                }
                result
            }
            _ if context.reject_unmapped_terms => {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@type",
                    reason: "expected a class IRI string or array",
                })
            }
            _ => vec![],
        };

        // Check for type-dependent sub-contexts
        let mut updated_context = Cow::Borrowed(context);
        // Check original (unexpanded) types for sub-context
        let original_types: Vec<&str> = match type_val {
            JsonValue::String(s) => vec![s.as_str()],
            JsonValue::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
            _ => vec![],
        };

        let mut propagates = true;
        for orig_t in original_types {
            if let Some(entry) = context.get(orig_t) {
                if let Some(ref sub_ctx) = entry.context {
                    apply_scoped_context(updated_context.to_mut(), sub_ctx);
                    propagates &= sub_ctx.propagate == Some(true);
                }
            }
        }

        Ok((types, updated_context, propagates))
    } else {
        Ok((vec![], Cow::Borrowed(context), true))
    }
}

/// Apply a scoped (property- or type-scoped) context's terms to the active
/// context. A scoped context is parsed on its own, when its term is defined,
/// so a term IRI it writes as a compact IRI over a prefix it does not define
/// (`{"b": {"@id": "ex:b"}}` under an outer `ex`) is still compact there, and
/// one with no `:` (a relative `@id`, or none, so the term itself) has not
/// met an outer `@vocab`. Its own `@vocab`, if relative, has not either, nor
/// have the terms it named. All are expanded here, against the active context
/// the scoped context applies to, before the scoped terms take effect, as at
/// the top level: left as they are, a key would expand to the compact string,
/// to a relative IRI, or to a plain name under a context that declares a
/// vocabulary.
fn apply_scoped_context(active: &mut ParsedContext, scoped: &ParsedContext) {
    // The scoped `@vocab` as written, and as it reads here.
    let own_vocab = scoped
        .vocab
        .as_deref()
        .map(|written| (written, crate::context::resolve_vocab(active, written)));
    let resolve = |iri: &str| -> Option<String> {
        match iri::split_prefix(iri) {
            Some((prefix, suffix)) => {
                if prefix == "_" || scoped.contains(prefix) {
                    return None;
                }
                let prefix_iri = active.get(prefix)?.prefix_iri()?;
                Some(format!("{prefix_iri}{suffix}"))
            }
            None if !iri.starts_with('@') && !iri::any_iri(iri) => match &own_vocab {
                // Parsing joined the term to the scoped `@vocab` as written.
                Some((written, vocab)) => {
                    let term = iri.strip_prefix(written)?;
                    vocab.as_ref().map(|vocab| format!("{vocab}{term}"))
                }
                None if scoped.vocab_null => None,
                None => active.vocab.as_ref().map(|vocab| format!("{vocab}{iri}")),
            },
            None => None,
        }
    };
    let resolved: Vec<(String, ContextEntry)> = scoped
        .terms
        .iter()
        .map(|(term, entry)| {
            let mut entry = entry.clone();
            if let Some(iri) = entry.id.as_deref().and_then(resolve) {
                if entry.prefix == crate::context::Prefix::Relative && iri::is_absolute(&iri) {
                    entry.prefix = crate::context::Prefix::Enabled;
                }
                entry.id = Some(iri);
            }
            if let Some(iri) = entry.reverse.as_deref().and_then(resolve) {
                entry.reverse = Some(iri);
            }
            if let Some(TypeValue::Iri(datatype)) = &entry.type_ {
                if let Some(iri) = resolve(datatype) {
                    entry.datatype_resolved = iri::is_absolute(&iri);
                    entry.type_ = Some(TypeValue::Iri(iri));
                }
            }
            (term.clone(), entry)
        })
        .collect();
    active.has_literal_aliases |= scoped.has_literal_aliases;
    if scoped.type_key != "@type" {
        active.type_key.clone_from(&scoped.type_key);
    }
    active.terms.extend(resolved);
    if scoped.language.is_some() || scoped.language_null {
        active.language.clone_from(&scoped.language);
        active.language_null = scoped.language_null;
    }
    if scoped.direction.is_some() {
        active.direction = scoped.direction;
    }
    if let Some((_, vocab)) = own_vocab {
        active.vocab = vocab;
    } else if scoped.vocab_null {
        active.vocab = None;
    }
}

/// Get context from node map
fn get_context(node_map: &Map<String, JsonValue>) -> Option<&JsonValue> {
    node_map.get("@context")
}

/// Maximum expansion depth for nested JSON-LD values. Expansion recurses
/// over the value tree through [`expand_node_internal`] and
/// [`parse_node_value`], and while text inputs are already bounded by
/// serde_json's default 128-level deserialization recursion limit, a
/// programmatically built `JsonValue` bypasses that — without this guard,
/// deep nesting would overflow the stack and abort the process (a Rust
/// stack overflow is not catchable).
///
/// This bounds recursion frames, not user-visible nesting levels: `@list`/
/// `@set` container chains add two frames per level and so are refused at
/// ~64 levels rather than 128. See [`guard_depth`].
pub(crate) const MAX_EXPAND_DEPTH: usize = 128;

/// Refuse recursion past [`MAX_EXPAND_DEPTH`]. The [`Path`] gains at least
/// one step on each recursion edge (an array index or property key, directly
/// or in the immediate caller), so its depth bounds the recursion. Both
/// recursion entry points ([`expand_node_internal`] and [`parse_node_value`])
/// call this, so the `@list`/`@set` self-recursion in `parse_node_value` —
/// which never re-enters `expand_node_internal` — is bounded too.
///
/// The bound is on path steps (recursion frames), not user-visible nesting
/// levels, and the two are not the same: a plain node chain adds one step per
/// level, so it reaches `MAX_EXPAND_DEPTH` levels, but each `@list`/`@set`
/// container level adds two (the property key, then the container marker), so
/// container chains are refused at roughly half that — ~64 user-visible levels.
/// A container-chain rejection near 64 is expected, not a bug.
fn guard_depth(path: &Path<'_>) -> Result<()> {
    if path.depth > MAX_EXPAND_DEPTH {
        return Err(JsonLdError::NestingTooDeep);
    }
    Ok(())
}

/// Where expansion is in the document: the array indexes and property keys
/// from the root. Each step borrows its parent, so descending costs no
/// allocation; the steps are collected only to report an error.
struct Path<'a> {
    depth: usize,
    last: Option<(&'a Path<'a>, Step<'a>)>,
}

#[derive(Clone, Copy)]
enum Step<'a> {
    Index(usize),
    Key(&'a str),
}

impl<'a> Path<'a> {
    const ROOT: Path<'static> = Path {
        depth: 0,
        last: None,
    };

    fn index(&'a self, i: usize) -> Path<'a> {
        self.then(Step::Index(i))
    }

    fn key(&'a self, key: &'a str) -> Path<'a> {
        self.then(Step::Key(key))
    }

    fn then(&'a self, step: Step<'a>) -> Path<'a> {
        Path {
            depth: self.depth + 1,
            last: Some((self, step)),
        }
    }

    /// The steps from the root, as JSON values (an index is a number, a key a
    /// string).
    fn to_vec(&self) -> Vec<JsonValue> {
        let mut steps = Vec::with_capacity(self.depth);
        let mut at = self;
        while let Some((parent, step)) = at.last {
            steps.push(match step {
                Step::Index(i) => json!(i),
                Step::Key(k) => json!(k),
            });
            at = parent;
        }
        steps.reverse();
        steps
    }

    /// The steps from the root as a JSON array's text, for a message.
    fn to_json(&self) -> String {
        JsonValue::Array(self.to_vec()).to_string()
    }
}

/// Internal node expansion
fn expand_node_internal(
    node_map: &JsonValue,
    context: &ParsedContext,
    path: &Path<'_>,
    strict: bool,
) -> Result<JsonValue> {
    guard_depth(path)?;
    match node_map {
        JsonValue::Array(arr) => {
            let expanded: Result<Vec<JsonValue>> = arr
                .iter()
                .enumerate()
                .map(|(i, item)| expand_node_internal(item, context, &path.index(i), strict))
                .collect();
            Ok(JsonValue::Array(expanded?))
        }

        JsonValue::Object(map) => {
            let merged_context = match get_context(map) {
                Some(lc) => Cow::Owned(ParsedContext::parse(Some(context), lc)?),
                None => Cow::Borrowed(context),
            };
            expand_object(map, &merged_context, path, strict)
        }

        _ => Ok(node_map.clone()),
    }
}

/// Expand node object `map` against `merged_context`, which already holds the
/// node's own `@context`.
fn expand_object(
    map: &Map<String, JsonValue>,
    merged_context: &ParsedContext,
    path: &Path<'_>,
    strict: bool,
) -> Result<JsonValue> {
    // Parse @type and get updated context
    let type_id = type_mapping(merged_context);
    let (types, context_with_types, propagates) = parse_type(map, merged_context, type_id, strict)?;

    // Build result
    let mut result = Map::new();

    // Add @type if present
    if !types.is_empty() {
        result.insert("@type".to_string(), json!(types));
    }

    // Process other keys
    let keys = NodeKeys {
        context: &context_with_types,
        nodes: if propagates {
            &context_with_types
        } else {
            merged_context
        },
        type_key: &merged_context.type_key,
        type_id,
        strict,
    };
    expand_node_entries(map, &keys, path, false, &mut result)?;

    Ok(JsonValue::Object(result))
}

/// What a node object's entries expand against.
struct NodeKeys<'a> {
    context: &'a ParsedContext,
    /// The context a node object nested in this node starts from: `context`
    /// without a type's scoped context that does not propagate.
    nodes: &'a ParsedContext,
    /// The `@type` key and its alias, handled by [`parse_type`].
    type_key: &'a str,
    type_id: Option<&'a str>,
    strict: bool,
}

/// Expand a node object's entries (every entry but `@context` and the type
/// key) into `result`. `nested` is true for the entries of a `@nest` value,
/// which belong to the enclosing node and so may not name another node or
/// graph.
fn expand_node_entries(
    map: &Map<String, JsonValue>,
    keys: &NodeKeys<'_>,
    path: &Path<'_>,
    nested: bool,
    result: &mut Map<String, JsonValue>,
) -> Result<()> {
    let context = keys.context;
    let strict = keys.strict;
    for (k, v) in map {
        // Skip context and type keys
        if k == "@context" {
            continue;
        }
        if k == keys.type_key || Some(k.as_str()) == keys.type_id {
            continue;
        }
        if LIFETIME_KEYS.contains(&k.as_str()) {
            result.insert(k.clone(), v.clone());
            continue;
        }

        let key_path = path.key(k);

        let (expanded_key, entry) = details_dispatch(k, context, true, strict)?;
        if entry.as_ref().is_some_and(|e| e.null_mapping) {
            continue;
        }

        // Handle @graph: the keyword, an alias of it, or the legacy bare
        // `graph` key when the context does not define `graph` as a property
        // (a defined term is ordinary data).
        if expanded_key == "@graph" || crate::graph_shape::is_graph_key(k, context) {
            if nested {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@nest",
                    reason: "a nested value cannot carry `@graph`",
                });
            }
            let graph_expanded = expand_node_internal(v, keys.nodes, &key_path, strict)?;
            result.insert("@graph".to_string(), graph_expanded);
            continue;
        }

        // Handle @id
        if expanded_key == "@id" || k == "@id" {
            if nested {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@nest",
                    reason: "a nested value belongs to the enclosing node and cannot carry `@id`",
                });
            }
            match v {
                JsonValue::String(s) => {
                    result.insert(
                        "@id".to_string(),
                        JsonValue::String(node_reference(s, context, strict)?),
                    );
                }
                // A triple term, `{"@id": {"@id": s, p: o}}`: the embedded
                // node naming its triple.
                JsonValue::Object(_) => {
                    result.insert(
                        "@id".to_string(),
                        expand_node_internal(v, keys.nodes, &key_path, strict)?,
                    );
                }
                _ if context.reject_unmapped_terms => {
                    return Err(JsonLdError::InvalidKeywordValue {
                        keyword: "@id",
                        reason: "expected an IRI string or a triple term",
                    })
                }
                _ => {}
            }
            continue;
        }

        // `@nest` (JSON-LD 1.1): the value's entries are this node's own
        // entries, recursively.
        if expanded_key == "@nest" {
            expand_nest_value(v, keys, &key_path, result)?;
            continue;
        }

        // `@reverse` (keyword): a map of properties whose values are the
        // subjects of statements that point at this node.
        if expanded_key == "@reverse" {
            if !v.is_object() {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@reverse",
                    reason: "the value must be a map of reverse properties",
                });
            }
            if let JsonValue::Object(props) =
                expand_node_internal(v, keys.nodes, &key_path, strict)?
            {
                for (property, values) in props {
                    if property.starts_with('@') {
                        return Err(JsonLdError::InvalidKeywordValue {
                            keyword: "@reverse",
                            reason: "the value may hold only properties",
                        });
                    }
                    let values = match values {
                        JsonValue::Array(values) => values,
                        other => vec![other],
                    };
                    push_reverse(result, property, values);
                }
            }
            continue;
        }

        if context.reject_unmapped_terms {
            check_mapped_term(k, &expanded_key)?;
        }
        // Expand value
        let expanded_values =
            parse_node_value(v, entry.as_ref(), context, keys.nodes, &key_path, strict)?;

        // A key whose values expand to nothing is dropped — EXCEPT
        // `@list`: `{"@list": []}` is a value, the empty list, which
        // denotes the IRI rdf:nil. Dropping the key here turned
        // `[{"@list": []}]` into `[{}]` — a spurious blank node
        // downstream instead of the rdf:nil triple (issue #1694
        // twin). This branch is how an array-position `{"@list": …}`
        // item expands (it routes through `expand_node_internal`
        // rather than `parse_node_value`'s `@list` arm).
        if !expanded_values.is_empty() || expanded_key == "@list" {
            // A term defined with `@reverse` is a reverse property: its values
            // are the subjects, as with the `@reverse` keyword. (It used to be
            // written forward, inverting the statement.)
            if entry.as_ref().is_some_and(|e| e.reverse.is_some()) {
                push_reverse(result, expanded_key, expanded_values);
                continue;
            }

            // Append to existing or create new
            if let Some(existing) = result.get_mut(&expanded_key) {
                if let JsonValue::Array(arr) = existing {
                    arr.extend(expanded_values);
                }
            } else {
                result.insert(expanded_key, JsonValue::Array(expanded_values));
            }
        }
    }
    Ok(())
}

/// Merge a `@nest` value (a map, or an array of maps) into the enclosing
/// node: its properties and types are the node's own.
fn expand_nest_value(
    value: &JsonValue,
    keys: &NodeKeys<'_>,
    path: &Path<'_>,
    result: &mut Map<String, JsonValue>,
) -> Result<()> {
    guard_depth(path)?;
    let items: Vec<&JsonValue> = match value {
        JsonValue::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    for item in items {
        let nested = match item {
            JsonValue::Object(nested)
                if !["@value", "@list", "@set"]
                    .iter()
                    .any(|k| nested.contains_key(*k)) =>
            {
                nested
            }
            _ => {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword: "@nest",
                    reason: "the value must be a map (or maps) of properties",
                })
            }
        };
        let (types, _, _) = parse_type(
            nested,
            keys.context,
            type_mapping(keys.context),
            keys.strict,
        )?;
        if !types.is_empty() {
            let slot = result
                .entry("@type".to_string())
                .or_insert_with(|| JsonValue::Array(Vec::new()));
            if let JsonValue::Array(existing) = slot {
                existing.extend(types.into_iter().map(JsonValue::String));
            }
        }
        expand_node_entries(nested, keys, path, true, result)?;
    }
    Ok(())
}

/// Add `values` under `property` in the node's `@reverse` map.
fn push_reverse(result: &mut Map<String, JsonValue>, property: String, values: Vec<JsonValue>) {
    let reverse = result
        .entry("@reverse".to_string())
        .or_insert_with(|| JsonValue::Object(Map::new()));
    if let JsonValue::Object(reverse) = reverse {
        match reverse.get_mut(&property) {
            Some(JsonValue::Array(existing)) => existing.extend(values),
            _ => {
                reverse.insert(property, JsonValue::Array(values));
            }
        }
    }
}

/// Shared implementation for node expansion with configurable strictness.
pub(crate) fn node_impl(
    node_map: &JsonValue,
    context: &ParsedContext,
    strict: bool,
) -> Result<JsonValue> {
    match node_map {
        JsonValue::Array(arr) => {
            let expanded: Result<Vec<JsonValue>> = arr
                .iter()
                .enumerate()
                .map(|(i, item)| expand_node_internal(item, context, &Path::ROOT.index(i), strict))
                .collect();
            Ok(JsonValue::Array(expanded?))
        }

        JsonValue::Object(map) => {
            // Envelope form: a top-level `@graph` holding node objects, with no
            // `@id`, is a default-graph wrapper. Expand only the `@graph`
            // contents. Extra top-level keys (txn-meta properties) are handled
            // separately by the transact parser's extract_txn_meta(), so we
            // must not feed the whole envelope into expand_node_internal — that
            // would treat the envelope as a single node and silently drop
            // @graph.
            //
            // The value decides (`graph_shape::is_envelope_graph`, shared with
            // every other reader of `@graph`): with an `@id` the content is a
            // JSON-LD named graph, and a graph *selector* marks a node, not a
            // wrapper. Both expand as a node, which keeps the `@id`, the
            // properties and the `@graph` entry.
            //
            // A legacy bare `graph` key on an object with no `@id` is an
            // envelope too. The transaction paths strip it before expansion
            // (it is a reserved routing key there).
            if let Some(key) = crate::graph_shape::envelope_graph_key(map)? {
                return expand_envelope(map, key, &map[key], context, strict);
            }

            expand_node_internal(node_map, context, &Path::ROOT, strict)
        }

        _ => Ok(node_map.clone()),
    }
}

/// Expand a document whose root context the caller has already parsed:
/// `root` holds the root object's own `@context`, which is not applied again.
/// An array has no root object, so each item applies its own `@context`.
pub(crate) fn root_impl(doc: &JsonValue, root: &ParsedContext, strict: bool) -> Result<JsonValue> {
    let JsonValue::Object(map) = doc else {
        return node_impl(doc, root, strict);
    };
    if let Some(key) = crate::graph_shape::envelope_graph_key(map)? {
        return expand_node_internal(&map[key], root, &Path::ROOT.key(key), strict);
    }
    guard_depth(&Path::ROOT)?;
    expand_object(map, root, &Path::ROOT, strict)
}

/// Expand the contents of an envelope's `@graph` under the envelope's own
/// `@context`.
fn expand_envelope(
    map: &Map<String, JsonValue>,
    graph_key: &str,
    graph: &JsonValue,
    context: &ParsedContext,
    strict: bool,
) -> Result<JsonValue> {
    let merged_context = match get_context(map) {
        Some(lc) => ParsedContext::parse(Some(context), lc)?,
        None => context.clone(),
    };
    expand_node_internal(graph, &merged_context, &Path::ROOT.key(graph_key), strict)
}

/// Expand a JSON-LD node (document).
///
/// Permissive: unresolved compact-looking IRIs pass through silently.
pub fn node(node_map: &JsonValue, context: &ParsedContext) -> Result<JsonValue> {
    node_impl(node_map, context, false)
}

/// Expand a JSON-LD node (document) with strict compact-IRI checking.
///
/// Rejects unresolved compact-looking IRIs (e.g. `ex:Person` when `ex` is
/// not defined in `@context`) at every IRI position. Use this at Fluree's
/// JSON-LD parsing boundaries (queries and transactions).
pub fn node_checked(node_map: &JsonValue, context: &ParsedContext) -> Result<JsonValue> {
    node_impl(node_map, context, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn literal_aliases_follow_the_active_context() {
        let doc = json!({"@context":{
            "@vocab":"urn:ex:", "v":"@value", "lang":"@language",
            "scoped":{"@id":"urn:ex:scoped","@context":{"text":"@value"}},
            "raw":{"@id":"urn:ex:raw","@type":"@json"}, "list":"@value",
            "byIndex":{"@id":"urn:ex:byIndex","@container":"@index"}
        }, "items":[{"v":"one","lang":"en"},{"@value":"deux","lang":"fr"},
                     {"@context":{"v":"urn:ex:field"},"v":"node"}],
           "scoped":{"text":"three","lang":"en"}, "short":{"list":"four"},
           "byIndex":{"@value":"five"},
           "raw":{"v":"keep","lang":"as data"}});
        let result = crate::expand_checked(&doc).unwrap();
        assert_eq!(
            result["urn:ex:items"],
            json!([
                {"@value":"one","@language":"en"},{"@value":"deux","@language":"fr"},
                {"urn:ex:field":[{"@value":"node"}]}
            ])
        );
        assert_eq!(result["urn:ex:short"], json!([{"@value":"four"}]));
        assert_eq!(result["urn:ex:byIndex"], json!([{"@value":"five"}]));
        assert_eq!(
            result["urn:ex:scoped"],
            json!([{"@value":"three","@language":"en"}])
        );
        assert_eq!(
            result["urn:ex:raw"][0]["@value"],
            json!({"v":"keep","lang":"as data"})
        );
        for invalid in [
            json!({"v":"x","@value":"y"}),
            json!({"v":"x","lang":"en","@language":"fr"}),
        ] {
            let bad = json!({"@context":{"v":"@value","lang":"@language"},"urn:ex:p":invalid});
            assert!(matches!(
                crate::expand_checked(&bad),
                Err(JsonLdError::InvalidKeywordValue { .. })
            ));
        }
    }

    #[test]
    fn a_term_that_is_not_a_prefix_is_named_in_the_error() {
        let ctx = ParsedContext::parse(
            None,
            &json!({"ex": {"@id": "http://example.org/"}, "ns": "http://example.org/ns"}),
        )
        .unwrap();
        for value in ["ex:a", "ns:a"] {
            let err = iri_checked(value, &ctx, false).unwrap_err();
            assert!(
                matches!(err, JsonLdError::NotAPrefix { .. }),
                "{value}: {err}"
            );
            assert!(err.to_string().contains("\"@prefix\": true"), "{err}");
        }
        assert!(matches!(
            iri_checked("other:a", &ctx, false).unwrap_err(),
            JsonLdError::UnresolvedCompactIri { .. }
        ));
    }

    #[test]
    fn an_aliased_direction_joins_the_language() {
        let doc = json!({"@context":{
            "@vocab":"urn:ex:", "v":"@value", "l":"@language", "dir":"@direction"
        }, "a":{"v":"x","l":"ar","dir":"rtl"}, "b":{"@value":"y","@language":"he","dir":"rtl"}});
        let result = crate::expand_checked(&doc).unwrap();
        assert_eq!(
            result["urn:ex:a"],
            json!([{"@value":"x","@language":"ar--rtl"}])
        );
        assert_eq!(
            result["urn:ex:b"],
            json!([{"@value":"y","@language":"he--rtl"}])
        );
        let twice = json!({"@context":{"dir":"@direction"},
            "urn:ex:p":{"@value":"x","@language":"ar","dir":"rtl","@direction":"ltr"}});
        assert!(matches!(
            crate::expand_checked(&twice),
            Err(JsonLdError::InvalidKeywordValue { .. })
        ));
    }

    #[test]
    fn none_type_mapping_preserves_native_values_and_language_defaults() {
        let definition =
            json!({"@language":"ar","@direction":"rtl","p":{"@id":"urn:ex:p","@type":"@none"}});
        let context = ParsedContext::parse(None, &definition).unwrap();
        assert_eq!(context.to_json()["p"]["@type"], "@none");
        let doc = json!({"@context":definition, "p":["01",1,true,{"@value":"plain"}]});
        assert_eq!(
            crate::expand_checked(&doc).unwrap()["urn:ex:p"],
            json!([
                {"@value":"01","@language":"ar--rtl"},{"@value":1},{"@value":true},{"@value":"plain"}
            ])
        );
    }

    #[test]
    fn test_expand_iri_exact_match() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "REPLACE": "http://schema.org/Person"
            }),
        )
        .unwrap();

        assert_eq!(iri("schema:name", &ctx, true), "http://schema.org/name");
        assert_eq!(iri("REPLACE", &ctx, true), "http://schema.org/Person");
    }

    #[test]
    fn test_expand_iri_vocab() {
        let ctx = ParsedContext::parse(None, &json!("https://schema.org")).unwrap();

        assert_eq!(iri("name", &ctx, true), "https://schema.org/name");
        // Full IRIs should pass through
        assert_eq!(
            iri("http://example.org/ns#Book", &ctx, true),
            "http://example.org/ns#Book"
        );
    }

    #[test]
    fn test_expand_iri_no_match() {
        let ctx = ParsedContext::parse(None, &json!({"schema": "http://schema.org/"})).unwrap();

        assert_eq!(iri("not:matching", &ctx, true), "not:matching");
    }

    #[test]
    fn test_expand_reverse_iri() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "parent": {"@reverse": "schema:child"}
            }),
        )
        .unwrap();

        let (expanded, entry) = details("parent", &ctx, true);
        assert_eq!(expanded, "http://schema.org/child");
        assert_eq!(
            entry.unwrap().reverse,
            Some("http://schema.org/child".to_string())
        );
    }

    #[test]
    fn test_expand_node_basic() {
        let doc = json!({
            "@context": {
                "ical": "http://www.w3.org/2002/12/cal/ical#",
                "xsd": "http://www.w3.org/2001/XMLSchema#",
                "ical:dtstart": {"@type": "xsd:dateTime"}
            },
            "ical:summary": "Lady Gaga Concert",
            "ical:location": "New Orleans Arena, New Orleans, Louisiana, USA",
            "ical:dtstart": "2011-04-09T20:00:00Z"
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        assert!(obj.contains_key("http://www.w3.org/2002/12/cal/ical#summary"));
        assert!(obj.contains_key("http://www.w3.org/2002/12/cal/ical#dtstart"));

        let dtstart = &obj["http://www.w3.org/2002/12/cal/ical#dtstart"][0];
        assert_eq!(dtstart["@value"], "2011-04-09T20:00:00Z");
        assert_eq!(
            dtstart["@type"],
            "http://www.w3.org/2001/XMLSchema#dateTime"
        );
    }

    #[test]
    fn test_expand_node_with_id_and_type() {
        let doc = json!({
            "@context": "https://schema.org",
            "@id": "https://www.wikidata.org/wiki/Q836821",
            "@type": "Movie",
            "name": "Hitchhiker's Guide to the Galaxy"
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        assert_eq!(obj["@id"], "https://www.wikidata.org/wiki/Q836821");
        // Without external context mapping, https://schema.org stays as https
        assert_eq!(obj["@type"], json!(["https://schema.org/Movie"]));
        assert!(obj.contains_key("https://schema.org/name"));
    }

    /// An empty `@list` survives expansion in every spelling. The
    /// array-position item routes through `expand_node_internal`, whose
    /// drop-empty-keys rule used to strip the `@list` key — `[{"@list": []}]`
    /// expanded to `[{}]`, which downstream stored a spurious blank node
    /// instead of the `rdf:nil` the empty list denotes (issue #1694 twin).
    #[test]
    fn test_expand_empty_list_keeps_list_key() {
        for doc in [
            json!({"@id": "http://example.org/s", "http://example.org/p": {"@list": []}}),
            json!({"@id": "http://example.org/s", "http://example.org/p": [{"@list": []}]}),
        ] {
            let result = node(&doc, &ParsedContext::new()).unwrap();
            let obj = result.as_object().unwrap();
            assert_eq!(
                obj["http://example.org/p"],
                json!([{"@list": []}]),
                "empty @list must expand to itself, not vanish: {result}"
            );
        }
    }

    #[test]
    fn test_expand_list() {
        let doc = json!({
            "@context": {
                "nick": {"@id": "http://xmlns.com/foaf/0.1/nick", "@container": "@list"}
            },
            "@id": "http://example.org/people#joebob",
            "nick": ["joe", "bob", "jaybee"]
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        let nicks = &obj["http://xmlns.com/foaf/0.1/nick"][0];
        assert!(nicks.get("@list").is_some());
        let list = nicks["@list"].as_array().unwrap();
        assert_eq!(list.len(), 3);
    }

    #[test]
    fn test_expand_set_flattens() {
        let doc = json!({
            "@context": {"foaf": "http://xmlns.com/foaf/0.1/"},
            "@id": "http://example.org/people#joebob",
            "foaf:nick": {"@set": ["joe", "bob", "jaybee"]}
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        let nicks = obj["http://xmlns.com/foaf/0.1/nick"].as_array().unwrap();
        assert_eq!(nicks.len(), 3);
        // @set should be flattened (no @set wrapper)
        assert!(nicks[0].get("@value").is_some());
    }

    /// A document whose root context the caller already parsed is expanded
    /// against it without applying its `@context` again: a relative `@base`
    /// applied twice would resolve against itself.
    #[test]
    fn a_parsed_root_context_is_not_applied_again() {
        let initial = ParsedContext {
            base: Some("http://example.org/a/".to_string()),
            ..ParsedContext::new()
        };
        let doc = json!({"@context": {"@base": "b/"}, "@id": "x", "http://example.org/p": 1});
        let root = ParsedContext::parse(Some(&initial), &doc["@context"]).unwrap();
        let once =
            json!({"@id": "http://example.org/a/b/x", "http://example.org/p": [{"@value": 1}]});
        assert_eq!(
            crate::expand_with_root_context(&doc, &root, false).unwrap(),
            once
        );
        assert_eq!(node(&doc, &initial).unwrap(), once);

        let envelope = json!({"@context": {"@base": "b/"}, "@graph": [{"@id": "x", "http://example.org/p": 1}]});
        assert_eq!(
            crate::expand_with_root_context(&envelope, &root, false).unwrap(),
            json!([once])
        );
    }

    /// A `@type` resolves as JSON-LD resolves one: against `@vocab`, else
    /// against `@base` as an `@id` does, else it stays a plain name. A value
    /// object's datatype resolves the same way.
    #[test]
    fn a_type_resolves_against_the_base_without_a_vocab() {
        let doc = json!({
            "@context": {"@base": "http://example.org/doc"},
            "@id": "#alice",
            "@type": ["#Person", "Agent"],
            "http://example.org/p": {"@value": "x", "@type": "#dt"}
        });
        assert_eq!(
            node(&doc, &ParsedContext::new()).unwrap(),
            json!({
                "@id": "http://example.org/doc#alice",
                "@type": ["http://example.org/doc#Person", "http://example.org/Agent"],
                "http://example.org/p": [{"@value": "x", "@type": "http://example.org/doc#dt"}]
            })
        );

        let vocab = json!({
            "@context": {"@base": "http://example.org/doc", "@vocab": "http://v.example/"},
            "@type": "Person"
        });
        assert_eq!(
            node(&vocab, &ParsedContext::new()).unwrap()["@type"],
            json!(["http://v.example/Person"])
        );

        let plain = json!({"@type": "Person", "name": "Ann"});
        assert_eq!(
            node(&plain, &ParsedContext::new()).unwrap(),
            json!({"@type": ["Person"], "name": [{"@value": "Ann"}]})
        );
    }

    /// Only `@context` is a context. A `context` key is a property like any
    /// other, a plain name with no `@vocab`; it used to be read as the node's
    /// context, which dropped it and could rewrite every other key.
    #[test]
    fn a_context_key_is_data() {
        let doc = json!({
            "@id": "http://example.org/n1",
            "context": "meeting notes",
            "title": "Q3 plan"
        });
        assert_eq!(
            node(&doc, &ParsedContext::new()).unwrap(),
            json!({
                "@id": "http://example.org/n1",
                "context": [{"@value": "meeting notes"}],
                "title": [{"@value": "Q3 plan"}]
            })
        );

        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:n1",
            "ex:title": "Q3 plan",
            "context": {"topic": "budget"}
        });
        assert_eq!(
            node(&doc, &ParsedContext::new()).unwrap(),
            json!({
                "@id": "http://example.org/n1",
                "http://example.org/title": [{"@value": "Q3 plan"}],
                "context": [{"topic": [{"@value": "budget"}]}]
            })
        );
    }

    #[test]
    fn test_expand_base_and_vocab() {
        let doc = json!({
            "@context": {
                "@base": "https://base.com/base/iri",
                "@vocab": "https://vocab.com/vocab/iri/",
                "iriProperty": {"@type": "@id"}
            },
            "@id": "#joebob",
            "@type": "Joey",
            "name": "Joe Bob",
            "iriProperty": "#a-relative-id"
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        assert_eq!(obj["@id"], "https://base.com/base/iri#joebob");
        assert_eq!(obj["@type"], json!(["https://vocab.com/vocab/iri/Joey"]));
    }

    #[test]
    fn test_false_value_survives() {
        let doc = json!({
            "@id": "foo",
            "bar": {"@value": false}
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        assert_eq!(obj["bar"][0]["@value"], false);
    }

    /// A term's `@id` or `@vocab` coercion turns a string into an IRI, but a
    /// value object stays a literal, with only its own `@type` or
    /// `@language` (JSON-LD 1.1 API, Expansion Algorithm step 4.3 and Value
    /// Expansion). An explicit `"@type": "@id"` still makes a reference.
    #[test]
    fn value_object_under_id_or_vocab_term_stays_a_literal() {
        let xsd_string = "http://www.w3.org/2001/XMLSchema#string";
        for coercion in ["@id", "@vocab"] {
            let doc = json!({
                "@context": {
                    "ex": "http://example.org/",
                    "xsd": "http://www.w3.org/2001/XMLSchema#",
                    "unit": {"@id": "ex:unit", "@type": coercion}
                },
                "@id": "ex:price",
                "unit": [
                    {"@value": "TWD"},
                    {"@value": "TWD", "@language": "en"},
                    {"@value": "TWD", "@type": "xsd:string"},
                    {"@value": 5},
                    {"@value": "ex:TWD", "@type": "@id"}
                ]
            });
            let expanded = crate::expand(&doc).unwrap();
            assert_eq!(
                expanded["http://example.org/unit"],
                json!([
                    {"@value": "TWD"},
                    {"@value": "TWD", "@language": "en"},
                    {"@value": "TWD", "@type": xsd_string},
                    {"@value": 5},
                    {"@id": "http://example.org/TWD"}
                ]),
                "{coercion}: {expanded}"
            );

            // A single value object, not in an array, the shape an
            // extraction service's answer writes.
            let single = json!({
                "@context": {"ex": "http://example.org/", "unit": {"@id": "ex:unit", "@type": coercion}},
                "@id": "ex:price",
                "unit": {"@value": "TWD"}
            });
            let expanded = crate::expand(&single).unwrap();
            assert_eq!(
                expanded["http://example.org/unit"],
                json!([{"@value": "TWD"}]),
                "{coercion}: {expanded}"
            );
        }

        // An explicit `@id` type names an IRI, which only a string can.
        for value in [json!(5), json!(true), JsonValue::Null] {
            let doc = json!({
                "@context": {"ex": "http://example.org/"},
                "@id": "ex:price",
                "ex:unit": {"@value": value, "@type": "@id"}
            });
            let err = crate::expand(&doc).unwrap_err().to_string();
            assert!(err.contains("@value must be a string"), "{value}: {err}");
        }

        // The string beside it is still coerced.
        let doc = json!({
            "@context": {"ex": "http://example.org/", "unit": {"@id": "ex:unit", "@type": "@id"}},
            "@id": "ex:price",
            "unit": "ex:TWD"
        });
        let expanded = crate::expand(&doc).unwrap();
        assert_eq!(
            expanded["http://example.org/unit"],
            json!([{"@id": "http://example.org/TWD"}]),
            "{expanded}"
        );
    }

    #[test]
    fn test_expand_vector_short_form_array_to_single_value_object() {
        // Context coerces "ex:embedding" to @vector. A bare JSON array must
        // expand to ONE value-object whose @value is the whole array, with
        // @type normalized to the full f:embeddingVector IRI.
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "ex:embedding": {"@type": "@vector"}
            },
            "@id": "ex:doc1",
            "ex:embedding": [0.1, 0.2, 0.3, 0.4]
        });
        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();
        let values = obj["http://example.org/embedding"].as_array().unwrap();
        assert_eq!(values.len(), 1, "vector array must expand as one value");
        assert_eq!(
            values[0]["@type"], "https://ns.flur.ee/db#embeddingVector",
            "@type must be normalized to the full IRI"
        );
        assert_eq!(values[0]["@value"], json!([0.1, 0.2, 0.3, 0.4]));
    }

    #[test]
    fn test_expand_vector_full_iri_form_array_to_single_value_object() {
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "ex:embedding": {"@type": "https://ns.flur.ee/db#embeddingVector"}
            },
            "@id": "ex:doc1",
            "ex:embedding": [0.5, 0.6]
        });
        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();
        let values = obj["http://example.org/embedding"].as_array().unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0]["@value"], json!([0.5, 0.6]));
        assert_eq!(values[0]["@type"], "https://ns.flur.ee/db#embeddingVector");
    }

    #[test]
    fn test_expand_vector_prefixed_iri_form_array_to_single_value_object() {
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "f": "https://ns.flur.ee/db#",
                "ex:embedding": {"@type": "f:embeddingVector"}
            },
            "@id": "ex:doc1",
            "ex:embedding": [0.7]
        });
        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();
        let values = obj["http://example.org/embedding"].as_array().unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0]["@value"], json!([0.7]));
        assert_eq!(values[0]["@type"], "https://ns.flur.ee/db#embeddingVector");
    }

    #[test]
    fn test_expand_non_vector_array_still_produces_n_values() {
        // Sanity: a normal datatype on an array still expands to N value objects.
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "xsd": "http://www.w3.org/2001/XMLSchema#",
                "ex:age": {"@type": "xsd:integer"}
            },
            "@id": "ex:doc1",
            "ex:age": [10, 20, 30]
        });
        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();
        let values = obj["http://example.org/age"].as_array().unwrap();
        assert_eq!(
            values.len(),
            3,
            "non-vector arrays must expand element-wise"
        );
    }

    #[test]
    fn test_expand_vector_explicit_value_wrapper_unchanged() {
        // The explicit {"@value": [...], "@type": "@vector"} form must continue
        // to round-trip through expansion as a single value object.
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:doc1",
            "ex:embedding": {"@value": [0.1, 0.2], "@type": "@vector"}
        });
        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();
        let values = obj["http://example.org/embedding"].as_array().unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values[0]["@value"], json!([0.1, 0.2]));
    }

    #[test]
    fn test_variables_not_expanded() {
        let doc = json!({
            "@context": {"@base": "https:example.com/", "@vocab": "ns/"},
            "foo": {"@id": "?s", "?p": "?o"},
            "bar": {"@id": "me", "name": "Dan"}
        });

        let result = node(&doc, &ParsedContext::new()).unwrap();
        let obj = result.as_object().unwrap();

        let foo = &obj["https:example.com/ns/foo"][0];
        assert_eq!(foo["@id"], "?s");
    }

    // =========================================================================
    // Expansion depth ceiling
    // =========================================================================

    /// A node nested `depth` levels via a single property chain.
    fn nested_nodes(depth: usize) -> JsonValue {
        let mut value = json!({"@id": "http://example.org/leaf"});
        for _ in 0..depth {
            value = json!({"http://example.org/child": value});
        }
        value
    }

    /// A `@list` (or `@set`) chain nested `depth` levels — each level is a
    /// single-key container object, which recurses through `parse_node_value`
    /// WITHOUT re-entering `expand_node_internal`.
    fn nested_containers(depth: usize, key: &str) -> JsonValue {
        let mut value = json!({"@id": "http://example.org/leaf"});
        for _ in 0..depth {
            value = json!({"http://example.org/p": {key: value}});
        }
        value
    }

    /// A `@list`/`@set` nested DIRECTLY inside another, with NO property key
    /// between levels: a single outer property key, then `depth` bare container
    /// wrappers. Unlike [`nested_containers`], nothing re-enters
    /// `expand_node_internal` between levels, so the chain self-recurses purely
    /// within `parse_node_value` and only that function's own guard can stop it.
    fn direct_container_chain(depth: usize, key: &str) -> JsonValue {
        let mut value = json!({"@id": "http://example.org/leaf"});
        for _ in 0..depth {
            value = json!({key: value});
        }
        json!({"http://example.org/p": value})
    }

    /// Realistic nesting well below the ceiling expands unchanged.
    #[test]
    fn nesting_below_the_ceiling_expands() {
        crate::expand(&nested_nodes(100)).expect("below-ceiling nesting must expand");
    }

    /// A node chain expands up to the ceiling and is refused one level past
    /// it: the bound is exact.
    #[test]
    fn nesting_ceiling_is_exact() {
        crate::expand(&nested_nodes(MAX_EXPAND_DEPTH)).expect("nesting at the ceiling expands");
        let err = crate::expand(&nested_nodes(MAX_EXPAND_DEPTH + 1)).expect_err("past it");
        assert!(
            matches!(err, JsonLdError::NestingTooDeep),
            "expected NestingTooDeep, got: {err}"
        );
    }

    /// A scoped context's term IRIs written as compact IRIs over a prefix the
    /// outer context defines expand against that context, at every level of
    /// a chain of scoped contexts, in both expansion modes; they used to stay
    /// compact (`"ex:b"` as a key).
    #[test]
    fn scoped_context_terms_expand_against_the_active_context() {
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "a": {"@id": "ex:a", "@context": {
                    "b": {"@id": "ex:b", "@context": {
                        "c": {"@id": "ex:c", "@context": {"@vocab": "http://deep/"}}
                    }}
                }}
            },
            "@id": "ex:root",
            "a": {"b": {"c": {"z": 1, "@type": "T"}}}
        });
        let expected = json!({
            "@id": "http://example.org/root",
            "http://example.org/a": [{
                "http://example.org/b": [{
                    "http://example.org/c": [{"@type": ["http://deep/T"], "http://deep/z": [{"@value": 1}]}]
                }]
            }]
        });
        for (mode, expanded) in [
            ("permissive", crate::expand(&doc)),
            ("strict", crate::expand_checked(&doc)),
        ] {
            let expanded = expanded.unwrap_or_else(|e| panic!("{mode}: {e}"));
            assert_eq!(expanded, expected, "{mode}");
        }

        // A scoped datatype over the outer prefix expands too.
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "a": {"@id": "ex:a", "@context": {"n": {"@id": "ex:n", "@type": "ex:Num"}}}
            },
            "@id": "ex:root",
            "a": {"n": "5"}
        });
        let expanded = crate::expand_checked(&doc).unwrap();
        assert_eq!(
            expanded["http://example.org/a"][0]["http://example.org/n"][0]["@type"],
            json!("http://example.org/Num"),
            "{expanded}"
        );
    }

    /// An array inside an array is refused with the path to it from the
    /// document root: array indexes and the keys as written.
    #[test]
    fn nested_sequence_reports_its_path() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{"@id": "ex:a"}, {"@id": "ex:b", "ex:p": ["x", ["y"]]}]
        });
        match crate::expand(&doc).expect_err("a nested array is refused") {
            JsonLdError::NestedSequence { idx } => {
                assert_eq!(
                    idx,
                    vec![json!("@graph"), json!(1), json!("ex:p"), json!(1)]
                );
            }
            other => panic!("expected NestedSequence, got: {other}"),
        }
    }

    /// A programmatically built value bypasses serde_json's deserialization
    /// recursion limit, so expansion itself must refuse deep nesting with a
    /// clean error instead of overflowing the stack. (Depth is kept moderate
    /// only because dropping the test fixture itself recurses per level —
    /// serde_json's `Value` has no iterative Drop; expansion's guard stops
    /// at the ceiling regardless.)
    #[test]
    fn deeply_nested_programmatic_value_errors_cleanly() {
        let err = crate::expand(&nested_nodes(2_000)).expect_err("expected depth error");
        assert!(
            matches!(err, JsonLdError::NestingTooDeep),
            "expected NestingTooDeep, got: {err}"
        );
    }

    /// `@list` / `@set` chains recurse through `parse_node_value` without
    /// re-entering `expand_node_internal`, so its own depth guard must refuse
    /// them rather than let the stack overflow.
    #[test]
    fn deeply_nested_containers_error_cleanly() {
        for key in ["@list", "@set"] {
            let err = crate::expand(&nested_containers(2_000, key)).expect_err("expected error");
            assert!(
                matches!(err, JsonLdError::NestingTooDeep),
                "expected NestingTooDeep for {key}, got: {err}"
            );
        }
    }

    /// A `@list`/`@set` nested directly inside itself with no property key
    /// between levels recurses purely within `parse_node_value`, never
    /// re-entering `expand_node_internal`. Only the `parse_node_value` guard
    /// stops it — the property-keyed `nested_containers` chain is caught one
    /// level up in `expand_node_internal`, so without this case that guard is
    /// uncovered and a refactor could delete it while every other depth test
    /// stays green.
    #[test]
    fn deeply_nested_direct_containers_error_cleanly() {
        for key in ["@list", "@set"] {
            let err =
                crate::expand(&direct_container_chain(2_000, key)).expect_err("expected error");
            assert!(
                matches!(err, JsonLdError::NestingTooDeep),
                "expected NestingTooDeep for direct {key} chain, got: {err}"
            );
        }
    }

    /// Text input is already bounded by serde_json's default deserialization
    /// recursion limit — the shield the expansion guard backs up. Pin it so a
    /// dependency change that drops the default is caught.
    #[test]
    fn deeply_nested_text_is_rejected_at_deserialization() {
        let text = format!("{}1{}", "{\"a\":".repeat(200), "}".repeat(200));
        let err = serde_json::from_str::<JsonValue>(&text).expect_err("expected depth error");
        assert!(
            err.to_string().contains("recursion limit"),
            "expected serde_json recursion-limit error, got: {err}"
        );
    }

    /// A context that defines `graph` as a property gets a property: the
    /// legacy bare `graph` spelling of `@graph` applies only when the context
    /// leaves the word undefined. It used to hijack the key at every level,
    /// dropping the triple and routing the node into a graph named by the
    /// value.
    #[test]
    fn graph_term_in_context_is_a_property_not_a_graph_key() {
        let doc = json!({
            "@context": {"ex": "http://example.org/", "graph": "ex:graphProp"},
            "@id": "ex:s",
            "ex:child": {"@id": "ex:c", "graph": "blue"}
        });
        let expanded = crate::expand(&doc).unwrap();
        let child = &expanded["http://example.org/child"][0];
        assert!(child.get("@graph").is_none(), "{expanded}");
        assert_eq!(child["http://example.org/graphProp"][0]["@value"], "blue");

        // Undefined, the bare word still means `@graph`.
        let legacy = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "ex:child": {"@id": "ex:c", "graph": "ex:g", "ex:p": 1}
        });
        let expanded = crate::expand(&legacy).unwrap();
        assert_eq!(expanded["http://example.org/child"][0]["@graph"], "ex:g");
    }

    /// `@nest` (JSON-LD 1.1): the nested value's properties and types are
    /// the enclosing node's own, recursively.
    #[test]
    fn nest_merges_into_the_enclosing_node() {
        let doc = json!({
            "@context": {"ex": "http://example.org/", "labels": "@nest"},
            "@id": "ex:s",
            "ex:a": 1,
            "@nest": {
                "@type": "ex:T",
                "ex:a": 2,
                "ex:b": 3,
                "@nest": {"ex:c": 4}
            },
            "labels": [{"ex:d": 5}]
        });
        let expanded = crate::expand(&doc).unwrap();
        assert_eq!(expanded["@id"], "http://example.org/s");
        assert_eq!(expanded["@type"], json!(["http://example.org/T"]));
        let values = |p: &str| -> Vec<JsonValue> {
            expanded[format!("http://example.org/{p}")]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["@value"].clone())
                .collect()
        };
        assert_eq!(values("a"), [json!(1), json!(2)]);
        assert_eq!(values("b"), [json!(3)]);
        assert_eq!(values("c"), [json!(4)]);
        assert_eq!(values("d"), [json!(5)]);
        assert!(expanded.get("@nest").is_none(), "{expanded}");

        for bad in [
            json!({"@id": "ex:s", "@nest": {"@id": "ex:other", "ex:a": 1}}),
            json!({"@id": "ex:s", "@nest": "text"}),
            json!({"@id": "ex:s", "@nest": {"@value": 1}}),
        ] {
            let err = crate::expand(&bad).unwrap_err();
            assert!(
                matches!(err, JsonLdError::InvalidKeywordValue { .. }),
                "{bad}: {err}"
            );
        }
    }

    /// A reverse property, spelled with the `@reverse` keyword or through a
    /// context term defined with `@reverse`, expands into the node's
    /// `@reverse` map. The term form used to expand as a forward property,
    /// inverting the statement.
    #[test]
    fn reverse_properties_expand_into_the_reverse_map() {
        let doc = json!({
            "@context": {
                "ex": "http://example.org/",
                "parent": {"@reverse": "ex:child", "@type": "@id"}
            },
            "@id": "ex:kid",
            "parent": "ex:mom",
            "@reverse": {"ex:child": {"@id": "ex:dad"}}
        });
        let expanded = crate::expand(&doc).unwrap();
        assert!(
            expanded.get("http://example.org/child").is_none(),
            "{expanded}"
        );
        let mut subjects: Vec<&str> = expanded["@reverse"]["http://example.org/child"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["@id"].as_str().unwrap())
            .collect();
        subjects.sort_unstable();
        assert_eq!(
            subjects,
            ["http://example.org/dad", "http://example.org/mom"]
        );

        let err = crate::expand(&json!({"@id": "ex:s", "@reverse": "x"})).unwrap_err();
        assert!(
            matches!(err, JsonLdError::InvalidKeywordValue { .. }),
            "{err}"
        );
    }

    /// A top-level `@graph` is an envelope only when it holds node objects
    /// and the object has no `@id`. A graph selector marks a node.
    #[test]
    fn top_level_graph_selector_is_a_node_not_an_envelope() {
        let doc = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": "ex:g",
            "ex:p": 1
        });
        let expanded = crate::expand(&doc).unwrap();
        assert_eq!(expanded["@graph"], "ex:g", "{expanded}");
        assert_eq!(expanded["http://example.org/p"][0]["@value"], 1);

        let envelope = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [{"@id": "ex:a", "ex:p": 1}, {"@id": "ex:b", "ex:p": 2}]
        });
        let expanded = crate::expand(&envelope).unwrap();
        assert_eq!(expanded.as_array().map(Vec::len), Some(2), "{expanded}");

        let err = crate::expand(&json!({"@graph": 3})).unwrap_err();
        assert!(
            matches!(err, JsonLdError::InvalidGraphValue { .. }),
            "{err}"
        );
    }

    /// A relative `@id` resolves against `@base` per RFC 3986, as Turtle's
    /// do; a relative `@base` or `@vocab` resolves against the base in effect.
    #[test]
    fn relative_references_resolve_against_base_per_rfc_3986() {
        let id = |context: JsonValue, reference: &str| {
            let doc = json!({"@context": context, "@id": reference, "http://example.org/p": 1});
            crate::expand(&doc).unwrap()["@id"].clone()
        };
        let cases = [
            ("http://b.org/x/y", "../b", "http://b.org/b"),
            ("http://b.org/doc", "a", "http://b.org/a"),
            ("http://b.org/dir/", "a", "http://b.org/dir/a"),
            ("http://b.org/ns#", "#a", "http://b.org/ns#a"),
            ("http://b.org/doc?q=1", "#f", "http://b.org/doc?q=1#f"),
        ];
        for (base, reference, resolved) in cases {
            assert_eq!(
                id(json!({"@base": base}), reference),
                resolved,
                "{reference} against {base}"
            );
        }

        let nested = json!([{"@base": "http://b.org/x/"}, {"@base": "../y/"}]);
        assert_eq!(id(nested, "a"), "http://b.org/y/a");

        let vocab =
            ParsedContext::parse(None, &json!({"@base": "http://b.org/doc", "@vocab": "ns/"}))
                .unwrap();
        assert_eq!(vocab.vocab.as_deref(), Some("http://b.org/ns/"));
    }

    /// A type's scoped context applies to the typed node's own properties,
    /// not to the node objects nested in it, unless it is marked
    /// `"@propagate": true`.
    #[test]
    fn type_scoped_context_stops_at_nested_nodes() {
        let doc = |propagate: Option<bool>| {
            let mut scoped = json!({"name": "http://scoped.org/name"});
            if let Some(propagate) = propagate {
                scoped["@propagate"] = json!(propagate);
            }
            json!({
                "@context": {
                    "@vocab": "http://vocab.org/",
                    "T": {"@id": "http://vocab.org/T", "@context": scoped}
                },
                "@id": "http://ex.org/s",
                "@type": "T",
                "name": "own",
                "child": {"@id": "http://ex.org/c", "name": "nested"},
                "children": [{"@id": "http://ex.org/d", "name": "in an array"}]
            })
        };

        let expanded = crate::expand(&doc(None)).unwrap();
        assert_eq!(expanded["http://scoped.org/name"][0]["@value"], "own");
        for property in ["http://vocab.org/child", "http://vocab.org/children"] {
            let nested = &expanded[property][0];
            assert!(nested.get("http://vocab.org/name").is_some(), "{expanded}");
        }

        let propagated = crate::expand(&doc(Some(true))).unwrap();
        for property in ["http://vocab.org/child", "http://vocab.org/children"] {
            let nested = &propagated[property][0];
            assert!(
                nested.get("http://scoped.org/name").is_some(),
                "{propagated}"
            );
        }
    }

    /// A value object's `@direction` joins its language tag (`ar--rtl`), the
    /// form RDF 1.2 and Fluree hold it in; with no language it is dropped,
    /// and a direction other than `ltr` or `rtl` is refused.
    #[test]
    fn direction_joins_the_language_tag() {
        let value = |object: JsonValue, context: JsonValue| {
            let doc =
                json!({"@context": context, "@id": "http://ex.org/s", "http://ex.org/p": object});
            crate::expand(&doc).map(|expanded| expanded["http://ex.org/p"][0].clone())
        };
        assert_eq!(
            value(
                json!({"@value": "v", "@language": "ar", "@direction": "rtl"}),
                json!({})
            )
            .unwrap(),
            json!({"@value": "v", "@language": "ar--rtl"})
        );
        assert_eq!(
            value(
                json!({"@value": "v", "@language": "en", "@direction": "ltr"}),
                json!({})
            )
            .unwrap(),
            json!({"@value": "v", "@language": "en--ltr"})
        );
        assert_eq!(
            value(json!({"@value": "v", "@direction": "rtl"}), json!({})).unwrap(),
            json!({"@value": "v"})
        );
        assert!(value(
            json!({"@value": "v", "@language": "ar", "@direction": "up"}),
            json!({})
        )
        .is_err());
    }

    #[test]
    fn context_directions_survive_roundtrip_and_apply_only_to_bare_strings() {
        let context = json!({
            "@vocab": "http://ex/", "@language":"ar", "@direction":"rtl",
            "other":{"@id":"http://ex/other","@direction":"ltr"},
            "clear":{"@id":"http://ex/clear","@direction":null},
            "ls":{"@id":"http://ex/ls","@container":"@list"},
            "map":{"@id":"http://ex/map","@container":"@language"},
            "child":{"@id":"http://ex/child","@context":{"@direction":null}},
            "typed":{"@id":"http://ex/typed","@type":"http://ex/datatype"}
        });
        let parsed = crate::parse_context(&context).unwrap();
        for ctx in [parsed.to_json(), context] {
            let out = crate::expand(&json!({"@context":ctx,
                "p":["x",{"@value":"x","@language":"ar"},{"@value":"x"}],
                "other":"x","clear":"x","ls":["x"],"map":{"en":"hi","@none":"X"},
                "child":{"p":"x"},"typed":"x"
            }))
            .unwrap();
            assert_eq!(
                out["http://ex/p"],
                json!([{"@value":"x","@language":"ar--rtl"},
                {"@value":"x","@language":"ar"},{"@value":"x"}])
            );
            assert_eq!(out["http://ex/other"][0]["@language"], "ar--ltr");
            assert_eq!(out["http://ex/clear"][0]["@language"], "ar");
            assert_eq!(out["http://ex/ls"][0]["@list"][0]["@language"], "ar--rtl");
            assert_eq!(
                out["http://ex/child"][0]["http://ex/p"][0]["@language"],
                "ar"
            );
            assert_eq!(
                out["http://ex/typed"][0],
                json!({"@value":"x","@type":"http://ex/datatype"})
            );
            let map = out["http://ex/map"].as_array().unwrap();
            assert!(map.contains(&json!({"@value":"hi","@language":"en--rtl"})));
            assert!(map.contains(&json!({"@value":"X"})));
        }
        for ctx in [
            json!({"@direction":true}),
            json!({"p":{"@direction":"auto"}}),
        ] {
            assert!(crate::parse_context(&ctx).is_err());
        }
    }

    /// A type's scoped context stops at the nodes in a list an array holds
    /// and in an `@reverse` map too, and the list's nodes still take their
    /// property's scoped context.
    #[test]
    fn type_scoped_context_stops_inside_array_lists_and_reverse() {
        let expanded = crate::expand(&json!({
            "@context": {
                "@vocab": "http://vocab.org/",
                "T": {"@id": "http://vocab.org/T", "@context": {"name": "http://scoped.org/name"}},
                "q": {"@id": "http://vocab.org/q", "@context": {"label": "http://q.org/label"}}
            },
            "@id": "http://ex.org/s",
            "@type": "T",
            "p": [{"@list": [{"@id": "http://ex.org/a", "name": "in a list"}]}],
            "q": [{"@list": [{"@id": "http://ex.org/b", "label": "scoped by q"}]}],
            "@reverse": {"r": {"@id": "http://ex.org/c", "name": "reversed"}}
        }))
        .unwrap();

        let listed = &expanded["http://vocab.org/p"][0]["@list"][0];
        assert!(listed.get("http://vocab.org/name").is_some(), "{expanded}");
        let scoped = &expanded["http://vocab.org/q"][0]["@list"][0];
        assert!(scoped.get("http://q.org/label").is_some(), "{expanded}");
        let reversed = &expanded["@reverse"]["http://vocab.org/r"][0];
        assert!(
            reversed.get("http://vocab.org/name").is_some(),
            "{expanded}"
        );
    }

    /// A relative `@base` needs a base to resolve against; with none it is
    /// refused rather than kept as a base with no scheme.
    #[test]
    fn relative_base_without_a_base_is_refused() {
        let err = crate::expand(&json!({
            "@context": {"@base": "foo/"},
            "@id": "a",
            "http://example.org/p": 1
        }))
        .unwrap_err();
        assert!(
            err.to_string().contains("@base \"foo/\" is relative"),
            "{err}"
        );
    }

    /// A property's scoped context applies to every node object it holds,
    /// one alone or each in an array.
    #[test]
    fn property_scoped_context_reaches_each_node_in_an_array() {
        let ctx = json!({
            "@vocab": "http://vocab.org/",
            "p": {"@id": "http://vocab.org/p", "@context": {"name": "http://scoped.org/name"}}
        });
        for value in [json!({"name": "a"}), json!([{"name": "a"}, {"name": "b"}])] {
            let expanded = crate::expand(&json!({"@context": ctx, "p": value})).unwrap();
            for node in expanded["http://vocab.org/p"].as_array().unwrap() {
                assert!(node.get("http://scoped.org/name").is_some(), "{expanded}");
            }
        }
    }

    const EX: &str = "http://example.org/";
    const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";

    /// The expanded values of `ex:p` in `doc`.
    fn values_of_p(doc: JsonValue) -> JsonValue {
        let expanded = crate::expand(&doc).unwrap();
        expanded[format!("{EX}p")].clone()
    }

    /// A `@vocab`-typed term's string is a term, a compact IRI, or relative
    /// to `@vocab`; with no `@vocab`, relative to `@base`.
    #[test]
    fn vocab_typed_term_expands_strings_as_iris() {
        let ctx = json!({
            "ex": EX,
            "@vocab": "http://vocab.org/",
            "K": "http://terms.org/K",
            "p": {"@id": "ex:p", "@type": "@vocab"}
        });
        let values = values_of_p(json!({"@context": ctx, "p": ["K", "ex:L", "M"]}));
        assert_eq!(
            values,
            json!([
                {"@id": "http://terms.org/K"},
                {"@id": "http://example.org/L"},
                {"@id": "http://vocab.org/M"}
            ])
        );

        let based = json!({"@base": "http://base.org/", "p": {"@id": EX.to_owned() + "p", "@type": "@vocab"}});
        let values = values_of_p(json!({"@context": based, "p": "N"}));
        assert_eq!(values, json!([{"@id": "http://base.org/N"}]));
    }

    /// A datatype, from the term or the value object, excludes the default
    /// language; a value object naming both is still refused.
    #[test]
    fn datatype_excludes_the_default_language() {
        let ctx = json!({
            "@language": "en",
            "p": {"@id": EX.to_owned() + "p", "@type": XSD_INTEGER}
        });
        assert_eq!(
            values_of_p(json!({"@context": ctx, "p": "5"})),
            json!([{"@value": "5", "@type": XSD_INTEGER}])
        );
        assert_eq!(
            values_of_p(
                json!({"@context": {"@language": "en"}, (EX.to_owned() + "p"): {"@value": "6", "@type": XSD_INTEGER}})
            ),
            json!([{"@value": "6", "@type": XSD_INTEGER}])
        );
        let both = json!({(EX.to_owned() + "p"): {"@value": "7", "@type": XSD_INTEGER, "@language": "en"}});
        assert!(matches!(
            crate::expand(&both),
            Err(JsonLdError::LanguageWithType)
        ));
    }

    /// A value object is taken as written: its term's `@type` and
    /// `@language`, and the default language, apply only to bare values.
    #[test]
    fn value_object_is_taken_as_written() {
        let p = EX.to_owned() + "p";
        let typed = json!({"@language": "en", "p": {"@id": p, "@type": XSD_INTEGER}});
        assert_eq!(
            values_of_p(json!({"@context": typed, "p": ["5", {"@value": "5"}, {"@value": 6}]})),
            json!([
                {"@value": "5", "@type": XSD_INTEGER},
                {"@value": "5"},
                {"@value": 6}
            ])
        );
        assert_eq!(
            values_of_p(json!({"@context": typed, "p": {"@value": "cinq", "@language": "fr"}})),
            json!([{"@value": "cinq", "@language": "fr"}])
        );

        for term in [json!(p), json!({"@id": p, "@language": "de"})] {
            let ctx = json!({"@language": "en", "p": term});
            assert_eq!(
                values_of_p(json!({"@context": ctx, "p": {"@value": "obj"}})),
                json!([{"@value": "obj"}]),
                "{ctx}"
            );
        }
    }

    /// An array or map `@value` needs its own `@json` or `@vector` type: a
    /// value object takes none from its term, and an untyped one has no
    /// literal to stand for.
    #[test]
    fn structured_value_object_needs_its_own_type() {
        let p = EX.to_owned() + "p";
        let vector = json!({"f": "https://ns.flur.ee/db#", "p": {"@id": p, "@type": "@vector"}});
        for value in [
            json!({"@value": [0.5]}),
            json!({"@value": {"a": 1}}),
            json!({"@value": [0.5], "@type": XSD_INTEGER}),
        ] {
            let err = crate::expand(&json!({"@context": vector, "p": value}))
                .unwrap_err()
                .to_string();
            assert!(err.contains("needs its own \"@type\""), "{value}: {err}");
        }

        for (value, ty) in [
            (json!([0.5]), "@vector"),
            (json!([0.5]), "f:embeddingVector"),
            (json!([0.5]), "@json"),
            (json!({"a": 1}), "@json"),
        ] {
            let expanded =
                values_of_p(json!({"@context": vector, "p": {"@value": value, "@type": ty}}));
            assert_eq!(expanded[0]["@value"], value, "{ty}");
        }
    }

    #[test]
    fn term_language_null_clears_the_default() {
        let ctx = json!({
            "@language": "en",
            "p": {"@id": EX.to_owned() + "p", "@language": null},
            "q": EX.to_owned() + "q"
        });
        let expanded =
            crate::expand(&json!({"@context": ctx, "p": "plain", "q": "tagged"})).unwrap();
        assert_eq!(expanded[format!("{EX}p")], json!([{"@value": "plain"}]));
        assert_eq!(
            expanded[format!("{EX}q")],
            json!([{"@value": "tagged", "@language": "en"}])
        );
    }

    /// A term defined as `null` maps to no IRI: its property is dropped, not
    /// expanded against `@vocab`, and the definition reads back as `null`.
    #[test]
    fn null_term_drops_its_property() {
        let ctx = json!({"@vocab": EX, "gone": null, "also": {"@id": null}});
        let expanded = crate::expand(&json!({
            "@context": ctx,
            "gone": "x",
            "also": "y",
            "p": "kept"
        }))
        .unwrap();
        assert_eq!(
            expanded,
            json!({format!("{EX}p"): [{"@value": "kept"}]}),
            "{expanded}"
        );

        let parsed = ParsedContext::parse(None, &ctx).unwrap();
        assert!(parsed.get("gone").is_some_and(|e| e.null_mapping));
        assert_eq!(parsed.to_json()["gone"], JsonValue::Null);
    }

    /// A `null` term names no IRI as a value either: a `@vocab` term's value
    /// and a `@type` naming it are dropped, not kept as the bare key.
    #[test]
    fn null_term_names_no_value_iri() {
        let ctx = json!({
            "@vocab": EX,
            "gone": null,
            "p": {"@type": "@vocab"}
        });
        let expanded = crate::expand(&json!({
            "@context": ctx,
            "@id": "http://example.org/s",
            "@type": ["gone", "Kept"],
            "p": ["gone", "kept"]
        }))
        .unwrap();
        assert_eq!(
            expanded,
            json!({
                "@id": "http://example.org/s",
                "@type": [format!("{EX}Kept")],
                format!("{EX}p"): [{"@id": format!("{EX}kept")}]
            }),
            "{expanded}"
        );
    }

    /// An `@index` map's keys index its values and carry no data; a
    /// property-valued index, whose keys would be data, is refused.
    #[test]
    fn index_container_keys_only_index_the_values() {
        let ctx = json!({
            "ex": EX,
            "p": {"@id": "ex:p", "@container": ["@index", "@set"]}
        });
        let values = values_of_p(json!({
            "@context": ctx,
            "p": {
                "first": {"@id": "ex:a", "ex:q": "in a"},
                "second": ["text", {"@value": 3}]
            }
        }));
        assert_eq!(
            values,
            json!([
                {"@id": "http://example.org/a", "http://example.org/q": [{"@value": "in a"}]},
                {"@value": "text"},
                {"@value": 3}
            ])
        );

        // Refused where a map uses it, not for a context that only carries it.
        let by_property = json!({
            "ex": EX,
            "p": {"@id": "ex:p", "@container": "@index", "@index": "ex:q"}
        });
        assert!(crate::expand(&json!({"@context": by_property, "p": {"k": "v"}})).is_err());
        let unused = crate::expand(&json!({"@context": by_property, "ex:r": "v"})).unwrap();
        assert_eq!(unused, json!({format!("{EX}r"): [{"@value": "v"}]}));
        let parsed = ParsedContext::parse(None, &by_property).unwrap();
        assert_eq!(parsed.to_json()["p"]["@index"], json!("ex:q"));
    }

    /// A `@json`-typed term makes the whole value one JSON literal, whatever
    /// its shape; an array is not split into values.
    #[test]
    fn json_typed_term_keeps_the_whole_value() {
        let ctx = json!({"p": {"@id": EX.to_owned() + "p", "@type": "@json"}});
        for value in [json!(5), json!(true), json!([1, {"a": [2]}])] {
            assert_eq!(
                values_of_p(json!({"@context": ctx, "p": value})),
                json!([{"@value": value, "@type": "@json"}])
            );
        }
        // A string goes in serialized, as the explicit form writes a document.
        for (value, document) in [("text", r#""text""#), ("5", r#""5""#), ("{}", r#""{}""#)] {
            assert_eq!(
                values_of_p(json!({"@context": ctx, "p": value})),
                json!([{"@value": document, "@type": "@json"}])
            );
        }
    }

    /// A term a scoped context defines with no `@id` joins the vocabulary in
    /// effect where the context applies, as a term of the enclosing context
    /// does; with no vocabulary it stays a plain name.
    #[test]
    fn a_scoped_term_takes_the_vocabulary_in_effect() {
        let doc = |context: JsonValue| {
            crate::expand(&json!({"@context": context, "foo": {"bar": "v"}})).unwrap()
        };
        let scoped =
            json!({"foo": {"@id": "http://example/foo", "@context": {"bar": {"@language": "en"}}}});
        let mut with_vocab = scoped.clone();
        with_vocab["@vocab"] = json!("http://example/");
        assert_eq!(
            doc(with_vocab),
            json!({"http://example/foo": [{"http://example/bar": [{"@value": "v", "@language": "en"}]}]})
        );
        // The scoped context's own `@vocab` wins.
        assert_eq!(
            doc(
                json!({"@vocab": "http://example/", "foo": {"@context": {"@vocab": "http://inner/", "bar": {"@language": "en"}}}})
            ),
            json!({"http://example/foo": [{"http://inner/bar": [{"@value": "v", "@language": "en"}]}]})
        );
        assert_eq!(
            doc(scoped),
            json!({"http://example/foo": [{"bar": [{"@value": "v", "@language": "en"}]}]})
        );
        // A type-scoped context's terms do too.
        let typed = crate::expand(&json!({
            "@context": {"@vocab": "http://example/", "T": {"@context": {"baz": {"@type": "@vocab"}}}},
            "@type": "T",
            "baz": "buzz"
        }))
        .unwrap();
        assert_eq!(
            typed["http://example/baz"],
            json!([{"@id": "http://example/buzz"}])
        );
    }

    /// A scoped context's own `@vocab`, relative or a compact IRI, expands
    /// against the context where it applies, as at the top level, and so do
    /// the scoped terms it names and the keys it covers.
    #[test]
    fn a_scoped_vocab_expands_where_it_applies() {
        for (vocab, expected) in [
            ("rel/", "http://example/rel/"),
            ("ex:ns/", "http://example/ns/"),
        ] {
            let expanded = crate::expand(&json!({
                "@context": {
                    "@vocab": "http://example/",
                    "ex": "http://example/",
                    "foo": {"@context": {"@vocab": vocab, "bar": {"@type": "@id"}}}
                },
                "foo": {"bar": "http://o/1", "baz": "v"}
            }))
            .unwrap();
            let node = &expanded["http://example/foo"][0];
            assert_eq!(node.as_object().map(Map::len), Some(2), "{vocab}: {node}");
            assert_eq!(
                node[format!("{expected}bar")],
                json!([{"@id": "http://o/1"}]),
                "{vocab}: {node}"
            );
            assert_eq!(
                node[format!("{expected}baz")],
                json!([{"@value": "v"}]),
                "{vocab}: {node}"
            );
        }
    }

    /// A scoped term's `@reverse` and `@type` datatype take the vocabulary in
    /// effect too, and a relative `@id` joins it to that `@id`, not to the
    /// term.
    #[test]
    fn a_scoped_terms_other_iris_take_the_vocabulary() {
        let expanded = crate::expand(&json!({
            "@context": {"@vocab": "http://example/", "foo": {"@context": {
                "bar": {"@type": "myType"},
                "up": {"@reverse": "rel"},
                "qux": {"@id": "baz"}
            }}},
            "foo": {"@id": "http://example/n", "bar": "x", "up": {"@id": "http://example/o"}, "qux": "y"}
        }))
        .unwrap();
        let node = &expanded["http://example/foo"][0];
        assert_eq!(
            node["http://example/bar"],
            json!([{"@value": "x", "@type": "http://example/myType"}]),
            "{node}"
        );
        assert_eq!(
            node["@reverse"]["http://example/rel"],
            json!([{"@id": "http://example/o"}]),
            "{node}"
        );
        assert_eq!(
            node["http://example/baz"],
            json!([{"@value": "y"}]),
            "{node}"
        );
    }

    /// A scoped `"@vocab": null` clears the vocabulary where it applies, so
    /// its terms with no `@id`, and the keys it covers, are plain names.
    #[test]
    fn a_scoped_null_vocab_clears_the_vocabulary() {
        let expanded = crate::expand(&json!({
            "@context": {
                "@vocab": "http://example/",
                "foo": {"@context": {"@vocab": null, "bar": {"@type": "@id"}}}
            },
            "foo": {"bar": "http://o/1", "baz": "v"}
        }))
        .unwrap();
        assert_eq!(
            expanded,
            json!({"http://example/foo": [{"bar": [{"@id": "http://o/1"}], "baz": [{"@value": "v"}]}]})
        );
        // The parsed context keeps the `null`, so it reads back the same.
        let scoped = ParsedContext::parse(None, &json!({"@vocab": null})).unwrap();
        assert_eq!(scoped.to_json(), json!({"@vocab": null}));
    }

    /// A string in keyword form names no node, so where one would become an
    /// `@id` it is refused, as such a key on a node is.
    #[test]
    fn a_keyword_form_node_reference_is_refused() {
        let ctx = json!({"@vocab": EX, "r": {"@type": "@id"}, "v": {"@type": "@vocab"}, "k": "@ignoreMe"});
        for doc in [
            json!({"@context": ctx, "@id": "@ignoreMe", "p": 1}),
            json!({"@context": ctx, "p": {"@id": "@ignoreMe"}}),
            json!({"@context": ctx, "r": "@ignoreMe"}),
            json!({"@context": ctx, "v": "k"}),
            json!({"@context": ctx, "p": {"@value": "@ignoreMe", "@type": "@id"}}),
            // A node's `@type` names a class, a node too.
            json!({"@context": ctx, "@type": "@ignoreMe", "p": 1}),
            json!({"@context": ctx, "@type": ["T", "k"], "p": 1}),
        ] {
            let err = crate::expand(&doc).expect_err(&doc.to_string());
            assert!(
                matches!(err, JsonLdError::KeywordAsNodeReference { ref value } if value == "@ignoreMe"),
                "{doc}: {err}"
            );
        }
        // `@` and `@foo.bar` are not in keyword form.
        crate::expand(&json!({"@context": ctx, "p": [{"@id": "@"}, {"@id": "@foo.bar"}]})).unwrap();
    }

    /// An array or map `@value` needs a `@json` type, or `@vector` for an
    /// array: without one it has no literal to stand for.
    #[test]
    fn structured_value_object_needs_a_json_or_vector_type() {
        let p = EX.to_owned() + "p";
        for (term, value) in [
            (json!(p), json!({"@value": [0.5]})),
            (json!(p), json!({"@value": {"a": 1}})),
            (json!(p), json!({"@value": [0.5], "@type": XSD_INTEGER})),
            (
                json!({"@id": p, "@type": XSD_INTEGER}),
                json!({"@value": [0.5]}),
            ),
            // A vector holds an array only.
            (json!(p), json!({"@value": {"a": 1}, "@type": "@vector"})),
            (
                json!(p),
                json!({"@value": {"a": 1}, "@type": fluree_vocab::fluree::EMBEDDING_VECTOR}),
            ),
            (
                json!({"@id": p, "@type": "@vector"}),
                json!({"@value": {"a": 1}}),
            ),
        ] {
            let ctx = json!({"p": term});
            let err = crate::expand(&json!({"@context": ctx, "p": value}))
                .unwrap_err()
                .to_string();
            assert!(err.contains(r#""@type": "@json""#), "{ctx} {value}: {err}");
        }

        let ctx = json!({"f": "https://ns.flur.ee/db#", "p": p});
        for (value, ty) in [
            (json!([0.5]), "@vector"),
            (json!([0.5]), "f:embeddingVector"),
            (json!([0.5]), "@json"),
            (json!({"a": 1}), "@json"),
        ] {
            let expanded =
                values_of_p(json!({"@context": ctx, "p": {"@value": value, "@type": ty}}));
            assert_eq!(expanded[0]["@value"], value, "{ty}");
        }

        // Typed `@id`, an array or a map is told the IRI must be a string.
        for value in [json!(["ex:a"]), json!({"@id": "ex:a"})] {
            let doc = json!({"@context": {"p": p}, "p": {"@value": value, "@type": "@id"}});
            let err = crate::expand(&doc).unwrap_err().to_string();
            assert!(err.contains("must be a string"), "{value}: {err}");
        }
    }

    /// A value object the expander refuses is named by where it is: the keys
    /// and indexes from the root, so a refusal in one node of many, as in a
    /// bulk import's chunk, points at that node.
    #[test]
    fn a_refused_value_object_names_where_it_is() {
        let refused = |doc: JsonValue| match crate::expand(&doc) {
            Err(JsonLdError::InvalidValueObject { at, .. }) => at,
            other => panic!("{doc}: {other:?}"),
        };
        let structured = json!({
            "@context": {"ex": "http://example.org/"},
            "@graph": [
                {"@id": "ex:a", "ex:p": 1},
                {"@id": "ex:b", "ex:p": {"@value": [1, 2]}}
            ]
        });
        assert_eq!(refused(structured), r#"["@graph",1,"ex:p"]"#);
        let typed_id = json!({
            "@context": {"ex": "http://example.org/"},
            "@id": "ex:s",
            "ex:q": ["ex:o", {"@value": 3, "@type": "@id"}]
        });
        assert_eq!(refused(typed_id), r#"["ex:q",1]"#);
    }
}
