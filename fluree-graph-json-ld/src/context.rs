use crate::error::{JsonLdError, Result};
use crate::iri;
use fluree_vocab::iri::resolve_iri;
use serde_json::{Map, Value as JsonValue};
use std::collections::HashMap;

/// Container types for JSON-LD @container values
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Container {
    List,
    Set,
    Language,
    Index,
}

/// Type values can be keywords or IRIs
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeValue {
    Id,          // @id - value is an IRI reference
    Vocab,       // @vocab
    Uncoerced,   // @none - retain native values and normal language defaults
    Json,        // @json - JSON literal
    Iri(String), // Specific datatype IRI
}

/// A direction mapping. An explicit null clears an inherited mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Clear,
    Ltr,
    Rtl,
}

impl Direction {
    pub fn parse(value: &JsonValue) -> Result<Self> {
        match value {
            JsonValue::Null => Ok(Self::Clear),
            JsonValue::String(s) if s == "ltr" => Ok(Self::Ltr),
            JsonValue::String(s) if s == "rtl" => Ok(Self::Rtl),
            _ => Err(JsonLdError::InvalidKeywordValue {
                keyword: "@direction",
                reason: "a base direction is ltr, rtl or null",
            }),
        }
    }

    fn as_str(self) -> Option<&'static str> {
        match self {
            Self::Clear => None,
            Self::Ltr => Some("ltr"),
            Self::Rtl => Some("rtl"),
        }
    }

    pub fn language_tag(language: &str, direction: Option<Self>) -> std::borrow::Cow<'_, str> {
        match direction.and_then(Self::as_str) {
            Some(d) => format!("{language}--{d}").into(),
            None => language.into(),
        }
    }
}

/// A single context entry (term definition)
#[derive(Debug, Clone, Default)]
pub struct ContextEntry {
    /// The expanded IRI (@id)
    pub id: Option<String>,
    /// The datatype (@type)
    pub type_: Option<TypeValue>,
    /// Reverse property (@reverse)
    pub reverse: Option<String>,
    /// Container type (@container)
    pub container: Option<Vec<Container>>,
    /// Nested context for this term (@context)
    pub context: Option<Box<ParsedContext>>,
    /// Language tag (@language)
    pub language: Option<Option<String>>, // Some(None) means explicitly cleared
    /// Direction for strings under this term.
    pub direction: Option<Direction>,
    /// Whether this entry defines @type (maps to @type keyword)
    pub is_type_definition: bool,
    /// Whether this entry was derived (copied from compact IRI to full IRI)
    pub derived: bool,
    /// Defined as `null`, or with `"@id": null`: the term maps to no IRI, so
    /// a property using it is dropped rather than expanded against `@vocab`.
    pub null_mapping: bool,
    /// A property-valued `@index`, unsupported: an index map under this
    /// term is refused.
    pub index: Option<String>,
}

impl ContextEntry {
    /// Serialize this entry to a JSON-LD value.
    ///
    /// Returns a simple string if only `@id` is set, otherwise an object
    /// with `@id`, `@type`, `@reverse`, `@container`, `@language`, and/or `@context`.
    pub fn to_json(&self) -> JsonValue {
        let has_extras = self.type_.is_some()
            || self.reverse.is_some()
            || self.container.is_some()
            || self.context.is_some()
            || self.language.is_some()
            || self.direction.is_some();

        if !has_extras {
            if let Some(ref id) = self.id {
                return JsonValue::String(id.clone());
            }
            return JsonValue::Null;
        }

        let mut obj = Map::new();

        if let Some(ref id) = self.id {
            obj.insert("@id".to_string(), JsonValue::String(id.clone()));
        } else if self.null_mapping {
            obj.insert("@id".to_string(), JsonValue::Null);
        }
        if let Some(ref rev) = self.reverse {
            obj.insert("@reverse".to_string(), JsonValue::String(rev.clone()));
        }
        if let Some(ref t) = self.type_ {
            let type_str = match t {
                TypeValue::Id => "@id".to_string(),
                TypeValue::Vocab => "@vocab".to_string(),
                TypeValue::Uncoerced => "@none".to_string(),
                TypeValue::Json => "@json".to_string(),
                TypeValue::Iri(iri) => iri.clone(),
            };
            obj.insert("@type".to_string(), JsonValue::String(type_str));
        }
        if let Some(ref containers) = self.container {
            let vals: Vec<&str> = containers
                .iter()
                .map(|c| match c {
                    Container::List => "@list",
                    Container::Set => "@set",
                    Container::Language => "@language",
                    Container::Index => "@index",
                })
                .collect();
            if vals.len() == 1 {
                obj.insert(
                    "@container".to_string(),
                    JsonValue::String(vals[0].to_string()),
                );
            } else {
                obj.insert(
                    "@container".to_string(),
                    JsonValue::Array(
                        vals.iter()
                            .map(|v| JsonValue::String(v.to_string()))
                            .collect(),
                    ),
                );
            }
        }
        if let Some(ref index) = self.index {
            obj.insert("@index".to_string(), JsonValue::String(index.clone()));
        }
        if let Some(ref lang) = self.language {
            match lang {
                Some(l) => {
                    obj.insert("@language".to_string(), JsonValue::String(l.clone()));
                }
                None => {
                    obj.insert("@language".to_string(), JsonValue::Null);
                }
            }
        }
        if let Some(d) = self.direction {
            obj.insert("@direction".into(), serde_json::json!(d.as_str()));
        }
        if let Some(ref nested) = self.context {
            obj.insert("@context".to_string(), nested.to_json());
        }

        JsonValue::Object(obj)
    }
}

/// The fully parsed context
#[derive(Debug, Clone, Default)]
pub struct ParsedContext {
    /// Key used for @id (defaults to "@id", can be aliased)
    pub id_key: String,
    /// Key used for @type (defaults to "@type", can be aliased)
    pub type_key: String,
    /// Default vocabulary (@vocab)
    pub vocab: Option<String>,
    /// Whether this context sets `@vocab` to `null`, which `vocab` alone
    /// cannot tell from no `@vocab`. A scoped context that does clears the
    /// vocabulary where it applies.
    pub vocab_null: bool,
    /// Base IRI (@base)
    pub base: Option<String>,
    /// Default language (@language)
    pub language: Option<String>,
    /// Explicit null clears the language in a scoped context.
    pub language_null: bool,
    /// Default base direction.
    pub direction: Option<Direction>,
    /// JSON-LD version (@version)
    pub version: Option<f64>,
    /// Whether context is protected (@protected)
    pub protected: Option<bool>,
    /// This context definition's `@propagate`: whether, as a type's scoped
    /// context, it also applies to the node objects nested in the typed
    /// node. Not inherited by contexts parsed on top of it.
    pub propagate: Option<bool>,
    /// Ingest option, inherited across context resets and never serialized into a context.
    pub reject_unmapped_terms: bool,
    /// True if this context or a parent declared a value or language alias.
    pub has_literal_aliases: bool,
    /// Term definitions (string keys map to entries)
    pub terms: HashMap<String, ContextEntry>,
}

impl ParsedContext {
    pub fn new() -> Self {
        Self {
            id_key: "@id".to_string(),
            type_key: "@type".to_string(),
            ..Default::default()
        }
    }

    /// Language of a bare string after applying term overrides and context defaults.
    pub fn string_language<'a>(
        &'a self,
        term: Option<&'a ContextEntry>,
    ) -> Option<std::borrow::Cow<'a, str>> {
        let language = match term.and_then(|t| t.language.as_ref()) {
            Some(language) => language.as_deref(),
            None => self.language.as_deref(),
        }?;
        Some(Direction::language_tag(
            language,
            term.and_then(|t| t.direction).or(self.direction),
        ))
    }

    /// Canonicalize the immediate members of a literal object when it uses a keyword
    /// alias. Leave nested payloads (especially RDF JSON) untouched.
    pub fn canonical_literal_aliases(
        &self,
        map: &Map<String, JsonValue>,
    ) -> Result<Option<Map<String, JsonValue>>> {
        if !self.has_literal_aliases {
            return Ok(None);
        }
        let mut canonical = None;
        for key in map.keys().filter(|key| !key.starts_with('@')) {
            let keyword = match self.get(key).and_then(|term| term.id.as_deref()) {
                Some("@value") => "@value",
                Some("@language") => "@language",
                _ => continue,
            };
            let result = canonical.get_or_insert_with(|| map.clone());
            if result.contains_key(keyword) {
                return Err(JsonLdError::InvalidKeywordValue {
                    keyword,
                    reason: "multiple keys expand to the same keyword",
                });
            }
            let value = result.remove(key).expect("original alias key");
            result.insert(keyword.to_owned(), value);
        }
        Ok(canonical)
    }

    /// Get a term entry by key
    pub fn get(&self, key: &str) -> Option<&ContextEntry> {
        self.terms.get(key)
    }

    /// Check if context contains a term
    pub fn contains(&self, key: &str) -> bool {
        self.terms.contains_key(key)
    }

    /// Serialize this ParsedContext back to a JSON-LD @context value.
    ///
    /// Reconstructs the context object from parsed term definitions,
    /// preserving @vocab, @base, @language, @version, @protected, and all
    /// term metadata (@type, @container, @reverse, @language, nested @context).
    ///
    /// Returns `JsonValue::Null` for empty contexts.
    pub fn to_json(&self) -> JsonValue {
        if self.terms.is_empty()
            && self.vocab.is_none()
            && !self.vocab_null
            && self.base.is_none()
            && self.language.is_none()
            && !self.language_null
            && self.direction.is_none()
        {
            return JsonValue::Null;
        }

        let mut ctx = Map::new();

        if let Some(ref vocab) = self.vocab {
            ctx.insert("@vocab".to_string(), JsonValue::String(vocab.clone()));
        } else if self.vocab_null {
            ctx.insert("@vocab".to_string(), JsonValue::Null);
        }
        if let Some(ref base) = self.base {
            ctx.insert("@base".to_string(), JsonValue::String(base.clone()));
        }
        if let Some(ref lang) = self.language {
            ctx.insert("@language".to_string(), JsonValue::String(lang.clone()));
        }
        if self.language_null {
            ctx.insert("@language".into(), JsonValue::Null);
        }
        if let Some(d) = self.direction {
            ctx.insert("@direction".into(), serde_json::json!(d.as_str()));
        }
        if let Some(version) = self.version {
            ctx.insert("@version".to_string(), serde_json::json!(version));
        }
        if let Some(protected) = self.protected {
            ctx.insert("@protected".to_string(), JsonValue::Bool(protected));
        }
        if let Some(propagate) = self.propagate {
            ctx.insert("@propagate".to_string(), JsonValue::Bool(propagate));
        }

        for (key, entry) in &self.terms {
            if entry.derived {
                continue;
            }
            ctx.insert(key.clone(), entry.to_json());
        }

        JsonValue::Object(ctx)
    }

    /// Parse a JSON-LD context value (string, map, array, or null)
    pub fn parse(
        base_context: Option<&ParsedContext>,
        context: &JsonValue,
    ) -> Result<ParsedContext> {
        Self::parse_guarded(base_context, context, 0)
    }

    /// Depth-guarded core of [`Self::parse`]. Wrapped `@context`, sequential
    /// context arrays, and scoped `@context` term definitions all recurse
    /// through here, so one counter bounds every context-parse cycle against
    /// [`crate::expand::MAX_EXPAND_DEPTH`] — the same stack-overflow ceiling
    /// node expansion uses, since a programmatically built context bypasses
    /// serde_json's deserialization recursion limit too.
    fn parse_guarded(
        base_context: Option<&ParsedContext>,
        context: &JsonValue,
        depth: usize,
    ) -> Result<ParsedContext> {
        if depth > crate::expand::MAX_EXPAND_DEPTH {
            return Err(JsonLdError::NestingTooDeep);
        }
        let mut active = base_context.cloned().unwrap_or_else(|| ParsedContext {
            id_key: "@id".to_string(),
            type_key: "@type".to_string(),
            ..Default::default()
        });

        // Ensure id_key is set
        if active.id_key.is_empty() {
            active.id_key = "@id".to_string();
        }

        // Ensure type_key is set
        if active.type_key.is_empty() {
            active.type_key = "@type".to_string();
        }

        match context {
            JsonValue::Null => Ok(ParsedContext {
                reject_unmapped_terms: active.reject_unmapped_terms,
                ..ParsedContext::new()
            }),

            JsonValue::String(s) => {
                // String context: default vocab
                active.vocab = Some(iri::add_trailing_slash(s));
                Ok(active)
            }

            JsonValue::Object(map) => {
                // Check for wrapped @context
                if let Some(inner) = map.get("@context") {
                    return Self::parse_guarded(Some(&active), inner, depth + 1);
                }
                parse_context_map(&active, map, depth)
            }

            JsonValue::Array(arr) => {
                // Sequential contexts: process in order
                for ctx in arr {
                    active = Self::parse_guarded(Some(&active), ctx, depth + 1)?;
                }
                Ok(active)
            }

            _ => Err(JsonLdError::InvalidContext {
                message: format!("Invalid context type: {context:?}"),
            }),
        }
    }
}

/// The vocabulary mapping a `@vocab` value sets, expanded as JSON-LD 1.1
/// expands it (Context Processing 5.8.3): a term or compact IRI expands, a
/// relative IRI joins the vocabulary already in effect or, with none,
/// resolves against the base, and an absolute IRI is taken as written.
/// `active` is the context before this one's term definitions.
fn compute_vocab(active: &ParsedContext, value: &JsonValue) -> Result<Option<String>> {
    match value {
        JsonValue::String(s) => Ok(resolve_vocab(active, s)),
        JsonValue::Null => Ok(None),
        _ => Err(JsonLdError::InvalidContext {
            message: format!("@vocab must be a string, got: {value:?}"),
        }),
    }
}

/// The vocabulary a `@vocab` string `s` sets, under `active`.
pub(crate) fn resolve_vocab(active: &ParsedContext, s: &str) -> Option<String> {
    let expanded = crate::expand::iri(s, active, true);
    let relative = !iri::is_absolute(&expanded) && !expanded.starts_with("_:");
    let vocab = match active.base.as_deref() {
        Some(base) if relative => Some(resolve_iri(base, &expanded)),
        _ if expanded.is_empty() => None,
        _ => Some(expanded),
    };
    if vocab.as_deref().is_some_and(has_no_path) {
        note_pathless_vocab();
    }
    vocab
}

/// An IRI with an authority and nothing after it, such as
/// `https://schema.org`: a term joined to it names another host.
fn has_no_path(iri: &str) -> bool {
    iri.split_once("://")
        .is_some_and(|(_, rest)| !rest.is_empty() && !rest.contains(['/', '?', '#']))
}

/// Log, once per process, a `@vocab` with no path. Before 5.0 a `/` was
/// added to it, so `"@vocab": "https://schema.org"` named
/// `https://schema.org/name`; joined as written, it names
/// `https://schema.orgname`.
fn note_pathless_vocab() {
    static NOTED: std::sync::Once = std::sync::Once::new();
    NOTED.call_once(|| {
        tracing::warn!(
            "a JSON-LD @vocab is an IRI with no path: since 5.0 a term joins the @vocab as \
             written, so it names another host; end the @vocab in / to keep the earlier IRIs"
        );
    });
}

/// Parse a context object (map)
fn parse_context_map(
    base: &ParsedContext,
    map: &Map<String, JsonValue>,
    depth: usize,
) -> Result<ParsedContext> {
    let mut result = base.clone();
    result.propagate = None;

    // `@base` first, so a relative `@vocab` beside it resolves against it. A
    // relative `@base` resolves against the base already in effect.
    match map.get("@base") {
        Some(JsonValue::String(s)) => {
            result.base = Some(match base.base.as_deref() {
                Some(current) => resolve_iri(current, s),
                None if fluree_vocab::iri::is_absolute_iri(s) => s.clone(),
                None => {
                    return Err(JsonLdError::InvalidContext {
                        message: format!(
                            "@base \"{s}\" is relative, and there is no base to resolve it against"
                        ),
                    })
                }
            });
        }
        Some(JsonValue::Null) => result.base = None,
        _ => {}
    }

    // First pass: extract @-prefixed keys
    for (key, value) in map {
        if let Some(keyword) = key.strip_prefix('@') {
            match keyword {
                "vocab" => {
                    result.vocab = compute_vocab(&result, value)?;
                    result.vocab_null = value.is_null();
                }
                "direction" => result.direction = Some(Direction::parse(value)?),
                "language" => {
                    result.language_null = value.is_null();
                    result.language = value.as_str().map(std::string::ToString::to_string);
                }
                "version" => {
                    result.version = value.as_f64();
                }
                "protected" => {
                    result.protected = value.as_bool();
                }
                "propagate" => {
                    result.propagate = value.as_bool();
                }
                _ => {} // Ignore unknown @-keywords
            }
        }
    }

    // Compute default vocab for resolving compact IRIs
    let default_vocab = result.vocab.clone();

    // Second pass: parse term definitions
    for (key, value) in map {
        if !key.starts_with('@') {
            let entry =
                parse_context_entry(key, value, map, base, default_vocab.as_deref(), depth)?;

            result.has_literal_aliases |=
                matches!(entry.id.as_deref(), Some("@value" | "@language"));

            // Track if this entry defines @id
            if entry.id.as_deref() == Some("@id") {
                result.id_key = key.clone();
            }

            // Track if this entry defines @type
            if entry.id.as_deref() == Some("@type") {
                result.type_key = key.clone();
            }

            // Copy entry to full IRI key if it defines a datatype
            if let Some(ref id) = entry.id {
                if entry.type_.is_some() && id != key && !entry.derived {
                    let mut derived_entry = entry.clone();
                    derived_entry.derived = true;
                    result.terms.insert(id.clone(), derived_entry);
                }
            }

            result.terms.insert(key.clone(), entry);
        }
    }

    Ok(result)
}

/// Recursively resolve term references within the same context
fn recursively_get_id(
    term: &str,
    context: &Map<String, JsonValue>,
    visited: &mut Vec<String>,
) -> Result<String> {
    // Check for cycles
    if visited.contains(&term.to_string()) {
        return Err(JsonLdError::InvalidIriMapping {
            term: term.to_string(),
            context: JsonValue::Object(context.clone()),
        });
    }

    if let Some(value) = context.get(term) {
        match value {
            JsonValue::String(s) => {
                if s == term {
                    // Self-reference is a cycle
                    return Err(JsonLdError::InvalidIriMapping {
                        term: term.to_string(),
                        context: JsonValue::Object(context.clone()),
                    });
                }
                // Check if this references another term
                if !s.contains(':') && !s.starts_with('@') {
                    visited.push(term.to_string());
                    return recursively_get_id(s, context, visited);
                }
                Ok(s.clone())
            }
            JsonValue::Object(map) => {
                if let Some(JsonValue::String(id)) = map.get("@id") {
                    Ok(id.clone())
                } else {
                    Ok(term.to_string())
                }
            }
            _ => Ok(term.to_string()),
        }
    } else {
        Ok(term.to_string())
    }
}

/// Resolve a potentially compact IRI using the context
fn resolve_compact_iri(
    value: &str,
    context: &Map<String, JsonValue>,
    base_context: &ParsedContext,
    default_vocab: Option<&str>,
) -> String {
    // Check if it's a compact IRI (has colon but not a full IRI)
    if let Some((prefix, suffix)) = iri::parse_prefix(value) {
        // Try to resolve the prefix from the context
        if let Some(prefix_val) = context.get(&prefix) {
            if let Some(prefix_iri) = prefix_val.as_str() {
                return format!("{prefix_iri}{suffix}");
            } else if let Some(map) = prefix_val.as_object() {
                if let Some(JsonValue::String(prefix_iri)) = map.get("@id") {
                    return format!("{prefix_iri}{suffix}");
                }
            }
        }
        // Try base context
        if let Some(entry) = base_context.terms.get(&prefix) {
            if let Some(ref prefix_iri) = entry.id {
                return format!("{prefix_iri}{suffix}");
            }
        }
    }

    // Not a compact IRI, check if we should prepend vocab
    if !value.starts_with('@') && !iri::any_iri(value) {
        if let Some(vocab) = default_vocab {
            return format!("{vocab}{value}");
        }
    }

    value.to_string()
}

/// Parse @type value into TypeValue
fn parse_type_value(
    value: &JsonValue,
    context: &Map<String, JsonValue>,
    base_context: &ParsedContext,
    default_vocab: Option<&str>,
) -> Result<Option<TypeValue>> {
    match value {
        JsonValue::String(s) => {
            let resolved = resolve_compact_iri(s, context, base_context, default_vocab);
            match resolved.as_str() {
                "@id" => Ok(Some(TypeValue::Id)),
                "@vocab" => Ok(Some(TypeValue::Vocab)),
                "@json" => Ok(Some(TypeValue::Json)),
                "@none" => Ok(Some(TypeValue::Uncoerced)),
                _ => Ok(Some(TypeValue::Iri(resolved))),
            }
        }
        JsonValue::Null => Ok(None),
        _ => Err(JsonLdError::InvalidContext {
            message: format!("@type must be a string, got: {value:?}"),
        }),
    }
}

/// Parse @container value
fn parse_container(value: &JsonValue) -> Result<Vec<Container>> {
    match value {
        JsonValue::String(s) => parse_container_string(s).map(|c| vec![c]),
        JsonValue::Array(arr) => {
            let mut containers = Vec::new();
            for item in arr {
                if let JsonValue::String(s) = item {
                    containers.push(parse_container_string(s)?);
                } else {
                    return Err(JsonLdError::InvalidContext {
                        message: format!("@container array items must be strings, got: {item:?}"),
                    });
                }
            }
            Ok(containers)
        }
        _ => Err(JsonLdError::InvalidContext {
            message: format!("@container must be a string or array, got: {value:?}"),
        }),
    }
}

fn parse_container_string(s: &str) -> Result<Container> {
    match s {
        "@list" => Ok(Container::List),
        "@set" => Ok(Container::Set),
        "@language" => Ok(Container::Language),
        "@index" => Ok(Container::Index),
        _ => Err(JsonLdError::InvalidContext {
            message: format!("Unknown @container value: {s}"),
        }),
    }
}

/// Parse a single context entry value
fn parse_context_entry(
    key: &str,
    value: &JsonValue,
    original_context: &Map<String, JsonValue>,
    base_context: &ParsedContext,
    default_vocab: Option<&str>,
    depth: usize,
) -> Result<ContextEntry> {
    match value {
        JsonValue::Null => Ok(ContextEntry {
            null_mapping: true,
            ..Default::default()
        }),

        JsonValue::String(s) => {
            // Resolve potentially nested references
            let mut visited = Vec::new();
            let resolved = recursively_get_id(s, original_context, &mut visited)?;
            let iri = resolve_compact_iri(&resolved, original_context, base_context, default_vocab);

            Ok(ContextEntry {
                id: Some(iri.clone()),
                is_type_definition: iri == "@type",
                ..Default::default()
            })
        }

        JsonValue::Object(map) => {
            let mut entry = ContextEntry::default();

            for (k, v) in map {
                match k.as_str() {
                    "@id" => match v {
                        JsonValue::String(s) => {
                            entry.id = Some(resolve_compact_iri(
                                s,
                                original_context,
                                base_context,
                                default_vocab,
                            ));
                        }
                        JsonValue::Null => entry.null_mapping = true,
                        _ => {}
                    },
                    "@type" => {
                        entry.type_ =
                            parse_type_value(v, original_context, base_context, default_vocab)?;
                    }
                    "@reverse" => {
                        if let JsonValue::String(s) = v {
                            entry.reverse = Some(resolve_compact_iri(
                                s,
                                original_context,
                                base_context,
                                default_vocab,
                            ));
                        }
                    }
                    "@container" => {
                        entry.container = Some(parse_container(v)?);
                    }
                    "@index" => {
                        entry.index = v.as_str().map(str::to_string);
                    }
                    "@context" => {
                        let nested = ParsedContext::parse_guarded(
                            Some(&ParsedContext::new()),
                            v,
                            depth + 1,
                        )?;
                        entry.context = Some(Box::new(nested));
                    }
                    "@direction" => entry.direction = Some(Direction::parse(v)?),
                    "@language" => {
                        if v.is_null() {
                            entry.language = Some(None); // Explicitly cleared
                        } else {
                            entry.language = Some(v.as_str().map(std::string::ToString::to_string));
                        }
                    }
                    _ => {} // Ignore unknown keys
                }
            }

            // If no @id but @type exists, infer @id from key
            if entry.id.is_none() && entry.reverse.is_none() && !entry.null_mapping {
                entry.id = Some(resolve_compact_iri(
                    key,
                    original_context,
                    base_context,
                    default_vocab,
                ));
            }

            // Check if this defines @type
            if entry.id.as_deref() == Some("@type") {
                entry.is_type_definition = true;
            }

            Ok(entry)
        }

        _ => Err(JsonLdError::InvalidContext {
            message: format!("Invalid context entry for key '{key}': {value:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_vocab::owl;
    use serde_json::json;

    /// A term definition whose `@context` nests another such definition,
    /// `depth` levels deep.
    fn nested_scoped_context(depth: usize) -> JsonValue {
        let mut ctx = json!({"leaf": "http://example.org/leaf"});
        for _ in 0..depth {
            ctx = json!({"term": {"@id": "http://example.org/term", "@context": ctx}});
        }
        ctx
    }

    /// Scoped-context nesting well below the ceiling parses.
    #[test]
    fn scoped_context_below_the_ceiling_parses() {
        ParsedContext::parse(None, &nested_scoped_context(50)).expect("must parse");
    }

    /// Scoped `@context` recursion is over the same untrusted surface as node
    /// expansion; a programmatically built value bypasses serde_json's limit,
    /// so context parsing must refuse deep nesting rather than overflow.
    #[test]
    fn deeply_nested_scoped_context_errors_cleanly() {
        let err = ParsedContext::parse(None, &nested_scoped_context(2_000))
            .expect_err("expected depth error");
        assert!(
            matches!(err, JsonLdError::NestingTooDeep),
            "expected NestingTooDeep, got: {err}"
        );
    }

    #[test]
    fn test_default_vocabularies() {
        let ctx = ParsedContext::parse(None, &json!({"@vocab": "https://schema.org/"})).unwrap();
        assert_eq!(ctx.type_key, "@type");
        assert_eq!(ctx.vocab, Some("https://schema.org/".to_string()));
    }

    #[test]
    fn test_map_context_parsing() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "owl": owl::NS,
                "ex": "http://example.org/ns#"
            }),
        )
        .unwrap();

        assert_eq!(ctx.get("owl").unwrap().id, Some(owl::NS.to_string()));
        assert_eq!(
            ctx.get("ex").unwrap().id,
            Some("http://example.org/ns#".to_string())
        );
    }

    #[test]
    fn test_dependent_context_one_level() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "nc": "http://release.niem.gov/niem/niem-core/4.0/#",
                "name": "nc:PersonName"
            }),
        )
        .unwrap();

        assert_eq!(
            ctx.get("name").unwrap().id,
            Some("http://release.niem.gov/niem/niem-core/4.0/#PersonName".to_string())
        );
    }

    #[test]
    fn test_dependent_context_two_levels() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "clri": "https://purl.imsglobal.org/spec/clr/vocab#",
                "Address": "dtAddress",
                "dtAddress": "clri:dtAddress"
            }),
        )
        .unwrap();

        assert_eq!(
            ctx.get("Address").unwrap().id,
            Some("https://purl.imsglobal.org/spec/clr/vocab#dtAddress".to_string())
        );
    }

    #[test]
    fn test_cyclic_context() {
        let result = ParsedContext::parse(None, &json!({"foo": "foo"}));
        assert!(result.is_err());
    }

    #[test]
    fn test_multiple_contexts() {
        let ctx = ParsedContext::parse(
            None,
            &json!([
                {"schema": "http://schema.org/"},
                {"owl": owl::NS, "ex": "http://example.org/ns#"}
            ]),
        )
        .unwrap();

        assert_eq!(
            ctx.get("schema").unwrap().id,
            Some("http://schema.org/".to_string())
        );
        assert_eq!(ctx.get("owl").unwrap().id, Some(owl::NS.to_string()));
    }

    #[test]
    fn test_reverse_refs() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "derivedWorks": {"@reverse": "schema:isBasedOn"}
            }),
        )
        .unwrap();

        assert_eq!(
            ctx.get("derivedWorks").unwrap().reverse,
            Some("http://schema.org/isBasedOn".to_string())
        );
    }

    #[test]
    fn test_type_only() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "ical": "http://www.w3.org/2002/12/cal/ical#",
                "xsd": "http://www.w3.org/2001/XMLSchema#",
                "ical:dtstart": {"@type": "xsd:dateTime"}
            }),
        )
        .unwrap();

        let entry = ctx.get("ical:dtstart").unwrap();
        assert_eq!(
            entry.id,
            Some("http://www.w3.org/2002/12/cal/ical#dtstart".to_string())
        );
        assert_eq!(
            entry.type_,
            Some(TypeValue::Iri(
                "http://www.w3.org/2001/XMLSchema#dateTime".to_string()
            ))
        );
    }

    #[test]
    fn test_blank_vocab() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "@base": "https://hub.flur.ee/some/ledger/",
                "@vocab": ""
            }),
        )
        .unwrap();

        assert_eq!(
            ctx.vocab,
            Some("https://hub.flur.ee/some/ledger/".to_string())
        );
    }

    fn vocab_of(context: JsonValue) -> Option<String> {
        ParsedContext::parse(None, &context).unwrap().vocab
    }

    #[test]
    fn an_absolute_vocab_is_taken_as_written() {
        for vocab in [
            "urn:ex:",
            "http://example.org/ns",
            "ex:",
            "http://example.org/ns#",
        ] {
            assert_eq!(
                vocab_of(json!({"@vocab": vocab})).as_deref(),
                Some(vocab),
                "{vocab}"
            );
        }
        assert_eq!(
            vocab_of(json!({"@base": "http://example.org/doc", "@vocab": ""})).as_deref(),
            Some("http://example.org/doc")
        );
    }

    #[test]
    fn a_vocab_expands_as_a_vocabulary_relative_iri() {
        let prefix = json!({"ex": {"@id": "http://example.org/", "@prefix": true}});
        // A compact IRI and a term expand against the context before it.
        assert_eq!(
            vocab_of(json!([prefix, {"@vocab": "ex:ns/"}])).as_deref(),
            Some("http://example.org/ns/")
        );
        assert_eq!(
            vocab_of(json!([prefix, {"@vocab": "ex"}])).as_deref(),
            Some("http://example.org/")
        );
        // A relative IRI joins the vocabulary in effect, and with none
        // resolves against the base.
        assert_eq!(
            vocab_of(json!([{"@vocab": "http://example.com/vocabulary/"}, {"@vocab": "./rel2#"}]))
                .as_deref(),
            Some("http://example.com/vocabulary/./rel2#")
        );
        assert_eq!(
            vocab_of(json!({"@base": "http://example.com/a/b/", "@vocab": "/relative"})).as_deref(),
            Some("http://example.com/relative")
        );
        // An empty @vocab is the base without its fragment.
        assert_eq!(
            vocab_of(json!({"@base": "http://example.org/ns#", "@vocab": ""})).as_deref(),
            Some("http://example.org/ns")
        );
    }

    #[test]
    fn a_vocab_with_no_path_is_noted() {
        for iri in ["https://schema.org", "http://example.org:8080"] {
            assert!(has_no_path(iri), "{iri}");
        }
        for iri in [
            "https://schema.org/",
            "http://example.org/ns",
            "http://example.org#",
            "urn:ex:",
            "file:///x",
        ] {
            assert!(!has_no_path(iri), "{iri}");
        }
    }

    #[test]
    fn a_string_context_keeps_its_slash() {
        assert_eq!(
            vocab_of(json!("https://schema.org")).as_deref(),
            Some("https://schema.org/")
        );
        // An explicit @vocab beside a base is taken as written.
        assert_eq!(
            vocab_of(json!({"@base": "http://example.org/", "@vocab": "urn:ex:"})).as_deref(),
            Some("urn:ex:")
        );
    }

    #[test]
    fn test_container_values() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "post": {"@id": "schema:blogPost", "@container": "@set"}
            }),
        )
        .unwrap();

        let entry = ctx.get("post").unwrap();
        assert_eq!(entry.container, Some(vec![Container::Set]));
    }

    #[test]
    fn test_nil_context_clears() {
        let base = ParsedContext::parse(None, &json!({"schema": "http://schema.org/"})).unwrap();
        let cleared = ParsedContext::parse(Some(&base), &JsonValue::Null).unwrap();
        assert!(cleared.terms.is_empty());
    }

    #[test]
    fn test_to_json_round_trip() {
        let original = json!({
            "@vocab": "https://schema.org/",
            "@base": "https://example.com/",
            "schema": "http://schema.org/",
            "name": {"@id": "http://schema.org/name", "@type": "@id"},
            "nick": {"@id": "http://xmlns.com/foaf/0.1/nick", "@container": "@list"},
            "derivedWorks": {"@reverse": "http://schema.org/isBasedOn"}
        });

        let parsed = ParsedContext::parse(None, &original).unwrap();
        let reconstructed = parsed.to_json();

        // Re-parse the reconstructed JSON
        let reparsed = ParsedContext::parse(None, &reconstructed).unwrap();

        // Verify structural equivalence
        assert_eq!(parsed.vocab, reparsed.vocab);
        assert_eq!(parsed.base, reparsed.base);

        // Check prefix term
        assert_eq!(
            reparsed.get("schema").unwrap().id,
            Some("http://schema.org/".to_string())
        );

        // Check @type: @id
        let name = reparsed.get("name").unwrap();
        assert_eq!(name.id, Some("http://schema.org/name".to_string()));
        assert_eq!(name.type_, Some(TypeValue::Id));

        // Check @container: @list
        let nick = reparsed.get("nick").unwrap();
        assert_eq!(nick.id, Some("http://xmlns.com/foaf/0.1/nick".to_string()));
        assert_eq!(nick.container, Some(vec![Container::List]));

        // Check @reverse
        let derived = reparsed.get("derivedWorks").unwrap();
        assert_eq!(
            derived.reverse,
            Some("http://schema.org/isBasedOn".to_string())
        );
    }

    #[test]
    fn test_to_json_empty_context() {
        let ctx = ParsedContext::new();
        assert_eq!(ctx.to_json(), JsonValue::Null);
    }

    #[test]
    fn test_to_json_simple_prefix() {
        let ctx = ParsedContext::parse(None, &json!({"ex": "http://example.org/"})).unwrap();

        let json = ctx.to_json();
        let obj = json.as_object().unwrap();
        assert_eq!(obj.get("ex").unwrap(), "http://example.org/");
    }
}
