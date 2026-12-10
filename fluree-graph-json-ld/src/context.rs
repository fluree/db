use crate::error::{JsonLdError, Result};
use crate::iri;
use fluree_vocab::iri::resolve_iri;
use serde_json::{Map, Value as JsonValue};
use std::collections::{HashMap, HashSet};

/// Validate a JSON-LD language before a separate base direction is appended.
pub(crate) fn check_language(language: &str) -> Result<()> {
    oxilangtag::LanguageTag::parse(language)
        .map(|_| ())
        .map_err(|_| JsonLdError::InvalidLanguageTag {
            tag: language.into(),
        })
}

fn language_mapping(value: &JsonValue, strict_terms: bool) -> Result<Option<String>> {
    if strict_terms && !value.is_null() {
        check_language(value.as_str().ok_or(JsonLdError::InvalidKeywordValue {
            keyword: "@language",
            reason: "a language mapping must be a string or null",
        })?)?;
    }
    Ok(value.as_str().map(str::to_owned))
}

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
            Some(d) => fluree_vocab::rdf::with_base_direction(language, d).into(),
            None => language.into(),
        }
    }
}

/// A relative definition may acquire a vocabulary when its property-scoped
/// context is applied. Until then its IRI cannot introduce a namespace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Prefix {
    #[default]
    Disabled,
    Enabled,
    Relative,
}

impl Prefix {
    fn inferred(iri: &str) -> Self {
        if iri.starts_with("_:") {
            Self::Enabled
        } else if !iri.ends_with([':', '/', '?', '#', '[', ']', '@']) || iri.starts_with('@') {
            Self::Disabled
        } else if iri::is_absolute(iri) {
            Self::Enabled
        } else {
            Self::Relative
        }
    }
}

/// A single context entry (term definition)
#[derive(Debug, Clone, Default)]
pub struct ContextEntry {
    /// The expanded IRI (@id)
    pub id: Option<String>,
    /// Whether this term may expand or compact the prefix of a compact IRI.
    pub prefix: Prefix,
    /// The datatype (@type)
    pub type_: Option<TypeValue>,
    /// The context resolved the coercion to an absolute IRI. Applying the
    /// compact-prefix heuristic to it again can misread an opaque IRI.
    pub datatype_resolved: bool,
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

/// Render a declared namespace (e.g. a SPARQL or Turtle PREFIX) as a
/// JSON-LD term definition, preserving prefixes even without a delimiter.
pub fn prefix_definition(namespace: &str) -> JsonValue {
    if Prefix::inferred(namespace) == Prefix::Enabled {
        JsonValue::String(namespace.into())
    } else {
        serde_json::json!({"@id": namespace, "@prefix": true})
    }
}

impl ContextEntry {
    /// The namespace this term can introduce in a compact IRI.
    pub fn prefix_iri(&self) -> Option<&str> {
        self.id
            .as_deref()
            .filter(|_| self.prefix == Prefix::Enabled)
    }

    /// Serialize this entry to a JSON-LD value.
    ///
    /// Returns a string when it preserves the term’s prefix eligibility, otherwise an object
    /// with `@id`, `@type`, `@reverse`, `@container`, `@language`, and/or `@context`.
    pub fn to_json(&self) -> JsonValue {
        let has_extras = self.type_.is_some()
            || self.reverse.is_some()
            || self.container.is_some()
            || self.index.is_some()
            || self.context.is_some()
            || self.language.is_some()
            || self.direction.is_some();

        if !has_extras {
            if let Some(ref id) = self.id {
                // A string definition infers prefix eligibility from its IRI.
                // Keep the object form whenever a string would change that.
                if self.prefix == Prefix::inferred(id) {
                    return JsonValue::String(id.clone());
                }
            } else {
                return JsonValue::Null;
            }
        }

        let mut obj = Map::new();

        if let Some(ref id) = self.id {
            obj.insert("@id".to_string(), JsonValue::String(id.clone()));
        } else if self.null_mapping {
            obj.insert("@id".to_string(), JsonValue::Null);
        }
        if self.prefix == Prefix::Enabled {
            obj.insert("@prefix".into(), JsonValue::Bool(true));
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
    /// The strict RDF document reader checks datatype prefixes while allowing
    /// opaque schemes in node IRIs. Transactions pass their compact-IRI
    /// policy to the expander directly.
    pub check_datatype_prefixes: bool,
    /// True if this context or a parent declared a value, language or
    /// direction alias.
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
                Some("@direction") => "@direction",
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

    /// Consume the context, yielding its declared prefix names and resolved namespaces.
    pub fn into_prefixes(self) -> impl Iterator<Item = (String, String)> {
        self.terms.into_iter().filter_map(|(term, entry)| {
            if entry.prefix == Prefix::Enabled {
                entry.id.map(|iri| (term, iri))
            } else {
                None
            }
        })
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
        Self::parse_guarded(base_context.cloned().unwrap_or_else(Self::new), context, 0)
    }

    /// Parse a fresh context with the ingest policy already active on its first entry.
    pub fn parse_with_term_policy(
        context: &JsonValue,
        reject_unmapped_terms: bool,
    ) -> Result<Self> {
        Self::parse_guarded(
            Self {
                reject_unmapped_terms,
                ..Self::new()
            },
            context,
            0,
        )
    }

    /// Depth-guarded core of [`Self::parse`]. Wrapped `@context`, sequential
    /// context arrays, and scoped `@context` term definitions all recurse
    /// through here, so one counter bounds every context-parse cycle against
    /// [`crate::expand::MAX_EXPAND_DEPTH`] — the same stack-overflow ceiling
    /// node expansion uses, since a programmatically built context bypasses
    /// serde_json's deserialization recursion limit too.
    fn parse_guarded(
        mut active: ParsedContext,
        context: &JsonValue,
        depth: usize,
    ) -> Result<ParsedContext> {
        if depth > crate::expand::MAX_EXPAND_DEPTH {
            return Err(JsonLdError::NestingTooDeep);
        }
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
                check_datatype_prefixes: active.check_datatype_prefixes,
                ..ParsedContext::new()
            }),

            JsonValue::String(s) => {
                if active.reject_unmapped_terms {
                    return Err(JsonLdError::InvalidContext {
                        message: "string @context is unsupported in strict mode. Use an inline context or an explicit @vocab".into(),
                    });
                }
                // Fluree shorthand for a default vocabulary.
                active.vocab = Some(iri::add_trailing_slash(s));
                Ok(active)
            }

            JsonValue::Object(map) => {
                if map.contains_key("@import") {
                    return Err(unsupported_import());
                }
                // Check for wrapped @context
                if let Some(inner) = map.get("@context") {
                    return Self::parse_guarded(active, inner, depth + 1);
                }
                parse_context_map(active, map, depth)
            }

            JsonValue::Array(arr) => {
                // Sequential contexts: process in order
                for ctx in arr {
                    active = Self::parse_guarded(active, ctx, depth + 1)?;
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
        Some(base)
            if relative && (!active.reject_unmapped_terms || iri::valid_reference(&expanded)) =>
        {
            Some(resolve_iri(base, &expanded))
        }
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

fn unsupported_import() -> JsonLdError {
    JsonLdError::InvalidKeywordValue {
        keyword: "@import",
        reason: "imported contexts are unsupported. Supply their term definitions inline",
    }
}

/// Parse a context object (map)
fn parse_context_map(
    mut result: ParsedContext,
    map: &Map<String, JsonValue>,
    depth: usize,
) -> Result<ParsedContext> {
    result.propagate = None;

    // `@base` first, so a relative `@vocab` beside it resolves against it. A
    // relative `@base` resolves against the base already in effect.
    match map.get("@base") {
        Some(JsonValue::String(s)) => {
            if result.reject_unmapped_terms && !iri::valid_reference(s) {
                return Err(JsonLdError::InvalidIri { iri: s.clone() });
            }
            result.base = Some(match result.base.as_deref() {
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
                    result.language = language_mapping(value, result.reject_unmapped_terms)?;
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

    // Resolve local dependencies before their users, regardless of member order.
    let mut definitions = TermDefinitions {
        local: map,
        context: &mut result,
        defined: HashSet::new(),
        resolving: Vec::new(),
        depth,
    };
    for (key, value) in map {
        if !key.starts_with('@') {
            definitions.define(key, value)?;
        }
    }
    for key in map.keys().filter(|key| !key.starts_with('@')) {
        if let Some(entry) = result.terms.get(key) {
            result.has_literal_aliases |= matches!(
                entry.id.as_deref(),
                Some("@value" | "@language" | "@direction")
            );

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
                if entry.type_.is_some() && !map.contains_key(id) {
                    let mut derived_entry = entry.clone();
                    derived_entry.derived = true;
                    derived_entry.prefix = Prefix::Disabled;
                    result.terms.insert(id.clone(), derived_entry);
                }
            }
        }
    }
    Ok(result)
}

struct TermDefinitions<'a, 'base> {
    local: &'a Map<String, JsonValue>,
    context: &'base mut ParsedContext,
    defined: HashSet<&'a str>,
    resolving: Vec<&'a str>,
    depth: usize,
}

impl<'a> TermDefinitions<'a, '_> {
    fn define(&mut self, key: &'a str, value: &'a JsonValue) -> Result<()> {
        if self.defined.contains(key) {
            return Ok(());
        }
        if self.resolving.contains(&key) {
            return Err(JsonLdError::InvalidIriMapping {
                term: key.into(),
                context: JsonValue::Object(self.local.clone()),
            });
        }
        if self.depth + self.resolving.len() > crate::expand::MAX_EXPAND_DEPTH {
            return Err(JsonLdError::NestingTooDeep);
        }
        self.resolving.push(key);
        let entry = self.parse_entry(key, value)?;
        self.resolving.pop();
        self.context.terms.insert(key.to_owned(), entry);
        self.defined.insert(key);
        Ok(())
    }

    fn lookup(&mut self, term: &'a str) -> Result<Option<&ContextEntry>> {
        if let Some(definition) = self.local.get(term) {
            self.define(term, definition)?;
        }
        Ok(self.context.get(term))
    }

    fn expand_mapping(&mut self, value: &'a str, resolve_term: bool) -> Result<String> {
        if value.starts_with('@') || value.starts_with("_:") {
            return Ok(value.into());
        }
        if let Some((prefix, suffix)) = iri::split_prefix(value) {
            // Create Term Definition (step 15) gives an explicitly declared
            // compact term its own mapping even when the leading term is not
            // a general-purpose prefix. It grants no other suffix that mapping.
            let entry = self.lookup(prefix)?;
            let namespace = if resolve_term {
                entry.and_then(ContextEntry::prefix_iri)
            } else {
                entry
                    .and_then(|e| e.id.as_deref())
                    .filter(|id| !id.starts_with('@'))
            };
            if let Some(ns) = namespace {
                return Ok(format!("{ns}{suffix}"));
            }
        } else if !iri::any_iri(value) {
            if resolve_term {
                if let Some(id) = self.lookup(value)?.and_then(|entry| entry.id.as_ref()) {
                    return Ok(id.clone());
                }
            }
            if let Some(vocab) = &self.context.vocab {
                return Ok(format!("{vocab}{value}"));
            }
        }
        Ok(value.into())
    }

    fn parse_entry(&mut self, key: &'a str, value: &'a JsonValue) -> Result<ContextEntry> {
        match value {
            JsonValue::Null => Ok(ContextEntry {
                null_mapping: true,
                ..Default::default()
            }),
            JsonValue::String(s) => {
                let iri = self.expand_mapping(s, true)?;
                Ok(ContextEntry {
                    // "_:" introduces a blank node. ":" is Fluree's empty prefix.
                    prefix: if key != "_" && (key == ":" || !key.contains([':', '/'])) {
                        Prefix::inferred(&iri)
                    } else {
                        Prefix::Disabled
                    },
                    is_type_definition: iri == "@type",
                    id: Some(iri),
                    ..Default::default()
                })
            }
            JsonValue::Object(map) => {
                let mut entry = ContextEntry::default();

                for (k, v) in map {
                    match k.as_str() {
                        "@id" => match v {
                            JsonValue::String(s) => {
                                entry.id = Some(self.expand_mapping(s, s != key)?);
                            }
                            JsonValue::Null => entry.null_mapping = true,
                            _ => {}
                        },
                        "@import" => return Err(unsupported_import()),
                        "@prefix" => {
                            if key.contains([':', '/']) {
                                return Err(JsonLdError::InvalidContext {
                                    message: format!(
                                        "@prefix requires a term without ':' or '/', got {key:?}"
                                    ),
                                });
                            }
                            entry.prefix = match v.as_bool() {
                                Some(true) => Prefix::Enabled,
                                Some(false) => Prefix::Disabled,
                                None => {
                                    return Err(JsonLdError::InvalidKeywordValue {
                                        keyword: "@prefix",
                                        reason: "expected a boolean",
                                    })
                                }
                            };
                        }
                        "@type" => {
                            entry.type_ = match v {
                                JsonValue::String(s) => {
                                    let mapped = self.expand_mapping(s, true)?;
                                    entry.datatype_resolved =
                                        s != &mapped && iri::is_absolute(&mapped);
                                    Some(match mapped.as_str() {
                                        "@id" => TypeValue::Id,
                                        "@vocab" => TypeValue::Vocab,
                                        "@json" => TypeValue::Json,
                                        "@none" => TypeValue::Uncoerced,
                                        iri => TypeValue::Iri(iri.into()),
                                    })
                                }
                                JsonValue::Null => None,
                                _ => {
                                    return Err(JsonLdError::InvalidContext {
                                        message: format!("@type must be a string, got: {v:?}"),
                                    })
                                }
                            };
                        }
                        "@reverse" => {
                            if let JsonValue::String(s) = v {
                                entry.reverse = Some(self.expand_mapping(s, true)?);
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
                                ParsedContext {
                                    reject_unmapped_terms: self.context.reject_unmapped_terms,
                                    check_datatype_prefixes: self.context.check_datatype_prefixes,
                                    ..ParsedContext::new()
                                },
                                v,
                                self.depth + self.resolving.len(),
                            )?;
                            entry.context = Some(Box::new(nested));
                        }
                        "@direction" => entry.direction = Some(Direction::parse(v)?),
                        "@language" => {
                            entry.language =
                                Some(language_mapping(v, self.context.reject_unmapped_terms)?);
                        }
                        _ => {} // Ignore unknown keys
                    }
                }

                // If no @id but @type exists, infer @id from key
                if entry.id.is_none() && entry.reverse.is_none() && !entry.null_mapping {
                    entry.id = Some(self.expand_mapping(key, false)?);
                }

                if entry.prefix == Prefix::Enabled
                    && entry.id.as_deref().is_none_or(|id| id.starts_with('@'))
                {
                    return Err(JsonLdError::InvalidContext {
                        message: format!("@prefix on {key:?} requires an IRI mapping"),
                    });
                }

                if key == "_" {
                    entry.prefix = Prefix::Disabled;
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
