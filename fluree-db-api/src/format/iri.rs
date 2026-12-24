//! IRI compaction utilities
//!
//! This module provides `IriCompactor` for converting Sids to IRIs and
//! compacting them using @context prefix mappings via the json-ld library.
//!
//! When a namespace exists in `Db.namespaces()` but has no prefix alias in
//! the query's `@context`, a short prefix is auto-derived from the namespace
//! URI so that every IRI in the database gets a compact display form.

use fluree_db_core::{NamespaceTable, Sid};
use fluree_db_query::binding::Binding;
use fluree_graph_json_ld::{ContextCompactor, ParsedContext};
use fluree_vocab::namespaces;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use super::json_write::escape_json_into;
use super::{FormatError, Result};

/// Context for compacting IRIs using the json-ld library and Db namespace codes.
///
/// The compactor performs two operations:
/// 1. **Decode**: Convert a Sid (namespace_code + name) to a full IRI using Db.namespaces()
/// 2. **Compact**: Use a precomputed [`ContextCompactor`] to replace IRI prefixes with @context aliases
///
/// When a namespace has no explicit prefix in the query context, a short prefix
/// is auto-derived from the namespace URI (e.g., `https://dblp.org/rec/` → `rec:`).
/// This ensures every IRI in the database gets a readable compact form.
///
/// The reverse lookup table is built once at construction time and reused
/// for every IRI compacted through this instance.
#[derive(Debug, Clone)]
pub struct IriCompactor {
    /// Namespace code -> IRI prefix (from Db.namespaces())
    ///
    /// Example: `2 -> "http://www.w3.org/2001/XMLSchema#"`
    ///
    /// Shared (not cloned) from the snapshot so building a compactor per query
    /// is a refcount bump, not a deep copy of the whole namespace table.
    namespace_codes: Arc<NamespaceTable>,

    /// Parsed @context from the query (for advanced access / @reverse lookups)
    context: ParsedContext,

    /// Precomputed reverse lookup for fast IRI → compact-form compaction
    compactor: ContextCompactor,

    /// @reverse term definitions: maps full IRI → compact term name.
    /// Built once at construction for reverse property compaction.
    reverse_terms: HashMap<String, String>,

    /// Auto-derived prefixes for namespaces not covered by the @context.
    /// Sorted longest-first for greedy matching (same strategy as ContextCompactor).
    ///
    /// Built **lazily** on first display-compaction call. `build_fallback_prefixes`
    /// iterates the entire DB namespace table (thousands of entries for datasets
    /// like BSBM that mint a namespace per IRI path segment) and sorts it, but the
    /// result is consumed *only* by the CLI / commit-builder display paths
    /// (`compact_for_display`, `effective_prefixes`). The server query formatters
    /// (SPARQL XML/JSON, TSV/CSV) never touch it, so they must not pay this
    /// per-query construction cost — hence the `OnceLock`.
    fallback_prefixes: OnceLock<Vec<(String, String)>>,

    /// When true the writer is rendering one of the W3C result serializations
    /// (SPARQL Results JSON / CSV / TSV), so every node reference must come out
    /// as the absolute IRI: those formats carry no prefix map and no `@base` slot,
    /// so a CURIE or a relative reference in one of them cannot be expanded back
    /// by the consumer (issue #45).
    ///
    /// Carried on the compactor rather than passed alongside it because the
    /// term-rendering helpers (`sparql::write_term`, `delimited::write_binding_cell`)
    /// receive the compactor and nothing else — including on the NDJSON streaming
    /// path, which has no `FormatterConfig` in scope.
    ///
    /// Defaults **false** (compact), matching every JSON-LD-flavored formatter.
    /// [`crate::FormatterConfig::absolute_iris`] is what sets it and documents
    /// where the boundary sits; it also governs the strict `datatype` rule for
    /// string-backed literals.
    absolute_iris: bool,
}

/// A node a binding names, however the query produced it: a stored node by its
/// SID, or a node held as its IRI, such as a cross-ledger match, an IRI an
/// expression built, a `GRAPH` variable's graph, a federated `SERVICE` row or a
/// search hit.
#[derive(Debug, Clone, Copy)]
pub enum NodeRef<'a> {
    Sid(&'a Sid),
    Iri(&'a str),
}

impl<'a> NodeRef<'a> {
    /// The node `binding` names, or `None` when it names none. This is the one
    /// place a binding's variant decides how its node is written.
    pub fn of(binding: &'a Binding) -> Option<Self> {
        match binding {
            Binding::Sid { sid, .. } => Some(Self::Sid(sid)),
            Binding::IriMatch { iri, .. } | Binding::Iri(iri) => Some(Self::Iri(iri)),
            // Listed rather than `_`, so a new variant that names a node is a
            // build error here instead of an arm in each writer.
            Binding::Unbound
            | Binding::Poisoned
            | Binding::Lit { .. }
            | Binding::EncodedLit { .. }
            | Binding::EncodedSid { .. }
            | Binding::EncodedPid { .. }
            | Binding::Grouped(_)
            | Binding::Path { .. }
            | Binding::Rel(_)
            | Binding::List(_)
            | Binding::Map(_) => None,
        }
    }
}

impl IriCompactor {
    /// Build a compactor from Db namespace codes and a ParsedContext.
    ///
    /// Precomputes the reverse lookup tables so that every subsequent
    /// `compact_vocab_iri` / `compact_id_iri` call is a pure lookup.
    ///
    /// For namespaces in `namespace_codes` that have no matching prefix in
    /// the context, a short prefix is auto-derived from the namespace URI — but
    /// that table is built lazily on first display use (see `fallback_prefixes`),
    /// so constructing a compactor for a query is independent of DB namespace count.
    pub fn new(namespace_codes: Arc<NamespaceTable>, context: &ParsedContext) -> Self {
        let compactor = ContextCompactor::new(context);
        let reverse_terms = build_reverse_terms(context);
        Self {
            namespace_codes,
            context: context.clone(),
            compactor,
            reverse_terms,
            // Lazily built on first display-compaction call — see field docs.
            fallback_prefixes: OnceLock::new(),
            absolute_iris: false,
        }
    }

    /// Build a compactor with just namespace codes (no @context compaction).
    ///
    /// No fallback prefixes are generated — IRIs come through uncompacted.
    /// Use `new()` with a `ParsedContext` to enable compaction.
    pub fn from_namespaces(namespace_codes: Arc<NamespaceTable>) -> Self {
        let default_ctx = ParsedContext::default();
        let compactor = ContextCompactor::new(&default_ctx);
        Self {
            namespace_codes,
            context: default_ctx,
            compactor,
            reverse_terms: HashMap::new(),
            // Empty default context → lazy build yields no fallbacks (unchanged behavior).
            fallback_prefixes: OnceLock::new(),
            absolute_iris: false,
        }
    }

    /// Select the strict W3C result-format profile: absolute IRIs, and the
    /// tightened `datatype` rule for string-backed literals. Builder-style; see
    /// the `absolute_iris` field docs and [`crate::FormatterConfig::absolute_iris`].
    pub fn with_absolute_iris(mut self, enabled: bool) -> Self {
        self.absolute_iris = enabled;
        self
    }

    /// True when this render must emit absolute IRIs (a W3C result format).
    pub fn emits_absolute_iris(&self) -> bool {
        self.absolute_iris
    }

    /// A node a result value names, as this render writes it: the absolute IRI
    /// under the W3C profile ([`emits_absolute_iris`](Self::emits_absolute_iris)),
    /// otherwise as [`compact_node`](Self::compact_node) writes it.
    ///
    /// The JSON-LD, typed JSON, SPARQL JSON and CSV/TSV writers write every
    /// node reference through here (the streamed JSON-LD and typed JSON
    /// writers through [`push_node_json`](Self::push_node_json)), so a node
    /// reads the same whether the query read it from storage or computed it. SPARQL XML writes only absolute
    /// IRIs and streams a SID from the namespace table instead.
    pub fn render_node<'a>(&self, node: NodeRef<'a>) -> Result<Cow<'a, str>> {
        if !self.absolute_iris {
            return self.compact_node(node);
        }
        Ok(match node {
            NodeRef::Sid(sid) => Cow::Owned(self.decode_sid(sid)?),
            NodeRef::Iri(iri) => Cow::Borrowed(iri),
        })
    }

    /// [`render_node`](Self::render_node) appended to `out` as a quoted JSON
    /// string, streaming the compacted pieces rather than building the
    /// compacted string. The JSON-LD and typed JSON writers write a node this
    /// way.
    pub(crate) fn push_node_json(&self, out: &mut String, node: NodeRef<'_>) -> Result<()> {
        let decoded;
        let iri = match node {
            NodeRef::Iri(iri) => iri,
            NodeRef::Sid(sid) => {
                decoded = self.decode_sid(sid)?;
                decoded.as_str()
            }
        };
        out.push('"');
        if self.absolute_iris {
            escape_json_into(out, iri);
        } else {
            for piece in self.compactor.compact_id_parts(iri).pieces() {
                escape_json_into(out, piece);
            }
        }
        out.push('"');
        Ok(())
    }

    /// A node as an `@id`: shortened by the context's prefixes and `@base`,
    /// never by a term (#2233) or `@vocab` (#1280). A JSON-LD document writes
    /// its node identifiers this way under any result profile, since it carries
    /// its `@context`.
    pub fn compact_node<'a>(&self, node: NodeRef<'a>) -> Result<Cow<'a, str>> {
        Ok(match node {
            NodeRef::Sid(sid) => Cow::Owned(self.compact_id_sid(sid)?),
            NodeRef::Iri(iri) => self.compactor.compact_id_cow(iri),
        })
    }

    /// Lazily-built auto-derived fallback prefixes (see the `fallback_prefixes` field).
    ///
    /// Building this iterates the entire DB namespace table, so it is deferred
    /// until a display-compaction path (`compact_for_display` / `effective_prefixes`)
    /// actually needs it. The query result formatters never call this.
    fn fallback_prefixes(&self) -> &[(String, String)] {
        self.fallback_prefixes
            .get_or_init(|| build_fallback_prefixes(&self.namespace_codes, &self.context))
    }

    /// Decode a Sid to a full IRI.
    ///
    /// Returns an error if the namespace code is not registered (this indicates
    /// a serious invariant violation: we should never have Sids we cannot decode).
    pub fn decode_sid(&self, sid: &Sid) -> Result<String> {
        if namespaces::is_full_iri(sid.namespace_code) {
            return Ok(sid.name.to_string());
        }
        let prefix = self
            .namespace_codes
            .prefix(sid.namespace_code)
            .ok_or(FormatError::UnknownNamespace(sid.namespace_code))?;
        Ok(format!("{}{}", prefix, sid.name))
    }

    /// Decode a Sid to a full IRI as a shared string. Empty/overflow
    /// namespace codes — and any namespace whose prefix is empty — return
    /// the Sid's own name: a refcount bump, no allocation. That is the hot
    /// path once Cypher identifiers default to namespace 0 (no prefix),
    /// and the general path still pays only one allocation per distinct
    /// Sid instead of one per use.
    pub fn decode_sid_shared(&self, sid: &Sid) -> Result<std::sync::Arc<str>> {
        if namespaces::is_full_iri(sid.namespace_code) {
            return Ok(std::sync::Arc::clone(&sid.name));
        }
        let prefix = self
            .namespace_codes
            .prefix(sid.namespace_code)
            .ok_or(FormatError::UnknownNamespace(sid.namespace_code))?;
        if prefix.is_empty() {
            return Ok(std::sync::Arc::clone(&sid.name));
        }
        Ok(std::sync::Arc::from(format!("{}{}", prefix, sid.name)))
    }

    /// Look up the namespace prefix for a Sid without allocating.
    ///
    /// Returns `Ok(Some(prefix))` for a registered namespace — the full IRI is
    /// `prefix` followed by `sid.name`, which a formatter can stream directly
    /// instead of paying [`decode_sid`](Self::decode_sid)'s `format!`
    /// allocation. Returns `Ok(None)` for the EMPTY / OVERFLOW namespaces, where
    /// `sid.name` is itself the verbatim IRI (and may be a `_:` blank-node
    /// label). Errors on an unregistered namespace code, exactly as `decode_sid`.
    ///
    /// Blank-node caveat: the `BLANK_NODE` namespace is registered with the
    /// `"_:"` prefix, so a blank node returns `Some("_:")` — NOT `None`. A
    /// consumer that frames `Some(prefix)` as a `<uri>` / `@id` must special-case
    /// the `"_:"` prefix (or `sid.namespace_code == namespaces::BLANK_NODE`).
    pub fn namespace_prefix(&self, sid: &Sid) -> Result<Option<&str>> {
        if namespaces::is_full_iri(sid.namespace_code) {
            return Ok(None);
        }
        self.namespace_codes
            .prefix(sid.namespace_code)
            .map(Some)
            .ok_or(FormatError::UnknownNamespace(sid.namespace_code))
    }

    /// Compact a **forward** predicate / @type IRI using the @context (vocab rules).
    ///
    /// Handles:
    /// - Exact term matches (e.g., `"Person"` ← `"http://schema.org/Person"`)
    /// - Prefix matches (e.g., `"schema:xyz"` ← `"http://schema.org/xyz"`)
    /// - @vocab handling (bare terms for vocab-prefixed IRIs)
    ///
    /// Does NOT consult `@reverse` term definitions — those are direction-specific
    /// and would corrupt output when a forward predicate's IRI matches a reverse
    /// alias's target. Use [`compact_reverse_iri`](Self::compact_reverse_iri) when
    /// formatting an edge in the reverse direction.
    ///
    /// Returns the compacted form or the full IRI if no match.
    pub fn compact_vocab_iri(&self, iri: &str) -> String {
        self.compactor.compact_vocab(iri)
    }

    /// Compact an IRI for an `@id` position.
    ///
    /// Per JSON-LD rules, terms and `@vocab` must NOT compact node identifiers;
    /// only explicit prefixes and `@base` are allowed.
    pub fn compact_id_iri(&self, iri: &str) -> String {
        self.compactor.compact_id(iri)
    }

    /// Decode a Sid and compact it for an `@id` position.
    ///
    /// The `@id` counterpart to [`compact_sid`](Self::compact_sid): it decodes
    /// the SID to a full IRI and then compacts via `@base` + explicit
    /// prefixes only — never a term or `@vocab`. Per JSON-LD 1.1, those govern
    /// predicates and `@type` values, but must NOT shorten node identifiers, so
    /// every `@id` / node-reference output site uses this instead of
    /// `compact_sid`.
    pub fn compact_id_sid(&self, sid: &Sid) -> Result<String> {
        let iri = self.decode_sid(sid)?;
        // The decoded IRI is the answer when nothing shortens it.
        let compacted = match self.compactor.compact_id_cow(&iri) {
            Cow::Borrowed(_) => None,
            Cow::Owned(compacted) => Some(compacted),
        };
        Ok(compacted.unwrap_or(iri))
    }

    /// Compact an IRI for **display purposes** (CLI table/CSV output).
    ///
    /// Like `compact_vocab_iri`, but also tries auto-derived fallback prefixes
    /// for namespaces that have no explicit context prefix. These synthetic
    /// prefixes are suitable for human-readable output but should NOT be used
    /// in structured formats (JSON-LD, SPARQL JSON) where consumers need to
    /// know the prefix mappings.
    pub fn compact_for_display(&self, iri: &str) -> String {
        let result = self.compactor.compact_vocab(iri);
        if result == iri {
            if let Some(compacted) = self.try_fallback(iri) {
                return compacted;
            }
        }
        result
    }

    /// Decode a Sid and compact as a forward predicate / @type value.
    ///
    /// This is the most common operation for formatting.
    pub fn compact_sid(&self, sid: &Sid) -> Result<String> {
        let iri = self.decode_sid(sid)?;
        Ok(self.compact_vocab_iri(&iri))
    }

    /// Compact an IRI string (already decoded) as a forward predicate.
    ///
    /// Used for IriMatch bindings where the canonical IRI is already available.
    pub fn compact_iri(&self, iri: &str) -> Result<String> {
        Ok(self.compact_vocab_iri(iri))
    }

    /// Compact an IRI for a **reverse-direction** edge key.
    ///
    /// Prefers `@reverse` aliases from the context. Falls back to forward
    /// vocab compaction if no reverse alias exists (producing the bare
    /// predicate IRI — the caller should still treat it as reverse).
    pub fn compact_reverse_iri(&self, iri: &str) -> String {
        if let Some(term) = self.reverse_terms.get(iri) {
            return term.clone();
        }
        self.compactor.compact_vocab(iri)
    }

    /// Decode a Sid and compact as a reverse-direction edge key.
    pub fn compact_reverse_sid(&self, sid: &Sid) -> Result<String> {
        let iri = self.decode_sid(sid)?;
        Ok(self.compact_reverse_iri(&iri))
    }

    /// Decode a Sid and compact for display (with fallback prefixes).
    pub fn compact_sid_for_display(&self, sid: &Sid) -> Result<String> {
        let iri = self.decode_sid(sid)?;
        Ok(self.compact_for_display(&iri))
    }

    /// A node for display, however the query produced it: compacted with
    /// the fallback prefixes, as [`compact_for_display`](Self::compact_for_display).
    pub fn display_node(&self, node: NodeRef<'_>) -> Result<String> {
        match node {
            NodeRef::Sid(sid) => self.compact_sid_for_display(sid),
            NodeRef::Iri(iri) => self.compact_iri_for_display(iri),
        }
    }

    /// Compact an IRI string for display (with fallback prefixes).
    pub fn compact_iri_for_display(&self, iri: &str) -> Result<String> {
        Ok(self.compact_for_display(iri))
    }

    /// The `Sid` the ledger stores `iri` as
    /// ([`NamespaceTable::encode_iri_strict`]), for a schema lookup that
    /// starts from a full IRI. `None` for an IRI the ledger cannot hold.
    pub fn try_encode_iri(&self, iri: &str) -> Option<Sid> {
        self.namespace_codes.encode_iri_strict(iri)
    }

    /// Check if a namespace code is registered
    pub fn has_namespace(&self, code: u16) -> bool {
        self.namespace_codes.contains_code(code)
    }

    /// Get the ParsedContext (for advanced use)
    pub fn context(&self) -> &ParsedContext {
        &self.context
    }

    /// Get the precomputed compactor (for constructing closures)
    pub fn ctx_compactor(&self) -> &ContextCompactor {
        &self.compactor
    }

    /// Build the effective prefix → IRI map used by this compactor.
    ///
    /// Combines prefixes from the `@context` (term definitions that look like
    /// namespace prefixes) with auto-derived fallback prefixes. This is the
    /// authoritative map that matches what `compact_for_display` actually uses.
    pub fn effective_prefixes(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();

        // 1. Context term definitions that are simple prefix mappings
        for (term, entry) in &self.context.terms {
            if let Some(iri) = entry.prefix_iri() {
                map.insert(term.clone(), iri.to_owned());
            }
        }

        // 2. Fallback prefixes (auto-derived for uncovered namespaces)
        for (ns_iri, prefix_name) in self.fallback_prefixes() {
            map.entry(prefix_name.clone())
                .or_insert_with(|| ns_iri.clone());
        }

        map
    }

    /// Try to compact an IRI using the auto-derived fallback prefixes.
    fn try_fallback(&self, iri: &str) -> Option<String> {
        for (ns_iri, prefix_name) in self.fallback_prefixes() {
            if iri.starts_with(ns_iri.as_str()) {
                let suffix = &iri[ns_iri.len()..];
                return Some(format!("{prefix_name}:{suffix}"));
            }
        }
        None
    }
}

/// Build a map of @reverse IRI → term name for fast reverse-property lookup.
///
/// If multiple terms define @reverse for the same IRI, the lexicographically
/// smallest term name wins (deterministic).
fn build_reverse_terms(context: &ParsedContext) -> HashMap<String, String> {
    let mut map: HashMap<String, String> = HashMap::new();
    for (key, entry) in &context.terms {
        if let Some(ref rev_iri) = entry.reverse {
            map.entry(rev_iri.clone())
                .and_modify(|existing| {
                    if key < existing {
                        *existing = key.clone();
                    }
                })
                .or_insert_with(|| key.clone());
        }
    }
    map
}

/// Build auto-derived prefix names for namespaces in `namespace_codes` that
/// have no matching prefix in the query context.
///
/// Only generates fallbacks when the context is non-empty (has terms, @vocab,
/// or @base), indicating the user/query established some prefix context.
/// For empty contexts (no @context at all), returns an empty vec so that
/// IRIs come through uncompacted.
///
/// For each unmapped namespace URI, derives a short prefix from the URI's
/// last meaningful path segment (e.g., `https://dblp.org/rec/` → `rec`).
/// Conflicts with existing context prefixes are resolved by appending a
/// numeric suffix (e.g., `rec2`).
///
/// Returns entries sorted longest-first for greedy matching.
fn build_fallback_prefixes(
    namespace_codes: &NamespaceTable,
    context: &ParsedContext,
) -> Vec<(String, String)> {
    // Only auto-derive when the context is non-empty — if the user/query
    // didn't establish any prefix context, don't impose synthetic prefixes.
    if context.terms.is_empty() && context.vocab.is_none() && context.base.is_none() {
        return Vec::new();
    }
    // Collect all namespace URIs that already have a context prefix.
    let covered_iris: HashSet<&str> = context
        .terms
        .values()
        .filter_map(|entry| entry.prefix_iri())
        .collect();

    // Also treat @vocab and @base as covered.
    let mut covered = covered_iris;
    if let Some(ref vocab) = context.vocab {
        covered.insert(vocab.as_str());
    }
    if let Some(ref base) = context.base {
        covered.insert(base.as_str());
    }

    // Collect existing prefix names to avoid conflicts.
    let mut used_names: HashSet<String> = context.terms.keys().cloned().collect();

    let mut fallbacks: Vec<(String, String)> = Vec::new();

    // Sort by namespace code for deterministic prefix generation.
    let mut ns_entries: Vec<_> = namespace_codes.iter().collect();
    ns_entries.sort_by_key(|(code, _)| *code);

    for (_code, ns_iri) in ns_entries {
        // Skip empty namespace (internal blank node namespace).
        if ns_iri.is_empty() {
            continue;
        }
        // Skip namespaces that end with neither `/` nor `#` — not standard prefixes.
        if !ns_iri.ends_with('/') && !ns_iri.ends_with('#') {
            continue;
        }
        // Skip if the context already covers this namespace.
        if covered.contains(ns_iri) {
            continue;
        }

        let base_name = derive_prefix_name(ns_iri);
        if base_name.is_empty() {
            continue;
        }

        // Resolve conflicts with existing prefix names.
        let name = if !used_names.contains(&base_name) {
            base_name.clone()
        } else {
            let mut counter = 2u32;
            loop {
                let candidate = format!("{base_name}{counter}");
                if !used_names.contains(&candidate) {
                    break candidate;
                }
                counter += 1;
            }
        };

        used_names.insert(name.clone());
        fallbacks.push((ns_iri.to_string(), name));
    }

    // Sort longest-first for greedy matching (most specific prefix wins).
    fallbacks.sort_by_key(|b| std::cmp::Reverse(b.0.len()));
    fallbacks
}

/// Derive a short prefix name from a namespace URI.
///
/// Extracts the last meaningful path segment:
/// - `https://dblp.org/rec/` → `rec`
/// - `http://www.w3.org/2001/XMLSchema#` → `xmlschema`
/// - `http://schema.org/` → `schema`
/// - `https://example.org/ns/vocab/` → `vocab`
///
/// For domain-only URIs (e.g., `http://schema.org/`), uses the domain's
/// first label (before the first dot, excluding `www`).
///
/// Filters to ASCII alphanumeric characters and lowercases the result.
fn derive_prefix_name(ns_iri: &str) -> String {
    // Strip trailing `/` or `#`
    let trimmed = ns_iri.trim_end_matches(['/', '#']);

    // Find the last path segment
    let segment = trimmed.rsplit(['/', '#', ':']).next().unwrap_or("");

    // If the segment looks like a domain (contains dots), extract the meaningful part.
    // e.g., "schema.org" → "schema", "www.w3.org" → "w3"
    let effective = if segment.contains('.') {
        segment
            .split('.')
            .find(|&part| !part.is_empty() && part != "www" && part != "com" && part != "org")
            .unwrap_or(segment)
    } else {
        segment
    };

    // Filter to alphanumeric, lowercase
    let name: String = effective
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect::<String>()
        .to_lowercase();

    // Avoid very short or numeric-only names
    if name.len() < 2 || name.chars().all(|c| c.is_ascii_digit()) {
        return String::new();
    }

    name
}

/// A shared namespace table of `codes`, for a test's compactor.
#[cfg(test)]
pub(crate) fn test_table(codes: HashMap<u16, String>) -> Arc<NamespaceTable> {
    Arc::new(NamespaceTable::from_code_map(&codes, Default::default()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_vocab::{rdf, xsd};
    use serde_json::json;

    fn table(codes: HashMap<u16, String>) -> NamespaceTable {
        NamespaceTable::from_code_map(&codes, Default::default())
    }

    /// An IRI is looked up under the `Sid` the ledger stores it as, the
    /// table's own split, also where a longer registered prefix matches it.
    #[test]
    fn try_encode_iri_encodes_as_the_namespace_table_does() {
        let namespaces = Arc::new(table(HashMap::from([
            (100, "http://example.org/".to_string()),
            (101, "http://example.org/na".to_string()),
        ])));
        let compactor = IriCompactor::from_namespaces(Arc::clone(&namespaces));
        let iri = "http://example.org/name";
        assert_eq!(compactor.try_encode_iri(iri), Some(Sid::new(100, "name")));
        assert_eq!(
            compactor.try_encode_iri(iri),
            namespaces.encode_iri_strict(iri)
        );
        assert_eq!(compactor.try_encode_iri("http://elsewhere.example/x"), None);
    }

    fn make_test_namespaces() -> NamespaceTable {
        let mut map = HashMap::new();
        map.insert(0, String::new());
        map.insert(2, xsd::NS.to_string());
        map.insert(3, rdf::NS.to_string());
        map.insert(17, "http://schema.org/".to_string());
        map.insert(100, "http://example.org/".to_string());
        table(map)
    }

    fn make_test_context() -> ParsedContext {
        ParsedContext::parse(
            None,
            &json!({
                "xsd": xsd::NS,
                "rdf": rdf::NS,
                "schema": "http://schema.org/",
                "ex": "http://example.org/"
            }),
        )
        .unwrap()
    }

    #[test]
    fn test_decode_sid() {
        let compactor = IriCompactor::from_namespaces(Arc::new(make_test_namespaces()));

        let sid = Sid::new(2, "string");
        assert_eq!(
            compactor.decode_sid(&sid).unwrap(),
            "http://www.w3.org/2001/XMLSchema#string".to_string()
        );

        let sid = Sid::new(100, "Person");
        assert_eq!(
            compactor.decode_sid(&sid).unwrap(),
            "http://example.org/Person".to_string()
        );

        // Unknown namespace
        let sid = Sid::new(999, "unknown");
        assert!(matches!(
            compactor.decode_sid(&sid),
            Err(FormatError::UnknownNamespace(999))
        ));
    }

    #[test]
    fn test_compact_iri_with_context() {
        let compactor = IriCompactor::new(Arc::new(make_test_namespaces()), &make_test_context());

        // Prefix matches via @context
        assert_eq!(compactor.compact_vocab_iri(xsd::STRING), "xsd:string");

        assert_eq!(compactor.compact_vocab_iri(rdf::TYPE), "rdf:type");

        assert_eq!(
            compactor.compact_vocab_iri("http://schema.org/Person"),
            "schema:Person"
        );

        assert_eq!(
            compactor.compact_vocab_iri("http://example.org/myThing"),
            "ex:myThing"
        );
    }

    #[test]
    fn test_compact_iri_no_match() {
        let compactor = IriCompactor::new(Arc::new(make_test_namespaces()), &make_test_context());

        // No matching prefix - returns full IRI
        assert_eq!(
            compactor.compact_vocab_iri("http://unknown.org/something"),
            "http://unknown.org/something"
        );
    }

    #[test]
    fn test_compact_sid() {
        let compactor = IriCompactor::new(Arc::new(make_test_namespaces()), &make_test_context());

        // Known namespace with @context prefix
        let sid = Sid::new(2, "string");
        assert_eq!(compactor.compact_sid(&sid).unwrap(), "xsd:string");

        let sid = Sid::new(17, "Person");
        assert_eq!(compactor.compact_sid(&sid).unwrap(), "schema:Person");
    }

    #[test]
    fn test_compact_without_context() {
        let compactor = IriCompactor::from_namespaces(Arc::new(make_test_namespaces()));

        // No @context and no fallback — IRIs come through uncompacted
        let sid = Sid::new(2, "string");
        assert_eq!(
            compactor.compact_sid(&sid).unwrap(),
            "http://www.w3.org/2001/XMLSchema#string"
        );
    }

    #[test]
    fn test_fallback_prefixes_for_unmapped_namespaces() {
        // Context only has "ex" for example.org, but DB also has schema.org
        let mut namespaces = HashMap::new();
        namespaces.insert(100, "http://example.org/".to_string());
        namespaces.insert(101, "http://schema.org/".to_string());
        namespaces.insert(102, "https://dblp.org/rec/".to_string());

        let context = ParsedContext::parse(
            None,
            &json!({
                "ex": "http://example.org/"
            }),
        )
        .unwrap();

        let compactor = IriCompactor::new(Arc::new(table(namespaces)), &context);

        // Context prefix works via standard method
        assert_eq!(
            compactor.compact_vocab_iri("http://example.org/Person"),
            "ex:Person"
        );

        // Standard method does NOT use fallback
        assert_eq!(
            compactor.compact_vocab_iri("http://schema.org/name"),
            "http://schema.org/name"
        );

        // Display method DOES use fallback
        assert_eq!(
            compactor.compact_for_display("http://schema.org/name"),
            "schema:name"
        );
        assert_eq!(
            compactor.compact_for_display("https://dblp.org/rec/conf/sigir/123"),
            "rec:conf/sigir/123"
        );
    }

    #[test]
    fn test_fallback_prefix_conflict_resolution() {
        let mut namespaces = HashMap::new();
        namespaces.insert(100, "http://a.org/foo/".to_string());
        namespaces.insert(101, "http://b.org/foo/".to_string());
        namespaces.insert(102, "http://example.org/".to_string());

        // Need a non-empty context to trigger fallback generation
        let context = ParsedContext::parse(None, &json!({"ex": "http://example.org/"})).unwrap();
        let compactor = IriCompactor::new(Arc::new(table(namespaces)), &context);

        // Both derive "foo", but one should get "foo" and the other "foo2"
        let a = compactor.compact_for_display("http://a.org/foo/bar");
        let b = compactor.compact_for_display("http://b.org/foo/bar");

        assert!(a.ends_with(":bar"), "expected prefix:bar, got {a}");
        assert!(b.ends_with(":bar"), "expected prefix:bar, got {b}");
        assert_ne!(a, b, "should have different prefixes");
    }

    /// Regression for #1280: `@vocab` governs predicate / `@type` compaction,
    /// but must NOT shorten `@id` node identifiers. An `@id` IRI that falls
    /// under `@vocab` keeps its full IRI; explicit prefixes and `@base` still
    /// apply to `@id`.
    #[test]
    fn test_compact_id_does_not_apply_vocab() {
        let mut namespaces = HashMap::new();
        namespaces.insert(100, "http://example.org/lists/".to_string());
        namespaces.insert(101, "http://example.org/items/".to_string());
        namespaces.insert(102, "http://base.example/".to_string());
        let context = ParsedContext::parse(
            None,
            &json!({
                "@vocab": "http://example.org/lists/",
                "@base": "http://base.example/",
                "items": "http://example.org/items/"
            }),
        )
        .unwrap();
        let compactor = IriCompactor::new(Arc::new(table(namespaces)), &context);

        // SID under @vocab: the @id path must NOT collapse it to the bare term.
        let summer = Sid::new(100, "summer"); // http://example.org/lists/summer
        assert_eq!(
            compactor.compact_id_sid(&summer).unwrap(),
            "http://example.org/lists/summer"
        );
        // Predicate / @type path: @vocab DOES shorten it (unchanged behavior).
        assert_eq!(compactor.compact_sid(&summer).unwrap(), "summer");

        // @id still honors explicit prefixes.
        let q1 = Sid::new(101, "q1"); // http://example.org/items/q1
        assert_eq!(compactor.compact_id_sid(&q1).unwrap(), "items:q1");

        // @id still honors @base (relative form).
        let thing = Sid::new(102, "thing"); // http://base.example/thing
        assert_eq!(compactor.compact_id_sid(&thing).unwrap(), "thing");

        // The IRI-string variant matches the SID variant for @id positions.
        assert_eq!(
            compactor.compact_id_iri("http://example.org/lists/summer"),
            "http://example.org/lists/summer"
        );
    }

    /// `compact_id_iri` compacts an IRI string purely from the query context's
    /// declared prefix: the namespace-code map need not contain the namespace,
    /// and an undeclared namespace (`rdf:type`) stays a full IRI.
    #[test]
    fn test_compact_id_iri_is_context_driven_not_namespace_map() {
        // Namespace-code map deliberately WITHOUT the edw# vocabulary namespace.
        let mut namespaces = HashMap::new();
        namespaces.insert(0, String::new());
        namespaces.insert(2, xsd::NS.to_string());
        // Context DECLARES edw: (as a SPARQL PREFIX / @context would).
        let context =
            ParsedContext::parse(None, &json!({ "edw": "http://ns.fluree.dev/edw#" })).unwrap();
        let compactor = IriCompactor::new(Arc::new(table(namespaces)), &context);

        assert_eq!(
            compactor.compact_id_iri("http://ns.fluree.dev/edw#name"),
            "edw:name"
        );
        assert_eq!(
            compactor.compact_id_iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"),
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
        );
    }

    /// Every binding that names a node is a `NodeRef`, and nothing else is.
    #[test]
    fn a_node_ref_is_any_binding_that_names_a_node() {
        let sid = Sid::new(100, "alice");
        let iri = "http://example.org/alice";
        assert!(matches!(
            NodeRef::of(&Binding::sid(sid.clone())),
            Some(NodeRef::Sid(s)) if *s == sid
        ));
        assert!(matches!(NodeRef::of(&Binding::iri(iri)), Some(NodeRef::Iri(i)) if i == iri));
        let matched = Binding::IriMatch {
            iri: Arc::from(iri),
            primary_sid: sid.clone(),
            ledger_alias: Arc::from("ledger:main"),
        };
        assert!(matches!(NodeRef::of(&matched), Some(NodeRef::Iri(i)) if i == iri));
        assert!(NodeRef::of(&Binding::Unbound).is_none());
        assert!(NodeRef::of(&Binding::lit(
            fluree_db_core::FlakeValue::String(iri.into()),
            Sid::xsd_string()
        ))
        .is_none());
    }

    /// A node renders the same whether it is held by its SID or by its IRI:
    /// compacted by the context's prefixes and `@base` but not `@vocab` under
    /// the display profile, absolute under the W3C profile. A blank node keeps
    /// its label, and a JSON-LD document compacts under either profile.
    #[test]
    fn a_node_renders_alike_by_sid_or_by_iri() {
        let context = make_test_context();
        let display = IriCompactor::new(Arc::new(make_test_namespaces()), &context);
        let w3c = display.clone().with_absolute_iris(true);
        let sid = Sid::new(100, "alice");
        let iri = display.decode_sid(&sid).unwrap();
        for compactor in [&display, &w3c] {
            assert_eq!(
                compactor.render_node(NodeRef::Sid(&sid)).unwrap(),
                compactor.render_node(NodeRef::Iri(&iri)).unwrap(),
            );
            assert_eq!(compactor.render_node(NodeRef::Iri("_:b0")).unwrap(), "_:b0");
            assert_eq!(
                compactor.compact_node(NodeRef::Iri(&iri)).unwrap(),
                display.compact_id_iri(&iri)
            );
        }
        assert_eq!(display.render_node(NodeRef::Iri(&iri)).unwrap(), "ex:alice");
        assert_eq!(w3c.render_node(NodeRef::Iri(&iri)).unwrap(), iri);
    }

    /// `push_node_json` writes what `render_node` renders, quoted and escaped,
    /// for every compacted form and under either profile.
    #[test]
    fn a_streamed_node_is_the_rendered_node_as_json() {
        let context = ParsedContext::parse(
            None,
            &serde_json::json!({
                "ex": "http://example.org/",
                "home": "http://example.org/home",
                "@base": "http://base.example/doc#"
            }),
        )
        .unwrap();
        let display = IriCompactor::new(Arc::new(make_test_namespaces()), &context);
        let w3c = display.clone().with_absolute_iris(true);
        let sid = Sid::new(100, "alice");
        let nodes = [
            NodeRef::Sid(&sid),
            NodeRef::Iri("http://example.org/home"),
            NodeRef::Iri("http://example.org/a\"b"),
            NodeRef::Iri("http://base.example/doc#frag"),
            NodeRef::Iri("urn:unmatched"),
            NodeRef::Iri("_:b0"),
        ];
        for compactor in [&display, &w3c] {
            for node in nodes {
                let mut streamed = String::new();
                compactor.push_node_json(&mut streamed, node).unwrap();
                let rendered = compactor.render_node(node).unwrap();
                assert_eq!(
                    streamed,
                    serde_json::to_string(&*rendered).unwrap(),
                    "{node:?}"
                );
            }
        }
    }

    /// With BOTH `@base` and `@vocab` set to distinct namespaces, each governs
    /// only its own position: `@base` shortens `@id` node identifiers, `@vocab`
    /// shortens predicate / `@type` values, and neither bleeds into the other's
    /// position.
    ///
    /// NOTE: `@base` *also* participates in vocab compaction as Fluree's
    /// fallback vocabulary — a bare `@type`/predicate in an `@base`-only context
    /// (no `@vocab`) is expanded against `@base` on insert and must round-trip
    /// back through `@base` on output. So a predicate IRI that happens to fall
    /// under `@base` does compact to a relative term; that is intentional and is
    /// exercised end-to-end by `it_query_misc::base_context_parity`. The
    /// asymmetry that matters for #1280 is the reverse: `@vocab` must NEVER
    /// shorten an `@id`.
    #[test]
    fn test_base_and_vocab_govern_their_own_positions() {
        let mut namespaces = HashMap::new();
        namespaces.insert(100, "https://flur.ee/base/".to_string());
        namespaces.insert(101, "https://flur.ee/vocab/".to_string());
        let context = ParsedContext::parse(
            None,
            &json!({
                "@base": "https://flur.ee/base/",
                "@vocab": "https://flur.ee/vocab/"
            }),
        )
        .unwrap();
        let compactor = IriCompactor::new(Arc::new(table(namespaces)), &context);

        let under_base = Sid::new(100, "alice"); // https://flur.ee/base/alice
        let under_vocab = Sid::new(101, "bob"); //  https://flur.ee/vocab/bob

        // @id position: @base applies (relative form); @vocab must NOT.
        assert_eq!(compactor.compact_id_sid(&under_base).unwrap(), "alice");
        assert_eq!(
            compactor.compact_id_sid(&under_vocab).unwrap(),
            "https://flur.ee/vocab/bob",
            "#1280: @vocab must not shorten an @id node identifier"
        );

        // Predicate / @type position: @vocab applies (bare term).
        assert_eq!(compactor.compact_sid(&under_vocab).unwrap(), "bob");
        // ...and @base acts as the vocab fallback here (intentional, see note).
        assert_eq!(compactor.compact_sid(&under_base).unwrap(), "alice");
    }

    #[test]
    fn test_derive_prefix_name() {
        assert_eq!(derive_prefix_name("https://dblp.org/rec/"), "rec");
        assert_eq!(
            derive_prefix_name("http://www.w3.org/2001/XMLSchema#"),
            "xmlschema"
        );
        assert_eq!(derive_prefix_name("http://schema.org/"), "schema");
        assert_eq!(derive_prefix_name("http://example.org/ns/vocab/"), "vocab");
        // Too short
        assert_eq!(derive_prefix_name("http://example.org/a/"), "");
        // Numeric only
        assert_eq!(derive_prefix_name("http://example.org/2001/"), "");
    }
}
