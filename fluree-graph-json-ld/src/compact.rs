use crate::context::ParsedContext;
use rustc_hash::FxHashMap;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// A precomputed lookup table for efficient IRI compaction.
///
/// Namespace IRI entries are sorted longest-first so the most specific
/// prefix always wins (e.g. `http://schema.org/Person/` before
/// `http://schema.org/`). This produces the shortest possible compact
/// form for every IRI.
///
/// Build once from a `ParsedContext`, then call `compact_vocab()` or
/// `compact_id()` for each IRI — no per-call HashMap rebuilds.
#[derive(Debug, Clone)]
pub struct ContextCompactor {
    /// Full IRI → the term defined for exactly that IRI.
    exact: ExactTerms,
    /// Namespaces for a property or type, sorted longest-first for greedy
    /// matching.
    prefixes_vocab: Vec<(String, Namespace)>,
    /// The same without `@vocab`, for an `@id`.
    prefixes_id: Vec<(String, Namespace)>,
}

/// The terms defined for exactly one IRI, keyed by that IRI. Most are
/// namespace IRIs, so a node IRI almost never matches one; `lengths` lets a
/// lookup skip the hash when no key has the IRI's length.
#[derive(Debug, Clone, Default)]
struct ExactTerms {
    /// Hashed with Fx rather than SipHash: the keys are the caller's own
    /// context terms.
    terms: FxHashMap<String, String>,
    /// Bit `min(len, 63)` is set for the length of each key.
    lengths: u64,
}

impl ExactTerms {
    fn length_bit(len: usize) -> u64 {
        1 << len.min(63)
    }

    fn get(&self, iri: &str) -> Option<&str> {
        if self.lengths & Self::length_bit(iri.len()) == 0 {
            return None;
        }
        self.terms.get(iri).map(String::as_str)
    }
}

impl FromIterator<(String, String)> for ExactTerms {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(entries: I) -> Self {
        let terms: FxHashMap<String, String> = entries.into_iter().collect();
        let lengths = terms
            .keys()
            .fold(0, |bits, iri| bits | Self::length_bit(iri.len()));
        Self { terms, lengths }
    }
}

/// An IRI as a context compacts it, borrowed from the context (`'c`) and the
/// IRI (`'a`), so a writer can stream it without building the string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactIri<'c, 'a> {
    /// Nothing shortens the IRI: the IRI itself.
    Unchanged(&'a str),
    /// The term defined for exactly this IRI.
    Term(&'c str),
    /// `term:suffix`.
    Prefixed(&'c str, &'a str),
    /// The suffix alone: a term under `@vocab`, or a reference under an
    /// `@base` ending in `/`.
    Suffix(&'a str),
    /// `#suffix`: a reference under an `@base` ending in `#`.
    Fragment(&'a str),
}

impl<'a> CompactIri<'_, 'a> {
    /// The compacted form in order, as up to three pieces; write them one
    /// after another (escaping each) to write the whole.
    pub fn pieces(&self) -> [&str; 3] {
        match *self {
            Self::Unchanged(iri) => [iri, "", ""],
            Self::Term(term) => [term, "", ""],
            Self::Prefixed(term, suffix) => [term, ":", suffix],
            Self::Suffix(suffix) => [suffix, "", ""],
            Self::Fragment(suffix) => ["#", suffix, ""],
        }
    }

    /// The compacted form, borrowed only when nothing shortened the IRI.
    pub fn into_cow(self) -> Cow<'a, str> {
        match self {
            Self::Unchanged(iri) => Cow::Borrowed(iri),
            Self::Term(term) => Cow::Owned(term.to_string()),
            Self::Prefixed(term, suffix) => {
                let mut compacted = String::with_capacity(term.len() + 1 + suffix.len());
                compacted.push_str(term);
                compacted.push(':');
                compacted.push_str(suffix);
                Cow::Owned(compacted)
            }
            Self::Suffix(suffix) => Cow::Owned(suffix.to_string()),
            Self::Fragment(suffix) => Cow::Owned(format!("#{suffix}")),
        }
    }
}

/// What shortens IRIs that start with a namespace.
#[derive(Debug, Clone)]
enum Namespace {
    /// A prefix term: `term:suffix`.
    Term(String),
    /// `@vocab`: the suffix alone, as a term.
    Vocab,
    /// `@base`: the suffix as a reference resolving back against the base.
    Base,
}

impl ContextCompactor {
    /// Build a compactor from a parsed JSON-LD context.
    ///
    /// Precomputes the lookup tables so that repeated `compact_vocab` /
    /// `compact_id` calls are pure lookups with no allocation beyond the
    /// result string.
    pub fn new(context: &ParsedContext) -> Self {
        let exact = context
            .terms
            .iter()
            .filter(|(_, entry)| !entry.derived)
            .filter_map(|(term, entry)| Some((entry.id.clone()?, term.clone())))
            .collect();
        Self {
            exact,
            prefixes_vocab: namespaces(context, true),
            prefixes_id: namespaces(context, false),
        }
    }

    /// Compact an IRI using @vocab rules (for property names, @type values).
    ///
    /// Tries exact match first, then longest-prefix match. @vocab and @base
    /// both participate as implicit prefixes.
    pub fn compact_vocab(&self, iri: &str) -> String {
        compact_with(&self.exact, &self.prefixes_vocab, iri, None, true)
            .into_cow()
            .into_owned()
    }

    /// Compact an IRI for an `@id` position.
    ///
    /// Per JSON-LD rules, `@vocab` must NOT shorten node identifiers, and a
    /// term is used only when compacting vocabulary. Only an explicit prefix
    /// with a non-empty suffix, or `@base`, may shorten an `@id`.
    pub fn compact_id(&self, iri: &str) -> String {
        self.compact_id_cow(iri).into_owned()
    }

    /// [`compact_id`](Self::compact_id), borrowing `iri` when nothing
    /// shortens it.
    pub fn compact_id_cow<'a>(&self, iri: &'a str) -> Cow<'a, str> {
        self.compact_id_parts(iri).into_cow()
    }

    /// [`compact_id`](Self::compact_id) as borrowed pieces, for a writer
    /// that streams the result rather than keeping it.
    pub fn compact_id_parts<'c, 'a>(&'c self, iri: &'a str) -> CompactIri<'c, 'a> {
        // `vocab` is false: an exact term in `@id` is a relative IRI.
        compact_with(&self.exact, &self.prefixes_id, iri, None, false)
    }

    /// Create a compaction closure suitable for APIs that expect `Fn(&str) -> String`.
    ///
    /// Optionally tracks which context entries were actually used (for
    /// producing a minimal output context): a term under its name, and the
    /// vocabulary and base under `@vocab` and `@base`.
    pub fn vocab_fn(
        &self,
        used: Option<Arc<Mutex<HashMap<String, String>>>>,
    ) -> impl Fn(&str) -> String + '_ {
        move |iri: &str| {
            compact_with(&self.exact, &self.prefixes_vocab, iri, used.as_ref(), true)
                .into_cow()
                .into_owned()
        }
    }
}

/// Core compaction: exact match (vocabulary only) → longest prefix → `iri`
/// itself, borrowed, recording in `used` the context entry that shortened
/// the IRI. `allow_exact` is false for an `@id`: JSON-LD selects a term
/// only when `vocab` is true.
fn compact_with<'c, 'a>(
    exact: &'c ExactTerms,
    prefixes: &'c [(String, Namespace)],
    iri: &'a str,
    used: Option<&Arc<Mutex<HashMap<String, String>>>>,
    allow_exact: bool,
) -> CompactIri<'c, 'a> {
    let note = |key: &str, value: &str| {
        if let Some(mut guard) = used.and_then(|used| used.lock().ok()) {
            guard.insert(key.to_string(), value.to_string());
        }
    };

    if allow_exact {
        if let Some(term) = exact.get(iri) {
            note(term, iri);
            return CompactIri::Term(term);
        }
    }

    for (namespace, shortens) in prefixes {
        let Some(suffix) = iri.strip_prefix(namespace.as_str()) else {
            continue;
        };
        let (compacted, key) = match shortens {
            // `prefix:` with an empty suffix is not a compact IRI. The
            // namespace equals the IRI, so this definition cannot be a prefix.
            Namespace::Term(_) if suffix.is_empty() => (None, ""),
            Namespace::Term(term) if term == ":" => {
                (Some(CompactIri::Prefixed("", suffix)), term.as_str())
            }
            Namespace::Term(term) => (Some(CompactIri::Prefixed(term, suffix)), term.as_str()),
            Namespace::Vocab => (vocab_term(suffix), "@vocab"),
            Namespace::Base => (base_reference(namespace, suffix), "@base"),
        };
        if let Some(compacted) = compacted {
            note(key, namespace);
            return compacted;
        }
    }

    CompactIri::Unchanged(iri)
}

/// The reference that resolves against `base` (RFC 3986) back to `base`
/// followed by `suffix`: `#suffix` under a base ending in `#`, the suffix
/// itself under one ending in `/`, and `None` for a suffix resolution would
/// read differently (a leading `/`, a scheme-like first segment, a dot
/// segment).
fn base_reference<'a>(base: &str, suffix: &'a str) -> Option<CompactIri<'static, 'a>> {
    if base.ends_with('#') {
        return Some(CompactIri::Fragment(suffix));
    }
    let path = suffix.split(['?', '#']).next().unwrap_or("");
    let first_segment = path.split('/').next().unwrap_or("");
    let reads_back = !path.starts_with('/')
        && !first_segment.contains(':')
        && !path.split('/').any(|s| s == "." || s == "..");
    reads_back.then_some(CompactIri::Suffix(suffix))
}

/// The term that expands against the vocabulary back to the vocabulary
/// followed by `suffix`, and `None` for a suffix that is empty or holds a
/// `:`, which reads as a compact or absolute IRI.
fn vocab_term(suffix: &str) -> Option<CompactIri<'static, '_>> {
    (!suffix.is_empty() && !suffix.contains(':')).then_some(CompactIri::Suffix(suffix))
}

/// The namespaces a context shortens IRIs by, longest first. An eligible prefix term uses its mapped IRI.
/// A base ends in `/` or `#`; `@vocab` joins as written, so it is one
/// whatever it ends in. For one IRI the vocabulary wins over the base (a
/// property shortened by the base's rule, `#name`, reads back as a
/// reference) and both win over a term.
fn namespaces(context: &ParsedContext, include_vocab: bool) -> Vec<(String, Namespace)> {
    let ends_a_namespace = |iri: &str| iri.ends_with('/') || iri.ends_with('#');
    let mut by_iri: HashMap<String, Namespace> = context
        .terms
        .iter()
        .filter_map(|(term, entry)| {
            Some((
                entry.prefix_iri()?.to_owned(),
                Namespace::Term(term.clone()),
            ))
        })
        .collect();
    if let Some(base) = context.base.as_ref().filter(|b| ends_a_namespace(b)) {
        by_iri.insert(base.clone(), Namespace::Base);
    }
    if let Some(vocab) = context.vocab.as_ref().filter(|_| include_vocab) {
        by_iri.insert(vocab.clone(), Namespace::Vocab);
    }
    let mut namespaces: Vec<_> = by_iri.into_iter().collect();
    namespaces.sort_by_key(|(iri, _)| std::cmp::Reverse(iri.len()));
    namespaces
}

// ---------------------------------------------------------------------------
// Convenience functions (delegate to ContextCompactor)
// ---------------------------------------------------------------------------

/// Create a compaction function from a parsed context.
///
/// For repeated compaction, prefer building a [`ContextCompactor`] directly.
pub fn compact_fn(
    context: &ParsedContext,
    used: Option<Arc<Mutex<HashMap<String, String>>>>,
) -> impl Fn(&str) -> String + '_ {
    let compactor = ContextCompactor::new(context);
    move |iri: &str| {
        compact_with(
            &compactor.exact,
            &compactor.prefixes_vocab,
            iri,
            used.as_ref(),
            true,
        )
        .into_cow()
        .into_owned()
    }
}

/// Compact an IRI using a context (convenience; rebuilds lookup per call).
///
/// For repeated compaction, prefer [`ContextCompactor::compact_vocab`].
pub fn compact(iri: &str, context: &ParsedContext) -> String {
    let c = ContextCompactor::new(context);
    c.compact_vocab(iri)
}

/// Compact an IRI for `@id` position (convenience; rebuilds lookup per call).
///
/// For repeated compaction, prefer [`ContextCompactor::compact_id`].
pub fn compact_id(iri: &str, context: &ParsedContext) -> String {
    let c = ContextCompactor::new(context);
    c.compact_id(iri)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_compact_exact_match() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "REPLACE": "http://schema.org/Person",
                "x": "schema:x"
            }),
        )
        .unwrap();

        assert_eq!(compact("http://schema.org/x", &ctx), "x");
        assert_eq!(compact("http://schema.org/Person", &ctx), "REPLACE");
    }

    #[test]
    fn test_compact_prefix_match() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "REPLACE": "http://schema.org/Person"
            }),
        )
        .unwrap();

        assert_eq!(compact("http://schema.org/xyz", &ctx), "schema:xyz");
    }

    /// An `@id` equal to a declared prefix is the IRI, not the bare prefix.
    /// JSON-LD uses a term only in vocabulary position; in `@id` the bare
    /// name is a relative IRI. A longer IRI under that prefix still compacts,
    /// and a node term that is not a prefix stays absolute there too.
    #[test]
    fn an_id_equal_to_a_prefix_namespace_stays_absolute() {
        let ns = "https://ns.flur.ee/business/";
        let ctx = ParsedContext::parse(
            None,
            &json!({"b": ns, "rdfs": "http://www.w3.org/2000/01/rdf-schema#"}),
        )
        .unwrap();
        let compactor = ContextCompactor::new(&ctx);
        assert_eq!(compactor.compact_id(ns), ns);
        assert_eq!(compactor.compact_id_parts(ns), CompactIri::Unchanged(ns));
        let account = format!("{ns}Account");
        assert_eq!(compactor.compact_id(&account), "b:Account");
        assert_eq!(crate::expand::iri("b:Account", &ctx, false), account);
        assert_eq!(compactor.compact_vocab(ns), "b");

        let me = ParsedContext::parse(None, &json!({"me": "http://example.org/me"})).unwrap();
        let me_c = ContextCompactor::new(&me);
        assert_eq!(
            me_c.compact_id("http://example.org/me"),
            "http://example.org/me"
        );
        assert_eq!(me_c.compact_vocab("http://example.org/me"), "me");
    }

    /// An `@id` compaction borrows the IRI when no term or prefix shortens it.
    #[test]
    fn an_unshortened_id_is_borrowed() {
        let ctx = ParsedContext::parse(
            None,
            &json!({"schema": "http://schema.org/", "me": "http://example.org/me"}),
        )
        .unwrap();
        let compactor = ContextCompactor::new(&ctx);
        let unmatched = "http://elsewhere.example/y";
        assert!(matches!(compactor.compact_id_cow(unmatched), Cow::Borrowed(i) if i == unmatched));
        assert!(matches!(
            compactor.compact_id_cow("http://schema.org/x"),
            Cow::Owned(c) if c == "schema:x"
        ));
        // A term is vocabulary. In `@id` the same IRI stays absolute.
        assert!(matches!(
            compactor.compact_id_cow("http://example.org/me"),
            Cow::Borrowed(i) if i == "http://example.org/me"
        ));
    }

    #[test]
    fn test_compact_vocab() {
        let ctx = ParsedContext::parse(None, &json!("https://schema.org")).unwrap();

        assert_eq!(compact("https://schema.org/name", &ctx), "name");
    }

    #[test]
    fn a_vocab_ending_in_neither_slash_nor_hash_compacts() {
        let ctx = ParsedContext::parse(None, &json!({"@vocab": "urn:ex:", "p": "urn:p:"})).unwrap();
        assert_eq!(compact("urn:ex:name", &ctx), "name");
        // A colon is also a prefix delimiter.
        assert_eq!(compact("urn:p:x", &ctx), "p:x");
    }

    #[test]
    fn a_vocab_name_holding_a_colon_stays_whole() {
        let ctx = ParsedContext::parse(None, &json!({"@vocab": "urn:ex:"})).unwrap();
        assert_eq!(compact("urn:ex:a:b", &ctx), "urn:ex:a:b");
        let f = compact_fn(&ctx, None);
        assert_eq!(f("urn:ex:a:b"), "urn:ex:a:b");
        assert_eq!(f("urn:ex:a"), "a");
    }

    #[test]
    fn an_equal_base_leaves_properties_to_the_vocab() {
        for ns in ["http://example.org/ns#", "urn:ex:"] {
            let ctx = ParsedContext::parse(None, &json!({"@base": ns, "@vocab": ns})).unwrap();
            let name = format!("{ns}name");
            assert_eq!(compact(&name, &ctx), "name", "under {ns}");
            assert_eq!(crate::expand::iri("name", &ctx, true), name);
        }
        // An id still compacts by the base.
        let ns = "http://example.org/ns#";
        let ctx = ParsedContext::parse(None, &json!({"@base": ns, "@vocab": ns})).unwrap();
        assert_eq!(compact_id("http://example.org/ns#alice", &ctx), "#alice");
    }

    /// The base and the vocabulary are namespaces, not terms: an IRI equal to
    /// one compacts as any IRI under it does, or stays whole.
    #[test]
    fn an_iri_equal_to_the_base_or_vocab_reads_back() {
        let ctx = ParsedContext::parse(None, &json!({"@vocab": "urn:ex:"})).unwrap();
        assert_eq!(compact("urn:ex:", &ctx), "urn:ex:");
        for (base, compacted) in [
            ("http://example.org/dir/", ""),
            ("http://example.org/ns#", "#"),
            ("http://example.org/doc", "http://example.org/doc"),
        ] {
            let ctx = ParsedContext::parse(None, &json!({"@base": base})).unwrap();
            assert_eq!(compact_id(base, &ctx), compacted, "under {base}");
            assert_eq!(crate::expand::iri(compacted, &ctx, false), base);
        }
    }

    #[test]
    fn tracking_names_the_vocab_and_base_by_their_keywords() {
        let ctx = ParsedContext::parse(
            None,
            &json!({"@vocab": "urn:ex:", "@base": "http://example.org/"}),
        )
        .unwrap();
        let used = Arc::new(Mutex::new(HashMap::new()));
        let f = compact_fn(&ctx, Some(used.clone()));
        assert_eq!(f("urn:ex:name"), "name");
        assert_eq!(f("http://example.org/alice"), "alice");
        let used = used.lock().unwrap();
        assert_eq!(used.get("@vocab").map(String::as_str), Some("urn:ex:"));
        assert_eq!(
            used.get("@base").map(String::as_str),
            Some("http://example.org/")
        );
    }

    #[test]
    fn test_compact_no_match() {
        let ctx = ParsedContext::parse(None, &json!({"schema": "http://schema.org/"})).unwrap();

        assert_eq!(compact("schemas", &ctx), "schemas");
        assert_eq!(
            compact("http://example.org/ns#blah", &ctx),
            "http://example.org/ns#blah"
        );
    }

    #[test]
    fn test_compact_nil_clears() {
        let ctx = ParsedContext::parse(
            None,
            &json!([
                {"schema": "http://schema.org/", "REPLACE": "http://schema.org/Person"},
                null
            ]),
        )
        .unwrap();

        // After nil, context should be cleared
        assert_eq!(compact("http://schema.org/x", &ctx), "http://schema.org/x");
    }

    #[test]
    fn test_compact_fn_with_tracking() {
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "schema": "http://schema.org/",
                "REPLACE": "http://schema.org/Person"
            }),
        )
        .unwrap();

        let used = Arc::new(Mutex::new(HashMap::new()));
        let f = compact_fn(&ctx, Some(used.clone()));

        assert_eq!(f("http://schema.org/name"), "schema:name");
        {
            let guard = used.lock().unwrap();
            assert_eq!(guard.get("schema"), Some(&"http://schema.org/".to_string()));
        }

        assert_eq!(f("http://schema.org/Person"), "REPLACE");
        {
            let guard = used.lock().unwrap();
            assert_eq!(
                guard.get("REPLACE"),
                Some(&"http://schema.org/Person".to_string())
            );
        }
    }

    /// An `@id` compacted against `@base` expands back to the same IRI; one
    /// that would not stays whole.
    #[test]
    fn base_compaction_expands_back() {
        let cases = [
            ("http://b.org/ns#", "http://b.org/ns#alice", "#alice"),
            ("http://b.org/dir/", "http://b.org/dir/alice", "alice"),
            ("http://b.org/dir/", "http://b.org/dir/a/b?q#f", "a/b?q#f"),
            (
                "http://b.org/dir/",
                "http://b.org/dir//x",
                "http://b.org/dir//x",
            ),
            (
                "http://b.org/dir/",
                "http://b.org/dir/a:b",
                "http://b.org/dir/a:b",
            ),
            (
                "http://b.org/dir/",
                "http://b.org/dir/../x",
                "http://b.org/dir/../x",
            ),
        ];
        for (base, iri, compacted) in cases {
            let ctx = ParsedContext::parse(None, &json!({"@base": base})).unwrap();
            assert_eq!(compact_id(iri, &ctx), compacted, "{iri} under {base}");
            assert_eq!(crate::expand::iri(compacted, &ctx, false), iri);
        }
    }

    #[test]
    fn compact_id_parts_borrow_each_form_and_join_as_compact_id() {
        let long = format!("http://example.org/{}", "x".repeat(80));
        let ctx = ParsedContext::parse(
            None,
            &json!({
                "ex": "http://example.org/ns/",
                "home": "http://example.org/ns/home",
                "longTerm": long,
                "@base": "http://example.org/doc#"
            }),
        )
        .unwrap();
        let compactor = ContextCompactor::new(&ctx);
        let long_miss = format!("http://example.org/{}", "y".repeat(80));
        let cases = [
            (
                "http://example.org/ns/home",
                CompactIri::Prefixed("ex", "home"),
            ),
            (
                "http://example.org/ns/alice",
                CompactIri::Prefixed("ex", "alice"),
            ),
            ("http://example.org/doc#frag", CompactIri::Fragment("frag")),
            ("urn:other", CompactIri::Unchanged("urn:other")),
            // An exact term is not an `@id`. Past 63 bytes the vocabulary
            // path still hashes: every length shares one bit.
            (long.as_str(), CompactIri::Unchanged(long.as_str())),
            (
                long_miss.as_str(),
                CompactIri::Unchanged(long_miss.as_str()),
            ),
        ];
        for (iri, expected) in cases {
            let parts = compactor.compact_id_parts(iri);
            assert_eq!(parts, expected, "{iri}");
            assert_eq!(parts.pieces().concat(), compactor.compact_id(iri), "{iri}");
        }
        assert_eq!(compactor.compact_vocab(&long), "longTerm");
        assert_eq!(
            compactor.compact_vocab("http://example.org/ns/home"),
            "home"
        );
    }

    #[test]
    fn compact_id_parts_under_a_slash_base_is_the_suffix() {
        let ctx = ParsedContext::parse(None, &json!({"@base": "http://example.org/"})).unwrap();
        let compactor = ContextCompactor::new(&ctx);
        let parts = compactor.compact_id_parts("http://example.org/alice");
        assert_eq!(parts, CompactIri::Suffix("alice"));
        assert_eq!(parts.pieces().concat(), "alice");
    }
}
