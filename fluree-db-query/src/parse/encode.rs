//! IRI encoding trait for WASM-compatible abstraction
//!
//! This trait allows the parser to remain runtime-agnostic by abstracting
//! the IRI-to-SID encoding step. Native implementations can use the database's
//! namespace codes, while WASM/offline implementations can use stubs or
//! context-only encoders.

use crate::ir::triple::{Ref, Term};
use fluree_db_core::{canonical_split, LedgerSnapshot, NsSplitMode, Sid};
use fluree_vocab::{rdf, xsd};

/// Trait for encoding IRIs to SIDs
///
/// Keeps the parser runtime-agnostic - the actual encoding implementation
/// can be provided by the database (native) or a stub (WASM/offline).
pub trait IriEncoder {
    /// Encode an IRI to a SID
    ///
    /// Returns `None` if the IRI's namespace is not registered.
    fn encode_iri(&self, iri: &str) -> Option<Sid>;

    /// Encode an IRI only when the ledger can hold it: its canonical prefix
    /// has a code, or the namespace table is full and it is stored whole
    /// under `OVERFLOW`.
    ///
    /// Unlike `encode_iri`, this does not fall back to the EMPTY full-IRI SID.
    fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        self.encode_iri(iri)
    }

    /// Lower a constant IRI in subject or predicate position: a SID when
    /// [`encode_iri_strict`](Self::encode_iri_strict) gives one, else the IRI
    /// for the scan to encode per graph.
    ///
    /// The one lowering rule every query surface shares. Operators that need
    /// a statically known predicate — the nested-loop join's batched probe
    /// lanes, the planner's stats lookups — test for the SID form and
    /// silently degrade to per-row paths on `Ref::Iri`, so a surface that
    /// lowers differently loses those lanes without any test noticing.
    fn encode_ref(&self, iri: &str) -> Ref {
        match self.encode_iri_strict(iri) {
            Some(sid) => Ref::Sid(sid),
            None => Ref::Iri(iri.into()),
        }
    }

    /// Object-position counterpart of [`encode_ref`](Self::encode_ref).
    fn encode_term(&self, iri: &str) -> Term {
        match self.encode_iri_strict(iri) {
            Some(sid) => Term::Sid(sid),
            None => Term::Iri(iri.into()),
        }
    }

    /// The SID that names a literal's datatype IRI, wherever a query writes
    /// or builds one: a triple-pattern constraint, a VALUES row, a typed
    /// literal or `STRDT` in an expression.
    ///
    /// A registered namespace gives its canonical SID. Any other IRI is still
    /// a datatype (SPARQL 1.1 §17.4.2.9), so it gets the EMPTY-namespace
    /// full-IRI SID, the form the non-strict encoder falls back to. No stored
    /// literal carries it, so it matches nothing in the store, and a write
    /// re-encodes it under the namespace the write registers.
    fn encode_datatype(&self, iri: &str) -> Sid {
        self.encode_iri(iri)
            .unwrap_or_else(|| Sid::new(fluree_vocab::namespaces::EMPTY, iri))
    }
}

// References delegate, so `&dyn IriEncoder` (and `&E`) satisfy generic
// `E: IriEncoder` bounds — used to override the encoder at SPARQL lowering
// time (e.g. SHACL sh:sparql lowering against a staged namespace registry).
impl<T: IriEncoder + ?Sized> IriEncoder for &T {
    fn encode_iri(&self, iri: &str) -> Option<Sid> {
        (**self).encode_iri(iri)
    }

    fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        (**self).encode_iri_strict(iri)
    }
}

// Native: LedgerSnapshot implements IriEncoder
impl IriEncoder for LedgerSnapshot {
    fn encode_iri(&self, iri: &str) -> Option<Sid> {
        // Delegates to the existing LedgerSnapshot::encode_iri method
        LedgerSnapshot::encode_iri(self, iri)
    }

    fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        LedgerSnapshot::encode_iri_strict(self, iri)
    }
}

/// A ledger's terms as a write in flight encodes them: the snapshot's
/// namespace table with the namespaces the write registers (code → prefix).
///
/// What is checked against a write's flakes names its terms through this:
/// the snapshot alone holds an IRI in one of those namespaces whole, as
/// `Sid(EMPTY, iri)`, while the flakes carry it under the new code, or whole
/// under `OVERFLOW` if the write filled the table.
pub struct StagedTerms<'a> {
    snapshot: &'a LedgerSnapshot,
    new_namespaces: &'a std::collections::HashMap<u16, String>,
    codes: std::collections::HashMap<&'a str, u16>,
}

impl<'a> StagedTerms<'a> {
    pub fn new(
        snapshot: &'a LedgerSnapshot,
        new_namespaces: &'a std::collections::HashMap<u16, String>,
    ) -> Self {
        Self {
            snapshot,
            new_namespaces,
            codes: new_namespaces
                .iter()
                .map(|(code, prefix)| (prefix.as_str(), *code))
                .collect(),
        }
    }

    /// Whether the write registers no namespace: the snapshot's terms are
    /// the write's.
    pub fn is_snapshot(&self) -> bool {
        self.new_namespaces.is_empty()
    }

    /// The IRI of a term, a write's own included.
    pub fn decode_sid(&self, sid: &Sid) -> Option<String> {
        self.snapshot.decode_sid(sid).or_else(|| {
            self.new_namespaces
                .get(&sid.namespace_code)
                .map(|prefix| format!("{prefix}{}", sid.name))
        })
    }
}

impl IriEncoder for StagedTerms<'_> {
    fn encode_iri(&self, iri: &str) -> Option<Sid> {
        Some(
            self.encode_iri_strict(iri)
                .unwrap_or_else(|| Sid::new(fluree_vocab::namespaces::EMPTY, iri)),
        )
    }

    fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        use fluree_db_core::ns_encoding::LAST_USER_CODE;
        self.snapshot.encode_iri_strict(iri).or_else(|| {
            let (prefix, suffix) = canonical_split(iri, self.snapshot.ns_split_mode());
            match self.codes.get(prefix) {
                Some(code) => Some(Sid::new(*code, suffix)),
                None if self.new_namespaces.contains_key(&LAST_USER_CODE) => {
                    Some(Sid::new(fluree_vocab::namespaces::OVERFLOW, iri))
                }
                None => None,
            }
        })
    }
}

/// Stub encoder that always fails
///
/// Useful for testing parsing without a database, or for WASM contexts
/// where namespace encoding isn't available.
pub struct NoEncoder;

impl IriEncoder for NoEncoder {
    fn encode_iri(&self, _iri: &str) -> Option<Sid> {
        None
    }

    fn encode_iri_strict(&self, _iri: &str) -> Option<Sid> {
        None
    }
}

/// In-memory encoder with a fixed namespace mapping
///
/// Useful for testing or when the full database isn't available.
/// Uses [`canonical_split`] for deterministic IRI→SID encoding.
#[derive(Debug, Default)]
pub struct MemoryEncoder {
    namespaces: std::collections::HashMap<String, u16>,
    split_mode: NsSplitMode,
}

impl MemoryEncoder {
    /// Create a new empty encoder
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a namespace mapping
    pub fn add_namespace(&mut self, prefix: impl Into<String>, code: u16) -> &mut Self {
        self.namespaces.insert(prefix.into(), code);
        self
    }

    /// Create an encoder with common namespaces pre-registered
    pub fn with_common_namespaces() -> Self {
        let mut encoder = Self::new();
        encoder
            .add_namespace("", 0)
            .add_namespace("@", 1)
            .add_namespace(xsd::NS, 2)
            .add_namespace(rdf::NS, 3);
        encoder
    }
}

impl IriEncoder for MemoryEncoder {
    /// Always returns `Some(...)` — falls back to `Sid(EMPTY, iri)` for
    /// unregistered prefixes rather than returning `None`. This deviates
    /// from the `IriEncoder` trait doc ("Returns None if not registered")
    /// but matches `LedgerSnapshot::encode_iri` behavior and is convenient
    /// for testing where unknown IRIs should produce empty results, not errors.
    fn encode_iri(&self, iri: &str) -> Option<Sid> {
        let (prefix, suffix) = canonical_split(iri, self.split_mode);
        if let Some(&code) = self.namespaces.get(prefix) {
            Some(Sid::new(code, suffix))
        } else {
            Some(Sid::new(fluree_vocab::namespaces::EMPTY, iri))
        }
    }

    fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        let (prefix, suffix) = canonical_split(iri, self.split_mode);
        self.namespaces
            .get(prefix)
            .copied()
            .map(|code| Sid::new(code, suffix))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_no_encoder() {
        let encoder = NoEncoder;
        assert!(encoder.encode_iri("http://example.org/test").is_none());
    }

    #[test]
    fn test_memory_encoder() {
        let mut encoder = MemoryEncoder::new();
        encoder.add_namespace("http://example.org/", 100);

        let sid = encoder.encode_iri("http://example.org/Person").unwrap();
        assert_eq!(sid.namespace_code, 100);
        assert_eq!(sid.name.as_ref(), "Person");

        // Unknown namespace falls back to EMPTY namespace (code 0) with full IRI as name
        let fallback = encoder.encode_iri("http://other.org/Thing").unwrap();
        assert_eq!(fallback.namespace_code, fluree_vocab::namespaces::EMPTY);
        assert_eq!(fallback.name.as_ref(), "http://other.org/Thing");
    }

    #[test]
    fn test_memory_encoder_common_namespaces() {
        let encoder = MemoryEncoder::with_common_namespaces();

        let xsd_string = encoder.encode_iri(xsd::STRING).unwrap();
        assert_eq!(xsd_string.namespace_code, 2);
        assert_eq!(xsd_string.name.as_ref(), "string");

        let rdf_type = encoder.encode_iri(rdf::TYPE).unwrap();
        assert_eq!(rdf_type.namespace_code, 3);
        assert_eq!(rdf_type.name.as_ref(), "type");
    }

    #[test]
    fn test_memory_encoder_canonical_split() {
        let mut encoder = MemoryEncoder::new();
        encoder.add_namespace("http://example.org/ns/", 101);
        encoder.add_namespace("http://example.org/", 100);

        // canonical_split(MostGranular) splits at last '/' → prefix = "http://example.org/ns/"
        // Exact lookup finds code 101
        let sid = encoder.encode_iri("http://example.org/ns/Thing").unwrap();
        assert_eq!(sid.namespace_code, 101);
        assert_eq!(sid.name.as_ref(), "Thing");

        // canonical_split for "http://example.org/Other" → prefix = "http://example.org/"
        let sid2 = encoder.encode_iri("http://example.org/Other").unwrap();
        assert_eq!(sid2.namespace_code, 100);
        assert_eq!(sid2.name.as_ref(), "Other");
    }
}
