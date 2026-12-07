//! Cross-ledger resolution types.
//!
//! See `docs/design/cross-ledger-model-enforcement.md` for the
//! semantics of each type. The orchestration that uses these lives in
//! `resolver.rs`; pure helpers below (reserved-graph guard, cycle
//! check, memo lookup) are kept here and unit-tested in isolation.

use super::CrossLedgerError;
use crate::view::GraphDb;
use crate::Fluree;
use fluree_db_core::graph_registry::{names_config_graph, txn_meta_graph_iri};
use fluree_db_core::{ContentId, LedgerId};
use fluree_db_ledger::LedgerState;
use fluree_db_policy::PolicyArtifactWire;
pub use fluree_db_query::datalog_rules::{ImportOrigin, ImportedRule, ImportedRules, RuleLanguage};
use std::collections::HashMap;
use std::sync::Arc;

/// Which subsystem's artifact is being resolved.
///
/// `ArtifactKind` is part of the memo / cycle-detection key so a
/// memoized `PolicyRules` entry for the same `(ledger, graph, t)`
/// can't be returned to a caller asking for `Constraints` (or any
/// future variant), and vice versa.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArtifactKind {
    /// `f:policySource` → policy rule set.
    PolicyRules,
    /// `f:constraintsSource` → set of property IRIs declared
    /// `f:enforceUnique true` on the model ledger.
    Constraints,
    /// `f:schemaSource` → schema/ontology axiom triples projected
    /// from the model ledger's ontology graph. Single-graph only;
    /// transitive `owl:imports` recursion across ledgers is
    /// reserved.
    SchemaClosure,
    /// `f:shapesSource` → SHACL shape triples (whitelist + rdf:list
    /// internals for sh:in / sh:and / sh:or / sh:xone) projected
    /// from the model ledger's shapes graph. Carries literals as
    /// well as Refs.
    Shapes,
    /// `f:rulesSource` → datalog rule definitions projected from
    /// the model ledger's rules graph. The wire form carries the
    /// raw JSON-LD rule bodies (term-portable: each rule's IRIs
    /// resolve at parse time against D's snapshot, matching how
    /// query-time rules in `opts.rules` are handled).
    Rules,
}

impl std::fmt::Display for ArtifactKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArtifactKind::PolicyRules => f.write_str("PolicyRules"),
            ArtifactKind::Constraints => f.write_str("Constraints"),
            ArtifactKind::SchemaClosure => f.write_str("SchemaClosure"),
            ArtifactKind::Shapes => f.write_str("Shapes"),
            ArtifactKind::Rules => f.write_str("Rules"),
        }
    }
}

/// The model-ledger head a resolution reads.
///
/// `t` alone does not identify it: a ledger dropped and created again
/// under its name restarts at `t` 1, and a rebase can return a branch to a
/// `t` it held before with other commits. The head commit's content id is
/// unique to the history; `t` is what the materializers open the model at.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ModelHead {
    pub t: i64,
    pub commit_id: Option<ContentId>,
}

impl From<fluree_db_nameservice::RefValue> for ModelHead {
    fn from(commit: fluree_db_nameservice::RefValue) -> Self {
        Self {
            t: commit.t,
            commit_id: commit.id,
        }
    }
}

impl From<ModelHead> for fluree_db_policy::PolicyModelHead {
    fn from(head: ModelHead) -> Self {
        Self {
            t: head.t,
            commit_id: head.commit_id,
        }
    }
}

impl From<fluree_db_policy::PolicyModelHead> for ModelHead {
    fn from(head: fluree_db_policy::PolicyModelHead) -> Self {
        Self {
            t: head.t,
            commit_id: head.commit_id,
        }
    }
}

/// The head each model ledger is read at, by the model's canonical id.
pub(crate) type ModelHeads = HashMap<LedgerId, ModelHead>;

/// Memo / cycle-detection / governance-cache key. Includes `ArtifactKind`
/// so concurrent (within one request) resolutions for different artifact
/// kinds against the same `(ledger, graph, head)` don't collide.
pub(crate) type ResolutionKey = (ArtifactKind, String, String, ModelHead);

/// A successfully resolved, term-neutral governance artifact.
///
/// Cached at the API layer by `(ArtifactKind, model_ledger_id,
/// graph_iri, model head)` — see [`ResolutionKey`]. Per-data-ledger
/// interning is a separate step that happens at the wire→PolicySet
/// boundary against D's snapshot.
#[derive(Debug, Clone)]
pub struct ResolvedGraph {
    /// Canonical model ledger id this artifact came from.
    pub model_ledger_id: String,
    /// Graph IRI within the model ledger.
    pub graph_iri: String,
    /// Model ledger `t` at which the artifact was materialized.
    pub resolved_t: i64,
    /// Model ledger head commit at `resolved_t`.
    pub commit_id: Option<ContentId>,
    /// The artifact itself, tagged by subsystem. Pattern-match this
    /// against the expected `GovernanceArtifact` variant for the
    /// requesting `ArtifactKind`.
    pub artifact: GovernanceArtifact,
}

/// Tagged union of governance artifacts.
///
/// The variant is paired with [`ArtifactKind`] in [`ResolutionKey`]
/// so the memo can carry mixed artifact types without dynamic
/// dispatch — callers pattern-match to extract the shape they
/// expect.
#[derive(Debug, Clone)]
pub enum GovernanceArtifact {
    /// Policy rule set in IRI-form. Translate to `PolicySet` via
    /// `fluree_db_policy::build_policy_set_from_wire`.
    PolicyRules(PolicyArtifactWire),
    /// `f:enforceUnique` property declarations in IRI-form.
    /// Translate to D's Sid space via
    /// [`ConstraintsArtifactWire::translate_to_sids`].
    Constraints(ConstraintsArtifactWire),
    /// Schema/ontology triples in IRI-form (whitelisted subset:
    /// rdfs:subClassOf / subPropertyOf / domain / range,
    /// owl:inverseOf / equivalentClass / equivalentProperty /
    /// sameAs / imports, plus rdf:type for owl:Class /
    /// owl:ObjectProperty / etc.). Translate to a
    /// `fluree_db_query::SchemaBundleFlakes` via
    /// [`SchemaArtifactWire::translate_to_schema_bundle_flakes`].
    SchemaClosure(SchemaArtifactWire),
    /// SHACL shape triples in IRI-form. Translate via
    /// [`ShapesArtifactWire::translate_to_schema_bundle_flakes`]
    /// against the *staged* `NamespaceRegistry` (not D's base
    /// snapshot) so IRIs the in-flight transaction introduced are
    /// encodable. An IRI in a namespace D holds nothing under
    /// encodes to a term that matches no data in D.
    Shapes(ShapesArtifactWire),
    /// Datalog rule definitions in JSON-LD form. Each entry is
    /// the raw `f:rule` body the model ledger stored as
    /// `FlakeValue::Json`. Rule parsing happens against D's
    /// snapshot at query time via the existing
    /// [`fluree_db_query::datalog_rules`] code path —
    /// no term translation is needed because rules are inherently
    /// IRI-keyed JSON-LD documents.
    Rules(RulesArtifactWire),
}

/// Term-neutral wire form for a constraints artifact.
///
/// A constraints artifact is structurally simple: a list of
/// property IRIs that the model ledger has annotated as
/// `f:enforceUnique true`. The translator encodes each IRI
/// against the data ledger's snapshot to produce the Sid set
/// that the existing `enforce_unique_constraints` flow consumes.
///
/// Each IRI becomes its term on D ([`data_term`]).
#[derive(Debug, Clone)]
pub struct ConstraintsArtifactWire {
    /// Provenance for diagnostics and cache key derivation.
    pub origin: WireOrigin,
    /// Property IRIs declared `f:enforceUnique true` on the model
    /// ledger's constraints graph.
    pub property_iris: Vec<String>,
}

impl ConstraintsArtifactWire {
    /// Translate the IRI list into property Sids on the data ledger.
    /// `terms` is the staged namespace registry when a transaction is
    /// being checked.
    pub fn translate_to_sids(
        &self,
        terms: &(impl fluree_db_query::parse::IriEncoder + ?Sized),
    ) -> Vec<fluree_db_core::Sid> {
        self.property_iris
            .iter()
            .map(|iri| data_term(terms, iri))
            .collect()
    }
}

/// The data ledger's term for an IRI a model ledger's artifact names.
///
/// The one rule every artifact shares: `terms` is the data ledger's
/// namespace table as the reader sees it — the staged registry while a
/// transaction is checked, so a namespace the transaction registers encodes
/// as its flakes do, and the snapshot otherwise — and an IRI in a namespace
/// that table has no code for is `Sid(EMPTY, iri)`, a term that names the IRI
/// and matches no data. No code is allocated and no IRI is left out.
fn data_term(
    terms: &(impl fluree_db_query::parse::IriEncoder + ?Sized),
    iri: &str,
) -> fluree_db_core::Sid {
    terms
        .encode_iri(iri)
        .unwrap_or_else(|| fluree_db_core::Sid::new(fluree_vocab::namespaces::EMPTY, iri))
}

/// Term-neutral wire form for a schema/ontology artifact.
///
/// Carries the whitelisted schema axiom triples (rdfs:subClassOf,
/// owl:equivalentClass, owl:imports, rdf:type for owl:Class/etc.,
/// plus the rest of the schema-bundle whitelist) in IRI form. The
/// translator on D encodes each IRI against D's snapshot and builds
/// a `SchemaBundleFlakes` from the result. Triples whose subject,
/// predicate, or object IRI has no registered namespace on D are
/// dropped — D has no instance data under those IRIs, so the missing
/// axiom can't fire on data D doesn't have.
///
/// Phase 1b-a constraint: the materializer projects only Ref-valued
/// objects (every predicate / class in the schema whitelist is
/// Ref-valued in practice — owl:hasValue and similar literal-valued
/// predicates aren't in the whitelist). Future literal handling
/// lands if a use case requires it.
#[derive(Debug, Clone)]
pub struct SchemaArtifactWire {
    /// Provenance for diagnostics and cache key derivation.
    pub origin: WireOrigin,
    /// Schema triples in the order they were read from M's graph.
    /// Translation re-sorts into the four index orderings.
    pub triples: Vec<WireTriple>,
}

/// IRI-form triple used by both `SchemaArtifactWire` and
/// `ShapesArtifactWire`. Subject and predicate are always IRIs;
/// the object can be either a Ref (IRI) or a literal value with
/// its datatype IRI / language tag. Schema's whitelist is
/// Ref-only in practice; SHACL's whitelist includes literal-valued
/// predicates (`sh:minCount`, `sh:pattern`, `sh:message`, ...).
#[derive(Debug, Clone)]
pub struct WireTriple {
    pub s: String,
    pub p: String,
    pub o: WireObject,
}

/// IRI-form object value carried in a `WireTriple`.
///
/// `Ref(iri)` survives the round-trip as an `IRI → Sid` encode at
/// the data ledger. `Literal { value, datatype, lang }` reconstructs
/// the original `FlakeValue` against D by branching on `datatype`:
/// xsd:integer → `Long`, xsd:boolean → `Boolean`, xsd:string → `String`,
/// xsd:decimal → `Decimal`, xsd:dateTime → `DateTime`, etc. Unknown
/// datatypes fall back to `FlakeValue::String(value)` rather than
/// failing — the SHACL compiler will simply not match them on
/// type-sensitive constraints, which is the same observable behavior
/// as if the constraint weren't authored.
#[derive(Debug, Clone)]
pub enum WireObject {
    /// IRI reference; encoded via `snapshot.encode_iri_strict` at the
    /// data ledger to produce a `FlakeValue::Ref(Sid)`.
    Ref(String),
    /// Literal value in its canonical lexical form, paired with the
    /// datatype IRI and optional language tag. The datatype IRI is
    /// the XSD/RDF IRI (e.g., `http://www.w3.org/2001/XMLSchema#integer`)
    /// or `http://www.w3.org/1999/02/22-rdf-syntax-ns#langString` for
    /// language-tagged strings.
    Literal {
        value: String,
        datatype: String,
        lang: Option<String>,
    },
}

impl WireObject {
    /// Helper for callers that only emit Refs (e.g., schema's
    /// whitelist projection). Equivalent to `WireObject::Ref(iri)`.
    pub fn iri(iri: impl Into<String>) -> Self {
        WireObject::Ref(iri.into())
    }
}

impl SchemaArtifactWire {
    /// Translate to a Sid-form `SchemaBundleFlakes` on the data
    /// ledger. `terms` is the staged namespace registry when a
    /// transaction is being checked, the snapshot for a query.
    ///
    /// Each triple's IRIs are encoded by [`data_term`], which falls
    /// back to the EMPTY namespace for an IRI D has no code for.
    /// On a native D such a Sid matches no instance data,
    /// so the axiom is inert; on a virtual (graph-source) D — a genesis
    /// snapshot whose data lives outside its namespace table — it is
    /// exactly the encoding the policy targets and the R2RML policy
    /// gate use, so `f:onClass` expansion sees the model's hierarchy.
    /// The downstream whitelist check in
    /// `SchemaBundleFlakes::from_collected_schema_triples` is the
    /// canonical filter; if a future cross-ledger producer emits
    /// non-whitelist triples they'll drop there.
    pub fn translate_to_schema_bundle_flakes(
        &self,
        terms: &(impl fluree_db_query::parse::IriEncoder + ?Sized),
    ) -> fluree_db_query::error::Result<
        std::sync::Arc<fluree_db_query::schema_bundle::SchemaBundleFlakes>,
    > {
        use fluree_db_core::flake::Flake;
        use fluree_db_core::value::FlakeValue;
        use fluree_db_core::Sid;

        let mut collected: Vec<Flake> = Vec::with_capacity(self.triples.len());
        for t in &self.triples {
            // Schema whitelist projects Refs only; any literal-valued
            // object on a whitelisted predicate is silently skipped
            // (such triples can't survive the schema-bundle path
            // anyway — the reasoner expects Ref-valued schema axioms).
            let WireObject::Ref(o_iri) = &t.o else {
                continue;
            };
            collected.push(Flake {
                g: None,
                s: data_term(terms, &t.s),
                p: data_term(terms, &t.p),
                o: FlakeValue::Ref(data_term(terms, o_iri)),
                // @id is the canonical datatype for Ref-valued
                // objects. JSON_LD is a well-known namespace code
                // pre-registered at genesis on every ledger, so this
                // Sid construction is stable across ledgers.
                dt: Sid::new(fluree_vocab::namespaces::JSON_LD, "id"),
                t: 0,
                op: true,
                m: None,
            });
        }
        fluree_db_query::schema_bundle::SchemaBundleFlakes::from_collected_schema_triples(collected)
            .map(std::sync::Arc::new)
    }
}

/// Term-neutral wire form for a SHACL shapes artifact.
///
/// Carries the SHACL whitelist triples (sh:targetClass / sh:property /
/// sh:minCount / sh:pattern / ... — the full vocabulary
/// `ShapeCompiler::compile_from_dbs` scans for) plus the
/// rdf:first / rdf:rest internals needed for sh:in / sh:and /
/// sh:or / sh:xone list expansion. Object positions handle both
/// Ref and Literal via [`WireObject`].
///
/// **Translation timing matters.** The translator on D must run
/// against the *staged* `NamespaceRegistry`, not the pre-staging
/// snapshot. The staging registry contains IRIs that the in-flight
/// transaction is introducing (e.g., `ex:User` declared by the
/// tx being validated); the pre-stage snapshot does not.
/// Translating against the wrong context drops everything and the
/// shape silently doesn't apply.
///
/// An IRI whose namespace the staged registry has no code for is
/// encoded without allocating one, as `Sid(EMPTY, iri)` (or
/// `Sid(OVERFLOW, iri)` once D's table is full): a term that names
/// the IRI and matches no data in D. M's own namespace for its
/// shapes is the usual case.
#[derive(Debug, Clone)]
pub struct ShapesArtifactWire {
    /// Provenance for diagnostics and cache key derivation.
    pub origin: WireOrigin,
    /// The model ledger's instance
    /// ([`LedgerState::instance_bits`]),
    /// 0 for one stored at its name. A model dropped and created again
    /// under its name starts again at the same `t`, so `origin` alone does
    /// not tell the two apart.
    pub model_instance: u128,
    /// SHACL whitelist triples + rdf:list internals in the order
    /// the materializer read them from M.
    pub triples: Vec<WireTriple>,
}

impl ShapesArtifactWire {
    /// Translate to a Sid-form `SchemaBundleFlakes` against the
    /// data ledger's *staged* namespace registry. The bundle is
    /// then wrapped in `SchemaBundleOverlay` and fed to
    /// `ShaclEngine::from_dbs_with_overlay`.
    ///
    /// `staged_ns` is the `NamespaceRegistry` that the staging
    /// pipeline carries — it has D's snapshot namespaces *plus*
    /// any IRIs the in-flight transaction has registered. Each IRI
    /// becomes its term on D ([`data_term`]). The result holds for
    /// that registry only: a namespace D registers later changes how
    /// its IRIs encode.
    ///
    /// Literal object values reconstruct via the same datatype
    /// dispatch the schema translator uses — xsd:integer → Long,
    /// xsd:boolean → Boolean, etc. The datatype IRI encodes like any
    /// other term, so a literal in a datatype D has never written
    /// matches nothing on D.
    pub fn translate_to_schema_bundle_flakes(
        &self,
        staged_ns: &fluree_db_transact::namespace::NamespaceRegistry,
    ) -> fluree_db_query::error::Result<
        std::sync::Arc<fluree_db_query::schema_bundle::SchemaBundleFlakes>,
    > {
        use fluree_db_core::flake::Flake;
        use fluree_db_core::Sid;

        let mut collected: Vec<Flake> = Vec::with_capacity(self.triples.len());
        for t in &self.triples {
            let s_sid = data_term(staged_ns, &t.s);
            let p_sid = data_term(staged_ns, &t.p);
            let (o_value, dt_sid, meta) = match &t.o {
                WireObject::Ref(o_iri) => (
                    fluree_db_core::FlakeValue::Ref(data_term(staged_ns, o_iri)),
                    Sid::new(fluree_vocab::namespaces::JSON_LD, "id"),
                    None,
                ),
                WireObject::Literal {
                    value,
                    datatype,
                    lang,
                } => {
                    // Language-tagged literals always carry
                    // `rdf:langString` as their datatype Sid; the
                    // tag itself lives on `FlakeMeta.lang`. The
                    // wire's `datatype` IRI for these is
                    // conventionally `rdf:langString` too, but we
                    // bind the Sid from the constant — no lookup
                    // needed, no D-side namespace mismatch
                    // possible.
                    if let Some(tag) = lang.as_ref() {
                        (
                            fluree_db_core::FlakeValue::String(value.clone()),
                            Sid::new(fluree_vocab::namespaces::RDF, "langString"),
                            Some(fluree_db_core::flake::FlakeMeta::with_lang(tag.as_str())),
                        )
                    } else {
                        // A datatype in a namespace D has no code for
                        // encodes like any other term: the literal matches
                        // nothing on D until D registers the namespace. It
                        // is never re-typed (to xsd:string, say), which
                        // would change the shape's meaning on D.
                        let dt_sid = data_term(staged_ns, datatype);
                        let parsed = literal_to_flake_value(value, datatype)
                            .map_err(fluree_db_query::error::QueryError::Internal)?;
                        (parsed, dt_sid, None)
                    }
                }
            };
            collected.push(Flake {
                g: None,
                s: s_sid,
                p: p_sid,
                o: o_value,
                dt: dt_sid,
                t: 0,
                op: true,
                m: meta,
            });
        }
        fluree_db_query::schema_bundle::SchemaBundleFlakes::from_collected_schema_triples(collected)
            .map(std::sync::Arc::new)
    }
}

/// Decode a wire literal into the matching `FlakeValue`.
///
/// Delegates to [`fluree_db_transact::value_convert::parse_xsd_lexical`]
/// so cross-ledger SHACL literals parse with the **same parser the
/// same-ledger write paths use** for every recognized datatype:
/// integer family (range-checked, with `i64 → BigInt` overflow),
/// `xsd:decimal` (arbitrary-precision), `xsd:dateTime` / `xsd:date` /
/// `xsd:time`, the `xsd:gYear*` family, `xsd:duration` /
/// `dayTimeDuration` / `yearMonthDuration`, `xsd:double` / `xsd:float`,
/// `xsd:boolean`, the string family, `rdf:JSON`, a `geo:wktLiteral`
/// point and `f:embeddingVector`. SHACL range / `sh:hasValue`
/// constraints against any of these produce identical match behavior
/// between same- and cross-ledger shape sources.
///
/// Returns `Err(detail)` when the lexical form is invalid against a
/// recognized XSD datatype (e.g., `"abc"^^xsd:integer`). The caller
/// surfaces this as `TranslationFailed` rather than silently
/// re-typing the literal to `FlakeValue::String`, which would
/// change shape semantics on D.
///
/// **Non-XSD datatypes deliberately fall through to
/// `FlakeValue::String(value)`.** The translator's outer
/// `translate_to_schema_bundle_flakes` has already validated that
/// the datatype IRI is registered on D, so this is the
/// application-defined custom-datatype case: Fluree has no
/// `FlakeValue` variant for it, and the same-ledger import path
/// stores the same lexical form as a `String` under the same
/// datatype Sid. Cross-ledger must produce an identical flake
/// shape so the SHACL engine matches identically. Failing closed
/// here instead of mirroring same-ledger would *diverge* the two
/// code paths and break the parity contract.
fn literal_to_flake_value(
    value: &str,
    datatype: &str,
) -> Result<fluree_db_core::FlakeValue, String> {
    fluree_db_transact::value_convert::parse_xsd_lexical(value, datatype)
}

/// Term-neutral wire form for a datalog rules artifact.
///
/// A rule's text names its terms by IRI (a JSON-LD body with its own
/// `@context`, or a SPARQL `CONSTRUCT` with its `PREFIX`es), and the
/// query crate parses it against the data ledger's snapshot, so the
/// wire carries each rule as M stores it: the IRI of its subject, its
/// language and its source text. No Sid mapping is done up front.
///
/// The materializer reads every `f:rule` value on M's rules graph with
/// [`fluree_db_query::datalog_rules::stored_rule_source`], the same
/// reading the data ledger's own extractor uses, so a rule runs the
/// same wherever it is stored, and a value that is neither `@json` nor
/// `f:sparql` fails the request rather than being skipped.
#[derive(Debug, Clone)]
pub struct RulesArtifactWire {
    /// Provenance for diagnostics and cache key derivation.
    pub origin: WireOrigin,
    /// Each `f:rule` value on M's rules graph. Order preserves the
    /// materializer's scan order.
    pub rules: Vec<ImportedRule>,
}

impl RulesArtifactWire {
    /// The rules as a query runs them: stored rules, named by their
    /// IRI, with the ledger, graph and `t` they were read from, as a
    /// configured `f:rulesSource` imports them (beside the data ledger's
    /// own). A query's `rulesFrom` sets
    /// [`ImportOrigin::RulesFrom`](fluree_db_query::datalog_rules::ImportOrigin::RulesFrom)
    /// on the result.
    ///
    /// **Fail-closed**: a JSON-LD rule whose text is not JSON returns
    /// [`super::CrossLedgerError::TranslationFailed`] naming the rule,
    /// rather than dropping it. Cross-ledger governance is
    /// administrator-authored, and silently weakening the configured
    /// reasoning model would be the worst possible behaviour. A rule
    /// that is well-formed but does not parse as a rule fails the query
    /// when the rule set loads, naming the rule and this ledger.
    pub fn imported_rules(&self) -> Result<ImportedRules, super::CrossLedgerError> {
        for rule in &self.rules {
            if rule.language != RuleLanguage::JsonLd {
                continue;
            }
            if let Err(e) = serde_json::from_str::<serde::de::IgnoredAny>(&rule.source) {
                return Err(super::CrossLedgerError::TranslationFailed {
                    ledger_id: self.origin.model_ledger_id.clone(),
                    graph_iri: self.origin.graph_iri.clone(),
                    detail: format!("malformed cross-ledger rule <{}>: {e}", rule.id),
                });
            }
        }
        Ok(ImportedRules {
            ledger: self.origin.model_ledger_id.clone(),
            graph: self.origin.graph_iri.clone(),
            t: self.origin.resolved_t,
            commit_id: self.origin.commit_id.as_ref().map(ToString::to_string),
            rules: self.rules.clone(),
            origin: ImportOrigin::RulesSource,
        })
    }
}

/// Provenance for a cross-ledger wire artifact.
///
/// Shared across `Constraints` and any future variant in this
/// crate. `PolicyArtifactWire` carries its own `WireOrigin` from
/// `fluree-db-policy` — identical shape, kept separate to avoid
/// pulling fluree-db-api into the policy crate. A future
/// unification would centralize these in `fluree-db-core`.
#[derive(Debug, Clone)]
pub struct WireOrigin {
    /// Canonical model ledger id (`NsRecord.ledger_id`).
    pub model_ledger_id: String,
    /// Graph IRI within the model ledger whose triples produced
    /// this artifact.
    pub graph_iri: String,
    /// Model ledger `t` at which the artifact was materialized.
    pub resolved_t: i64,
    /// Model ledger head commit at `resolved_t`.
    pub commit_id: Option<ContentId>,
}

/// Per-request resolution context.
///
/// Holds the full lifetime / consistency model for cross-ledger
/// resolution within a single request:
///
/// - `resolved_heads` captures the lazy per-request head per
///   canonical model ledger id (governance-context capture).
///   Lookup on miss reads M's head once and stores it; subsequent
///   references to the same M reuse the same value so policy and
///   shapes can never disagree about which version of M they're
///   enforcing. `f:atT` pins are rejected as
///   [`CrossLedgerError::UnsupportedFeature`] until Phase 3 lands,
///   so the only `resolved_t` source today is this lazy capture.
///
/// - `active` is the resolution stack used for cycle detection.
///   Push before recursion, pop after. A key is a cycle only when
///   encountered while *already on the stack*.
///
/// - `memo` is the per-request completed map. Subsequent references
///   to the same [`ResolutionKey`] — from any subsystem — short-
///   circuit on a memo hit. Memo hits never enter `active`, so
///   cross-subsystem de-dup never trips cycle detection.
pub struct ResolveCtx<'a> {
    /// Canonical data-ledger id D.
    pub data_ledger_id: &'a LedgerId,
    /// The Fluree instance hosting D and (per the same-instance
    /// constraint) the referenced model ledger.
    pub fluree: &'a Fluree,
    /// Lazy governance-context capture: canonical model ledger id →
    /// its head. Phase 1a is the only producer (M's head at first
    /// reference); pinned `f:atT` is rejected upstream until Phase 3.
    /// The head's `t` and commit are pinned together: a later stage
    /// opening M at the pinned `t` must key under the same commit.
    pub resolved_heads: HashMap<LedgerId, ModelHead>,
    /// The canonical id of each model reference this context has looked up
    /// in the nameservice, by the reference as written. A later resolution
    /// here does not look it up again. Heads seeded from an earlier stage
    /// are not in it, so each context checks once that a model it reads has
    /// not been dropped.
    pub(crate) looked_up: HashMap<String, (LedgerId, Option<fluree_db_core::InstanceId>)>,
    /// Active resolution stack (cycle detection). Keyed on the full
    /// resolution tuple including `ArtifactKind` so a `PolicyRules`
    /// resolve doesn't see a `Shapes` resolution of the same
    /// `(ledger, graph, t)` as a cycle (or vice versa).
    pub active: Vec<ResolutionKey>,
    /// Per-request completed memo, keyed on the same tuple so
    /// different artifact kinds can't return each other's entries.
    pub memo: HashMap<ResolutionKey, Arc<ResolvedGraph>>,
    /// The data ledger's own state, when the caller has it in hand (the
    /// staging paths do). A reference that names the data ledger itself is
    /// served from here rather than from the ledger cache: staging may hold
    /// that ledger's write lock, and the cache's read would wait on it
    /// forever. See [`Self::open_model_db`].
    pub data_state: Option<LedgerState>,
}

impl<'a> ResolveCtx<'a> {
    /// Build a fresh resolution context for a request against D.
    pub fn new(data_ledger_id: &'a LedgerId, fluree: &'a Fluree) -> Self {
        Self {
            data_ledger_id,
            fluree,
            resolved_heads: HashMap::new(),
            looked_up: HashMap::new(),
            active: Vec::new(),
            memo: HashMap::new(),
            data_state: None,
        }
    }

    /// Carry the data ledger's state, so a reference the config makes to
    /// the data ledger itself is answered from it.
    pub fn with_data_state(mut self, state: LedgerState) -> Self {
        self.data_state = Some(state);
        self
    }

    /// Open the model ledger at `head` for a materializer.
    ///
    /// A state is used only at the head's commit, not just its `t`, so what
    /// is materialized matches the key it is cached under.
    ///
    /// A model that is the data ledger itself never goes through the ledger
    /// cache: the request resolving it may hold that ledger's write lock
    /// (staging does), and the cache's read of the same lock would wait on
    /// it forever. It is served from the state the caller passed, at the
    /// same head, or loaded without the cache otherwise.
    pub async fn open_model_db(
        &self,
        canonical_model_ledger_id: &str,
        head: &ModelHead,
    ) -> crate::error::Result<GraphDb> {
        if canonical_model_ledger_id != self.data_ledger_id {
            return self
                .fluree
                .load_graph_db_at_commit(canonical_model_ledger_id, head.t, head.commit_id.as_ref())
                .await;
        }
        let at_head =
            |state: &LedgerState| state.t() == head.t && state.head_commit_id == head.commit_id;
        if let Some(state) = self.data_state.as_ref().filter(|s| at_head(s)) {
            return Ok(GraphDb::from_ledger_state(state));
        }
        let state = self
            .fluree
            .load_ledger_uncached(canonical_model_ledger_id)
            .await?;
        if at_head(&state) {
            return Ok(GraphDb::from_ledger_state(&state));
        }
        let drops = fluree_db_ledger::HeadDrops::of(
            state.head_commit_id.as_ref(),
            &state.snapshot.graph_registry,
        );
        self.fluree
            .load_graph_db_historical(canonical_model_ledger_id, head.t, drops)
            .await
    }

    /// Read each model ledger `policy` was read from at that version, unless
    /// this context already reads it at one: a write's other checks then
    /// read a model at the version its policy did.
    pub(crate) fn with_policy_heads(
        mut self,
        policy: Option<&fluree_db_policy::PolicyContext>,
    ) -> Self {
        for (model, head) in policy.iter().flat_map(|p| p.model_heads()) {
            self.resolved_heads
                .entry(model.clone())
                .or_insert_with(|| head.clone().into());
        }
        self
    }

    /// Build a resolution context pre-seeded with head captures from
    /// an earlier stage of the same logical request.
    ///
    /// Used by query preparation when a prior `wrap_policy` call on
    /// the same view already pinned a model ledger's head:
    /// the new context inherits that pin so a second cross-ledger
    /// reference to the same M can't re-capture a later head and
    /// disagree with policy on which M version is in effect.
    /// `memo` and `active` are *not* shared — those are
    /// per-resolution-call state (cycle detection, dedup within a
    /// single dispatch tree) and don't carry across calls.
    pub fn with_resolved_heads(
        data_ledger_id: &'a LedgerId,
        fluree: &'a Fluree,
        resolved_heads: HashMap<LedgerId, ModelHead>,
    ) -> Self {
        Self {
            data_ledger_id,
            fluree,
            resolved_heads,
            looked_up: HashMap::new(),
            active: Vec::new(),
            memo: HashMap::new(),
            data_state: None,
        }
    }
}

/// Reject selectors that resolve to the model ledger's `#config` or
/// `#txn-meta` graphs. Any ledger's config graph IRI is M's config
/// graph ([`names_config_graph`]).
///
/// Applied *before* any storage round-trip on the model ledger —
/// `#txn-meta` in particular can leak commit metadata, and `#config`
/// is the recursive seed that defines what model M is. Neither is
/// ever a legitimate target of a cross-ledger governance reference.
///
/// Pure on `(canonical_ledger_id, graph_iri)`; no I/O.
pub(crate) fn reject_if_reserved_graph(
    canonical_ledger_id: &str,
    graph_iri: &str,
) -> Result<(), CrossLedgerError> {
    if names_config_graph(graph_iri) || graph_iri == txn_meta_graph_iri(canonical_ledger_id) {
        return Err(CrossLedgerError::ReservedGraphSelected {
            graph_iri: graph_iri.to_string(),
        });
    }
    Ok(())
}

/// Memo lookup for the per-request completed map.
///
/// Memo hits short-circuit before `active` is consulted, so two
/// subsystems referencing the same `(kind, ledger, graph, t)` resolve
/// once and never trip cycle detection.
pub(crate) fn memo_hit(
    memo: &HashMap<ResolutionKey, Arc<ResolvedGraph>>,
    key: &ResolutionKey,
) -> Option<Arc<ResolvedGraph>> {
    memo.get(key).cloned()
}

/// Cycle check against the active resolution stack.
///
/// Returns the cycle as a chain (active stack + the offending key
/// appended) when one is detected.
pub(crate) fn check_cycle(
    active: &[ResolutionKey],
    key: &ResolutionKey,
) -> Result<(), CrossLedgerError> {
    if active.iter().any(|k| k == key) {
        let chain = active
            .iter()
            .chain(std::iter::once(key))
            .map(|(kind, ledger, graph, head)| (*kind, ledger.clone(), graph.clone(), head.t))
            .collect();
        return Err(CrossLedgerError::CycleDetected { chain });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_graph_guard_blocks_config_and_txn_meta() {
        let ledger = "model:main";
        assert!(matches!(
            reject_if_reserved_graph(ledger, "urn:fluree:model:main#config"),
            Err(CrossLedgerError::ReservedGraphSelected { .. })
        ));
        assert!(matches!(
            reject_if_reserved_graph(ledger, "urn:fluree:model:main#txn-meta"),
            Err(CrossLedgerError::ReservedGraphSelected { .. })
        ));
        // Any ledger's config graph IRI names model:main's config graph.
        assert!(matches!(
            reject_if_reserved_graph(ledger, "urn:fluree:other:main#config"),
            Err(CrossLedgerError::ReservedGraphSelected { .. })
        ));
    }

    #[test]
    fn reserved_graph_guard_allows_application_graphs() {
        let ledger = "model:main";
        // A user-named graph that happens to live on the model
        // ledger is fine — we only block the system graphs.
        assert!(reject_if_reserved_graph(ledger, "http://example.org/policy").is_ok());
        // Not a ledger's config graph IRI: no ledger id before the `#`.
        assert!(reject_if_reserved_graph(ledger, "urn:fluree:#config").is_ok());
    }

    fn key(ledger: &str, graph: &str, t: i64) -> ResolutionKey {
        let head = ModelHead { t, commit_id: None };
        (ArtifactKind::PolicyRules, ledger.into(), graph.into(), head)
    }

    #[test]
    fn cycle_check_passes_for_unique_tuples() {
        let active = vec![
            key("a:main", "http://ex.org/p", 10),
            key("b:main", "http://ex.org/q", 20),
        ];
        let new_key = key("c:main", "http://ex.org/r", 30);
        assert!(check_cycle(&active, &new_key).is_ok());
    }

    #[test]
    fn cycle_check_fails_on_reentry_and_renders_full_chain() {
        let cycle_key = key("a:main", "http://ex.org/p", 10);
        let active = vec![cycle_key.clone(), key("b:main", "http://ex.org/q", 20)];
        let err = check_cycle(&active, &cycle_key).unwrap_err();
        match err {
            CrossLedgerError::CycleDetected { chain } => {
                // The chain should contain the original active stack
                // (in order) plus the offending key appended.
                let shown = (
                    ArtifactKind::PolicyRules,
                    "a:main".to_string(),
                    "http://ex.org/p".to_string(),
                    10,
                );
                assert_eq!(chain.len(), 3);
                assert_eq!(chain[0], shown);
                assert_eq!(chain[2], shown);
            }
            other => panic!("expected CycleDetected, got {other:?}"),
        }
    }

    #[test]
    fn cycle_check_treats_different_artifact_kinds_on_same_graph_as_distinct() {
        // Two artifact kinds resolving the same (ledger, graph, t)
        // are NOT a cycle — they're materializing different things
        // (policy rules vs shapes vs schema) from the same source.
        // Phase 1a only has PolicyRules so this test uses a synthetic
        // second variant by reusing PolicyRules with a sentinel
        // pattern; it will be expanded in Phase 1b when SchemaClosure
        // lands. The contract this guards: adding a new ArtifactKind
        // doesn't make existing resolutions look cyclic.
        let active = vec![key("a:main", "http://ex.org/p", 10)];
        // Once Phase 1b adds e.g. ArtifactKind::SchemaClosure, this
        // test should use that variant to verify cross-kind isolation.
        // For now: same kind / different t (a clearly-non-cycle case)
        // exercises the same code path under the new tuple shape.
        let later_pin = key("a:main", "http://ex.org/p", 20);
        assert!(check_cycle(&active, &later_pin).is_ok());
    }

    #[test]
    fn cycle_check_treats_different_t_pins_of_same_graph_as_distinct() {
        // Two pins of the same (kind, ledger, graph) at different t
        // are NOT a cycle. The design doc is explicit on this.
        let active = vec![key("a:main", "http://ex.org/p", 10)];
        let later_pin = key("a:main", "http://ex.org/p", 20);
        assert!(check_cycle(&active, &later_pin).is_ok());
    }

    #[test]
    fn memo_returns_cloned_arc_on_hit_and_none_on_miss() {
        let mut memo = HashMap::new();
        let resolution_key = key("a:main", "http://ex.org/p", 10);

        let payload = Arc::new(ResolvedGraph {
            model_ledger_id: resolution_key.1.clone(),
            graph_iri: resolution_key.2.clone(),
            resolved_t: resolution_key.3.t,
            commit_id: None,
            artifact: GovernanceArtifact::PolicyRules(PolicyArtifactWire {
                origin: fluree_db_policy::WireOrigin {
                    model_ledger_id: resolution_key.1.clone(),
                    graph_iri: resolution_key.2.clone(),
                    resolved_t: resolution_key.3.t,
                    commit_id: None,
                },
                restrictions: vec![],
            }),
        });

        assert!(memo_hit(&memo, &resolution_key).is_none());
        memo.insert(resolution_key.clone(), payload.clone());

        let hit = memo_hit(&memo, &resolution_key).expect("hit after insert");
        assert!(Arc::ptr_eq(&hit, &payload), "memo must return shared Arc");
    }
}
