//! Ledger configuration types.
//!
//! Parsed, validated representation of a ledger's config graph contents.
//! These types are pure data structures — no I/O, no async, no storage dependency.
//! Resolution from raw flakes happens in `fluree-db-api::config_resolver`.
//!
//! # Config graph layout
//!
//! The config graph lives at g_id=2 (`urn:fluree:{ledger_id}#config`) and contains
//! one `f:LedgerConfig` resource with optional setting groups and per-graph overrides.
//! See `LEDGER-CONFIG-GRAPH.md` for the full proposal.

use std::collections::HashSet;
use std::sync::Arc;

// ============================================================================
// Top-level config
// ============================================================================

/// Parsed ledger configuration from the config graph.
///
/// Resolved once per snapshot and cached on `GraphDb`. Fields are `Option` —
/// `None` means "unconfigured, use system defaults."
#[derive(Debug, Clone, Default)]
pub struct LedgerConfig {
    /// The `@id` of the `f:LedgerConfig` resource.
    pub config_id: Option<String>,
    /// Policy defaults (`f:policyDefaults`).
    pub policy: Option<PolicyDefaults>,
    /// SHACL validation defaults (`f:shaclDefaults`).
    pub shacl: Option<ShaclDefaults>,
    /// Reasoning defaults (`f:reasoningDefaults`).
    pub reasoning: Option<ReasoningDefaults>,
    /// Datalog rules defaults (`f:datalogDefaults`).
    pub datalog: Option<DatalogDefaults>,
    /// Transact-time constraint defaults (`f:transactDefaults`).
    pub transact: Option<TransactDefaults>,
    /// Full-text indexing defaults (`f:fullTextDefaults`).
    pub full_text: Option<FullTextDefaults>,
    /// Retention policy (`f:retentionDefaults`). Durable state policy: no
    /// request-time override and no override control.
    pub retention: Option<RetentionDefaults>,
    /// Serving-posture defaults (`f:servingDefaults`). Ledger-scoped:
    /// never merged per-graph and not subject to override control.
    pub serving: Option<ServingDefaults>,
    /// Query defaults (`f:queryDefaults`). Ledger-scoped: never merged
    /// per-graph and not subject to override control.
    pub query: Option<QueryDefaults>,
    /// Indexing defaults (`f:indexingDefaults`).
    pub indexing: Option<IndexingDefaults>,
    /// Attached API sources (`f:liveDefaults`). No override control: a request
    /// never chooses whether a value is live.
    pub live: Option<LiveDefaults>,
    /// Per-graph config overrides (`f:graphOverrides`).
    pub graph_overrides: Vec<GraphConfig>,
}

/// Effective config for a specific graph within a ledger.
///
/// Produced by [`resolve_effective_config`](fluree_db_api::config_resolver::resolve_effective_config)
/// which merges ledger-wide defaults with per-graph overrides.
/// Carried on `GraphDb` so downstream callers can apply identity gating at
/// request time without re-reading the config graph.
#[derive(Debug, Clone, Default)]
pub struct ResolvedConfig {
    /// Effective policy defaults (ledger-wide merged with per-graph override).
    pub policy: Option<PolicyDefaults>,
    /// Effective SHACL defaults.
    pub shacl: Option<ShaclDefaults>,
    /// Effective reasoning defaults.
    pub reasoning: Option<ReasoningDefaults>,
    /// Effective datalog defaults.
    pub datalog: Option<DatalogDefaults>,
    /// Effective transact-time constraint defaults.
    pub transact: Option<TransactDefaults>,
    /// Effective full-text indexing defaults.
    pub full_text: Option<FullTextDefaults>,
    /// Effective retention policy.
    pub retention: Option<RetentionDefaults>,
    /// The API sources attached to the graph.
    pub live: Option<LiveDefaults>,
}

// ============================================================================
// Setting groups
// ============================================================================

/// Policy defaults from the config graph (`f:policyDefaults`).
#[derive(Debug, Clone, Default)]
pub struct PolicyDefaults {
    /// `f:defaultAllow` — whether to permit access when no policy rule
    /// matches. `None` means unconfigured, in which case the request's own
    /// (also tri-state) `default-allow` governs; unset on both sides resolves
    /// fail-closed to **false**.
    ///
    /// Note this is only ever consulted for a request that carries policy
    /// inputs (an identity, a policy class, or an inline policy). A request
    /// with none of those builds no policy context at all and reads
    /// everything, whatever this is set to.
    pub default_allow: Option<bool>,
    /// `f:policySource` — reference to graph containing policy rules.
    pub policy_source: Option<GraphSourceRef>,
    /// `f:policyClass` — default policy classes to apply.
    pub policy_class: Option<Vec<String>>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

/// SHACL validation defaults from the config graph (`f:shaclDefaults`).
#[derive(Debug, Clone, Default)]
pub struct ShaclDefaults {
    /// `f:shaclEnabled` — enable/disable SHACL validation.
    pub enabled: Option<bool>,
    /// `f:shapesSource` — reference to graph containing SHACL shapes.
    pub shapes_source: Option<GraphSourceRef>,
    /// `f:additionalDataSource` — graphs read with the validated graph, as
    /// one graph, when its nodes are checked. Which nodes are checked still
    /// comes from the validated graph alone.
    pub additional_data_sources: Vec<GraphSourceRef>,
    /// `f:validationMode` — reject or warn on validation failure.
    pub validation_mode: Option<ValidationMode>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

/// Reasoning defaults from the config graph (`f:reasoningDefaults`).
#[derive(Debug, Clone, Default)]
pub struct ReasoningDefaults {
    /// `f:reasoningModes` — e.g., `["rdfs"]`, `["owl2rl"]`.
    pub modes: Option<Vec<String>>,
    /// `f:schemaSource` — reference to graph containing schema hierarchy.
    pub schema_source: Option<GraphSourceRef>,
    /// `f:followOwlImports` — when `true`, resolve `owl:imports` transitively
    /// from `schema_source` and include each imported graph in the schema
    /// bundle used by reasoning. `None` or `Some(false)` both mean "don't
    /// follow imports" — the bundle consists of only the starting graph.
    /// Opt in explicitly with `true` when you want the closure.
    pub follow_owl_imports: Option<bool>,
    /// `f:ontologyImportMap` — explicit mapping from external `owl:imports`
    /// IRIs to local `GraphSourceRef`s. Consulted when an import IRI does not
    /// match a named graph in the current ledger.
    pub ontology_import_map: Vec<OntologyImportBinding>,
    /// `f:reasoningMaxFacts` — materialization budget: max derived facts
    /// before the OWL2-RL closure is capped. A capped closure is incomplete
    /// (queries may miss entailments), so this is a correctness control, not
    /// a tuning knob. `None` means use the system default.
    pub max_facts: Option<u64>,
    /// `f:reasoningMaxSeconds` — materialization budget: max wall-clock
    /// seconds before the OWL2-RL closure is capped. `None` means use the
    /// system default.
    pub max_seconds: Option<u64>,
    /// `f:reasoningMaxMemoryMb` — materialization budget: max megabytes of
    /// derived facts before the closure is capped. Like the other two this is
    /// a correctness control, not a tuning knob: a capped closure is
    /// incomplete. `None` means derive it from the effective fact cap.
    pub max_memory_mb: Option<u64>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

/// One entry in `f:ontologyImportMap`.
///
/// Binds an external ontology IRI (as it appears in `owl:imports`) to the
/// local graph that provides that ontology's triples.
#[derive(Debug, Clone)]
pub struct OntologyImportBinding {
    /// `f:ontologyIri` — the IRI that appears in `owl:imports` statements.
    pub ontology_iri: String,
    /// `f:graphRef` — where to find that ontology's triples locally.
    pub graph_ref: GraphSourceRef,
}

/// Datalog rules defaults from the config graph (`f:datalogDefaults`).
#[derive(Debug, Clone, Default)]
pub struct DatalogDefaults {
    /// `f:datalogEnabled` — enable/disable datalog rule evaluation.
    pub enabled: Option<bool>,
    /// `f:rulesSource` — reference to graph containing `f:rule` resources.
    pub rules_source: Option<GraphSourceRef>,
    /// `f:allowQueryTimeRules` — allow query-time rule injection.
    pub allow_query_time_rules: Option<bool>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

/// Serving-posture defaults from the config graph (`f:servingDefaults`).
///
/// Declares which serving tiers the ledger's origin server offers to callers.
/// Gates apply only on the origin (transaction-role) serving surface: a
/// read-only peer or mount that holds the ledger's blocks always queries its
/// own copy freely. `None` fields mean "allowed" (an unconfigured ledger is
/// fully served); `public_visibility` defaults to false (token required).
///
/// Ledger-scoped: lives only on `f:LedgerConfig`, ignored on `f:GraphConfig`,
/// and not subject to override control — it changes only by transacting the
/// config graph.
#[derive(Debug, Clone, Default)]
pub struct ServingDefaults {
    /// `f:serveQuery` — origin executes queries for this ledger.
    pub serve_query: Option<bool>,
    /// `f:serveBlocks` — origin serves raw CAS blocks (storage proxy).
    pub serve_blocks: Option<bool>,
    /// `f:publicVisibility` — ledger is discoverable/readable without a token.
    pub public_visibility: Option<bool>,
}

/// Query defaults from the config graph (`f:queryDefaults`).
///
/// Ledger-scoped: lives only on `f:LedgerConfig`, ignored on `f:GraphConfig`,
/// and not subject to override control. A request may still choose for
/// itself, since these shape what a query reads rather than what it may
/// read.
#[derive(Debug, Clone, Default)]
pub struct QueryDefaults {
    /// `f:unionDefaultGraph` — a query that does not choose its own default
    /// graph reads the union of the ledger's default graph and its named
    /// graphs (never the reserved `#txn-meta` / `#config` graphs). `None`
    /// means off.
    pub union_default_graph: Option<bool>,
}

/// What a ledger's data is (`f:dataModel`).
///
/// Ledger-scoped and fixed: set by the ledger's first transaction, if that
/// transaction writes only config, and never changed after. No override
/// control and no request option: it decides how the data is stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataModel {
    /// `f:listStorage`. `None` when absent, which is [`ListStorage::Compact`].
    pub list_storage: Option<ListStorage>,
    /// What this release does not know in the group: a field other than
    /// `f:listStorage`, or a value of it that is neither of the two list
    /// storages. A release that finds any writes nothing to the ledger.
    pub unknown: Vec<String>,
}

/// How a ledger stores lists (`f:listStorage`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ListStorage {
    /// `f:CompactLists`: a list's members are values of the property holding
    /// it, each carrying its place in the list.
    #[default]
    Compact,
    /// `f:RdfLists`: a list is the `rdf:first`/`rdf:rest` triples RDF
    /// defines, stored and read as written.
    Rdf,
}

impl DataModel {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.list_storage.is_none() && self.unknown.is_empty()
    }

    /// The ledger's list storage, or what this release does not know about
    /// its data model.
    pub fn list_storage(&self) -> Result<ListStorage, &[String]> {
        match self.unknown.is_empty() {
            true => Ok(self.list_storage.unwrap_or_default()),
            false => Err(&self.unknown),
        }
    }
}

/// Indexing defaults from the config graph (`f:indexingDefaults`).
///
/// These shape the physical index, never query results, so a request cannot
/// override them. A change takes effect at the ledger's next index build;
/// until then readers follow the placement the current index root records.
#[derive(Debug, Clone, Default)]
pub struct IndexingDefaults {
    /// `f:graphPlacement`. On `f:LedgerConfig`, the default for user named
    /// graphs; on `f:GraphConfig`, its target graph's own placement.
    pub graph_placement: Option<GraphPlacement>,
}

/// The API sources attached to a graph (`f:liveDefaults`).
///
/// What an attached source supplies is *live*: a query of the graph reads it from
/// the API, and the value the graph stores for it is hidden.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveDefaults {
    /// `f:liveEnabled`. `None` is on.
    pub enabled: Option<bool>,
    /// `f:liveSource`.
    pub sources: Vec<LiveSource>,
    /// What is wrong with the group. A graph whose group has a problem refuses
    /// queries: one that read the stored values in place of live ones would not
    /// say so.
    pub problems: Vec<String>,
}

/// One attached source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSource {
    /// `f:apiSource`: the graph source's id, as the config writes it.
    pub source: String,
    /// `f:keepStored`: properties it supplies that stay stored.
    pub keep_stored: Vec<String>,
}

impl LiveDefaults {
    /// Whether any source is attached and in use.
    pub fn is_on(&self) -> bool {
        self.enabled != Some(false) && !(self.sources.is_empty() && self.problems.is_empty())
    }

    /// These settings of one graph over the ledger-wide ones, field by field. A
    /// list of sources replaces the ledger-wide list.
    pub fn merge_over(&self, base: &Self) -> Self {
        let (sources, problems) = match self.sources.is_empty() && self.problems.is_empty() {
            true => (&base.sources, &base.problems),
            false => (&self.sources, &self.problems),
        };
        Self {
            enabled: self.enabled.or(base.enabled),
            sources: sources.clone(),
            problems: problems.clone(),
        }
    }
}

/// Where the indexer keeps a user named graph's rows (`f:graphPlacement`).
/// The default graph and the reserved system graphs always keep their own
/// trees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GraphPlacement {
    /// `f:PlacementAuto` — the indexer places the graph; a small one shares
    /// the pooled tree with other small graphs.
    #[default]
    Auto,
    /// `f:PlacementDedicated` — the graph keeps its own trees whatever its
    /// size. A pooled graph moves out at the next index build.
    Dedicated,
}

/// The placement an index build applies to user named graphs: the ledger
/// default and per-graph overrides by graph IRI. Overrides naming the default
/// graph or a system graph are dropped — those graphs always keep their own
/// trees.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GraphPlacementIntent {
    pub default: GraphPlacement,
    pub overrides: Vec<(String, GraphPlacement)>,
}

impl GraphPlacementIntent {
    pub fn from_config(config: &LedgerConfig) -> Self {
        let placement =
            |indexing: &Option<IndexingDefaults>| indexing.as_ref().and_then(|i| i.graph_placement);
        let overrides = config
            .graph_overrides
            .iter()
            .filter(|gc| {
                gc.target_graph != fluree_vocab::config_iris::DEFAULT_GRAPH
                    && gc.target_graph != fluree_vocab::config_iris::TXN_META_GRAPH
            })
            .filter_map(|gc| Some((gc.target_graph.clone(), placement(&gc.indexing)?)))
            .collect();
        Self {
            default: placement(&config.indexing).unwrap_or_default(),
            overrides,
        }
    }
}

/// Full-text indexing defaults from the config graph (`f:fullTextDefaults`).
///
/// Declares properties whose string values should be BM25-indexed without
/// requiring the `@fulltext` datatype per value, and sets the default analyzer
/// language for untagged (non-`rdf:langString`) string values.
///
/// The `@fulltext` datatype keeps its zero-config shortcut semantics and
/// always indexes as English regardless of this config. See
/// `docs/indexing-and-search/fulltext.md` for the full user guide
/// (when to use which path, language support, per-graph overrides,
/// reindex workflow, datatype-vs-config coexistence rules).
#[derive(Debug, Clone, Default)]
pub struct FullTextDefaults {
    /// `f:defaultLanguage` — BCP-47 tag (e.g. `"en"`, `"fr"`) used for untagged
    /// plain-string values on configured properties. `None` falls back to
    /// English at resolution time.
    pub default_language: Option<String>,
    /// `f:property` — one entry per property to full-text index.
    pub properties: Vec<FullTextProperty>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

/// A configured full-text property (`f:FullTextProperty`).
///
/// Forward-compatible node shape: additional optional fields (per-property
/// language, boost, tokenizer, etc.) can be added here without a breaking
/// schema change.
#[derive(Debug, Clone)]
pub struct FullTextProperty {
    /// `f:target` — IRI of the property being indexed.
    pub target: String,
}

/// Retention policy from the config graph (`f:retentionDefaults`).
///
/// One entry per governed predicate. Entries merge by `f:target`, and each
/// field merges on its own: an absent field inherits, while an explicit
/// `false` / `0` overrides what it would inherit (see [`Self::merge_over`]).
/// Retention is durable state policy, so it has no override control and no
/// request-time override; it changes only by transacting the config graph.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionDefaults {
    /// `f:property` — one entry per governed predicate.
    pub properties: Vec<RetentionProperty>,
    /// What the reader could not accept. A non-empty list blocks retention
    /// processing for the ledger rather than reading as "no policy".
    pub problems: Vec<String>,
}

/// A retention property entry (`f:RetentionProperty`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionProperty {
    /// `f:target` — IRI of the governed predicate.
    pub target: String,
    /// `f:noHistory` — `None` inherits; system default `false`.
    pub no_history: Option<bool>,
    /// `f:ttl` — `None` inherits; `Some(0)` disables an inherited
    /// duration for future assertions.
    pub ttl_seconds: Option<u64>,
}

impl RetentionDefaults {
    /// Merge `self` (a graph's entries) over `base` (the ledger-wide ones).
    ///
    /// Entries pair up by target, and each field of a paired entry takes
    /// `self`'s value when set and `base`'s otherwise, so overriding
    /// `noHistory` keeps an inherited TTL. Unpaired entries from either side
    /// are kept; an empty `self` leaves `base` as it is.
    pub fn merge_over(&self, base: &Self) -> Self {
        let mut properties = base.properties.clone();
        for entry in &self.properties {
            match properties.iter_mut().find(|p| p.target == entry.target) {
                Some(slot) => {
                    slot.no_history = entry.no_history.or(slot.no_history);
                    slot.ttl_seconds = entry.ttl_seconds.or(slot.ttl_seconds);
                }
                None => properties.push(entry.clone()),
            }
        }
        let mut problems = base.problems.clone();
        problems.extend(self.problems.iter().cloned());
        Self {
            properties,
            problems,
        }
    }

    /// The entry for `target`, if any.
    pub fn property(&self, target: &str) -> Option<&RetentionProperty> {
        self.properties.iter().find(|p| p.target == target)
    }

    /// Whether any entry, once resolved, schedules expiry or drops history.
    pub fn is_active(&self) -> bool {
        self.properties
            .iter()
            .any(|p| p.ttl_seconds.is_some_and(|s| s > 0) || p.no_history == Some(true))
    }
}

/// Transact-time constraint defaults from the config graph (`f:transactDefaults`).
///
/// Controls enforcement of property-level constraints (e.g., `f:enforceUnique`)
/// during transaction staging. Constraint annotations are triples on property
/// IRIs that live in source graphs; this setting group activates enforcement
/// and points to those source graphs.
#[derive(Debug, Clone, Default)]
pub struct TransactDefaults {
    /// `f:uniqueEnabled` — enable/disable unique constraint enforcement.
    pub unique_enabled: Option<bool>,
    /// `f:constraintsSource` — references to graphs containing constraint annotations.
    /// Multiple sources are supported for additive per-graph merging.
    /// Defaults to `[defaultGraph]` (g_id=0) when empty and uniqueEnabled is true.
    pub constraints_sources: Vec<GraphSourceRef>,
    /// Override control for this setting group; `None` when it names none.
    pub override_control: Option<OverrideControl>,
}

// ============================================================================
// Empty setting groups
// ============================================================================
//
// A group node that sets nothing (no field, and no override control) reads
// the same as no group at all: every consumer treats an unset
// field as the system default. The config reader normalizes such a group to
// absent, which keeps the choice among several group pointers deterministic
// (an empty group never wins over a populated one).

impl PolicyDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.default_allow.is_none()
            && self.policy_source.is_none()
            && self.policy_class.is_none()
            && self.override_control.is_none()
    }
}

impl ShaclDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.enabled.is_none()
            && self.shapes_source.is_none()
            && self.additional_data_sources.is_empty()
            && self.validation_mode.is_none()
            && self.override_control.is_none()
    }
}

impl ReasoningDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.modes.is_none()
            && self.schema_source.is_none()
            && self.follow_owl_imports.is_none()
            && self.ontology_import_map.is_empty()
            && self.max_facts.is_none()
            && self.max_seconds.is_none()
            && self.max_memory_mb.is_none()
            && self.override_control.is_none()
    }
}

impl DatalogDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.enabled.is_none()
            && self.rules_source.is_none()
            && self.allow_query_time_rules.is_none()
            && self.override_control.is_none()
    }
}

impl ServingDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.serve_query.is_none()
            && self.serve_blocks.is_none()
            && self.public_visibility.is_none()
    }
}

impl QueryDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.union_default_graph.is_none()
    }
}

impl FullTextDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.default_language.is_none()
            && self.properties.is_empty()
            && self.override_control.is_none()
    }
}

impl RetentionDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.properties.is_empty() && self.problems.is_empty()
    }
}

impl LiveDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.enabled.is_none() && self.sources.is_empty() && self.problems.is_empty()
    }
}

impl TransactDefaults {
    /// No field is set.
    pub fn is_empty(&self) -> bool {
        self.unique_enabled.is_none()
            && self.constraints_sources.is_empty()
            && self.override_control.is_none()
    }
}

// ============================================================================
// Per-graph overrides
// ============================================================================

/// Per-graph config override (`f:GraphConfig`).
///
/// Identifies a target graph by IRI and overrides specific settings.
/// Only include settings being overridden — absent groups inherit
/// from ledger-wide config.
#[derive(Debug, Clone, Default)]
pub struct GraphConfig {
    /// `f:targetGraph` — IRI of the target graph, or `f:defaultGraph` /
    /// `f:txnMetaGraph` sentinel.
    pub target_graph: String,
    /// Policy overrides for this graph.
    pub policy: Option<PolicyDefaults>,
    /// SHACL overrides for this graph.
    pub shacl: Option<ShaclDefaults>,
    /// Reasoning overrides for this graph.
    pub reasoning: Option<ReasoningDefaults>,
    /// Datalog overrides for this graph.
    pub datalog: Option<DatalogDefaults>,
    /// Transact-time constraint overrides for this graph.
    pub transact: Option<TransactDefaults>,
    /// Full-text indexing overrides for this graph.
    pub full_text: Option<FullTextDefaults>,
    /// Retention overrides for this graph.
    pub retention: Option<RetentionDefaults>,
    /// Indexing overrides for this graph.
    pub indexing: Option<IndexingDefaults>,
    /// The API sources attached to this graph.
    pub live: Option<LiveDefaults>,
}

// ============================================================================
// Override control
// ============================================================================

/// Controls whether higher-priority sources (per-graph configs, query-time opts)
/// can override a setting group's values.
///
/// Permissiveness ordering: `None` < `IdentityRestricted` < `AllowAll`.
///
/// A group that names no `f:overrideControl` holds `None` in its
/// `Option<OverrideControl>`, and there is no single meaning for that: a
/// request may override a setting the config left as a default, but not a
/// guarantee it wrote. Each gate says which it is, through
/// [`Self::permits_default_override`] or [`Self::permits_guarantee_override`].
#[derive(Debug, Clone)]
pub enum OverrideControl {
    /// No overrides permitted, regardless of identity.
    None,
    /// Any request can override.
    AllowAll,
    /// Only requests with a verified identity in `allowed_identities` can override.
    IdentityRestricted {
        allowed_identities: HashSet<Arc<str>>,
    },
}

impl OverrideControl {
    /// Whether a request may override a setting that is a default (reasoning
    /// modes, datalog, inline shapes): permitted unless the group's control
    /// says otherwise.
    pub fn permits_default_override(
        control: Option<&Self>,
        request_identity: Option<&crate::VerifiedIdentity>,
    ) -> bool {
        control.is_none_or(|c| c.permits_override(request_identity))
    }

    /// Whether a request may override a guarantee the config wrote (its policy
    /// defaults, a SHACL `reject`): only a control the group names can permit
    /// it.
    pub fn permits_guarantee_override(
        control: Option<&Self>,
        request_identity: Option<&crate::VerifiedIdentity>,
    ) -> bool {
        control.is_some_and(|c| c.permits_override(request_identity))
    }

    /// The control of a per-graph group merged over the ledger-wide group's:
    /// one named on only one side applies as named, and when both name one the
    /// stricter wins ([`Self::effective_min`]).
    pub fn merge_per_graph(ledger_wide: Option<&Self>, per_graph: Option<&Self>) -> Option<Self> {
        match (ledger_wide, per_graph) {
            (Some(lw), Some(pg)) => Some(lw.effective_min(pg)),
            (lw, pg) => lw.or(pg).cloned(),
        }
    }

    /// Permissiveness level for ordering comparisons.
    /// `None` (0) < `IdentityRestricted` (1) < `AllowAll` (2).
    fn permissiveness(&self) -> u8 {
        match self {
            OverrideControl::None => 0,
            OverrideControl::IdentityRestricted { .. } => 1,
            OverrideControl::AllowAll => 2,
        }
    }

    /// Compute effective override control as the minimum of two controls.
    ///
    /// Per-graph configs can only **tighten** (restrict), not loosen, the
    /// ledger-wide override control. This function computes `min(self, other)`
    /// under the permissiveness ordering.
    ///
    /// When both are `IdentityRestricted`, the effective `allowed_identities`
    /// is the **intersection** of the two sets.
    pub fn effective_min(&self, other: &OverrideControl) -> OverrideControl {
        let self_perm = self.permissiveness();
        let other_perm = other.permissiveness();

        match self_perm.cmp(&other_perm) {
            std::cmp::Ordering::Less => self.clone(),
            std::cmp::Ordering::Greater => other.clone(),
            std::cmp::Ordering::Equal => match (self, other) {
                (
                    OverrideControl::IdentityRestricted {
                        allowed_identities: a,
                    },
                    OverrideControl::IdentityRestricted {
                        allowed_identities: b,
                    },
                ) => OverrideControl::IdentityRestricted {
                    allowed_identities: a.intersection(b).cloned().collect(),
                },
                _ => self.clone(),
            },
        }
    }

    /// Check if a given request identity is permitted to override.
    ///
    /// `request_identity` is the auth-layer-verified identity.
    /// `None` means anonymous (no verified identity).
    pub fn permits_override(&self, request_identity: Option<&crate::VerifiedIdentity>) -> bool {
        match self {
            OverrideControl::None => false,
            OverrideControl::AllowAll => true,
            OverrideControl::IdentityRestricted { allowed_identities } => request_identity
                .map(|id| allowed_identities.contains(id.as_str()))
                .unwrap_or(false),
        }
    }
}

// ============================================================================
// Graph source references
// ============================================================================

/// Reference to a graph source (local or remote) with trust controls.
///
/// Named `GraphSourceRef` (not `GraphRef`) to avoid confusion with the
/// internal `GraphRef` enum used for fragment parsing in `fluree_ext.rs`.
///
/// Corresponds to `f:GraphRef` in the config graph schema.
#[derive(Debug, Clone)]
pub struct GraphSourceRef {
    /// Ledger identifier (e.g., `"mydb:main"`). `None` = same ledger.
    pub ledger: Option<String>,
    /// Graph selector: `"f:defaultGraph"`, `"f:txnMetaGraph"`, or a graph IRI.
    pub graph_selector: Option<String>,
    /// Pin to a specific commit number. Mutually exclusive with other temporal selectors.
    pub at_t: Option<i64>,
    /// Trust policy for this reference.
    pub trust_policy: Option<TrustPolicy>,
    /// Rollback guard — freshness constraints for this reference.
    pub rollback_guard: Option<RollbackGuard>,
}

/// Trust verification model for a [`GraphSourceRef`].
#[derive(Debug, Clone)]
pub struct TrustPolicy {
    /// How to validate the referenced graph.
    pub trust_mode: TrustMode,
}

/// Freshness constraints for a [`GraphSourceRef`].
///
/// Corresponds to `f:RollbackGuard` in the config graph schema.
/// Prevents accepting stale or rolled-back heads from a nameservice.
#[derive(Debug, Clone)]
pub struct RollbackGuard {
    /// Reject any resolved head where `head_t < min_t`.
    pub min_t: Option<i64>,
}

/// How to validate a remote graph reference.
///
/// Values are IRIs in the `f:` namespace (e.g., `f:Trusted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrustMode {
    /// `f:Trusted` — accept nameservice head without additional validation.
    Trusted,
    /// `f:SignedIndex` — verify signed index root.
    SignedIndex,
    /// `f:CommitVerified` — full commit chain verification.
    CommitVerified,
}

/// SHACL validation mode.
///
/// Values are IRIs in the `f:` namespace. Serialized lowercase
/// (`"reject"` / `"warn"`) — the form `opts.validationMode` uses on
/// transaction requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ValidationMode {
    /// `f:ValidationReject` — reject transactions that fail SHACL validation.
    Reject,
    /// `f:ValidationWarn` — warn but allow transactions that fail SHACL validation.
    Warn,
}

impl ValidationMode {
    /// Parse the request-surface string form (case-insensitive
    /// `"reject"` / `"warn"`). `None` for anything else.
    pub fn parse_opt(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "reject" => Some(ValidationMode::Reject),
            "warn" => Some(ValidationMode::Warn),
            _ => None,
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn identity_set(ids: &[&str]) -> HashSet<Arc<str>> {
        ids.iter().map(|s| Arc::from(*s)).collect()
    }

    // --- OverrideControl::effective_min ---

    #[test]
    fn effective_min_none_with_allow_all() {
        let result = OverrideControl::None.effective_min(&OverrideControl::AllowAll);
        assert!(matches!(result, OverrideControl::None));
    }

    #[test]
    fn effective_min_allow_all_with_none() {
        let result = OverrideControl::AllowAll.effective_min(&OverrideControl::None);
        assert!(matches!(result, OverrideControl::None));
    }

    #[test]
    fn effective_min_none_with_identity_restricted() {
        let restricted = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        let result = OverrideControl::None.effective_min(&restricted);
        assert!(matches!(result, OverrideControl::None));
    }

    #[test]
    fn effective_min_identity_restricted_with_none() {
        let restricted = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        let result = restricted.effective_min(&OverrideControl::None);
        assert!(matches!(result, OverrideControl::None));
    }

    #[test]
    fn effective_min_allow_all_with_identity_restricted() {
        let restricted = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        let result = OverrideControl::AllowAll.effective_min(&restricted);
        match result {
            OverrideControl::IdentityRestricted { allowed_identities } => {
                assert!(allowed_identities.contains("did:key:alice"));
                assert_eq!(allowed_identities.len(), 1);
            }
            other => panic!("Expected IdentityRestricted, got {other:?}"),
        }
    }

    #[test]
    fn effective_min_identity_restricted_with_allow_all() {
        let restricted = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        let result = restricted.effective_min(&OverrideControl::AllowAll);
        match result {
            OverrideControl::IdentityRestricted { allowed_identities } => {
                assert!(allowed_identities.contains("did:key:alice"));
                assert_eq!(allowed_identities.len(), 1);
            }
            other => panic!("Expected IdentityRestricted, got {other:?}"),
        }
    }

    #[test]
    fn effective_min_two_identity_restricted_intersects() {
        let a = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice", "did:key:bob"]),
        };
        let b = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice", "did:key:carol"]),
        };
        let result = a.effective_min(&b);
        match result {
            OverrideControl::IdentityRestricted { allowed_identities } => {
                assert!(allowed_identities.contains("did:key:alice"));
                assert!(!allowed_identities.contains("did:key:bob"));
                assert!(!allowed_identities.contains("did:key:carol"));
                assert_eq!(allowed_identities.len(), 1);
            }
            other => panic!("Expected IdentityRestricted, got {other:?}"),
        }
    }

    #[test]
    fn effective_min_two_identity_restricted_empty_intersection() {
        let a = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        let b = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:bob"]),
        };
        let result = a.effective_min(&b);
        match result {
            OverrideControl::IdentityRestricted { allowed_identities } => {
                assert!(allowed_identities.is_empty());
            }
            other => panic!("Expected IdentityRestricted, got {other:?}"),
        }
    }

    #[test]
    fn effective_min_none_with_none() {
        let result = OverrideControl::None.effective_min(&OverrideControl::None);
        assert!(matches!(result, OverrideControl::None));
    }

    #[test]
    fn effective_min_allow_all_with_allow_all() {
        let result = OverrideControl::AllowAll.effective_min(&OverrideControl::AllowAll);
        assert!(matches!(result, OverrideControl::AllowAll));
    }

    // --- OverrideControl::permits_override ---

    #[test]
    fn permits_override_none_always_false() {
        assert!(!OverrideControl::None
            .permits_override(Some(&crate::VerifiedIdentity::new("did:key:alice"))));
        assert!(!OverrideControl::None.permits_override(None));
    }

    #[test]
    fn permits_override_allow_all_always_true() {
        assert!(OverrideControl::AllowAll
            .permits_override(Some(&crate::VerifiedIdentity::new("did:key:alice"))));
        assert!(OverrideControl::AllowAll.permits_override(None));
    }

    #[test]
    fn permits_override_identity_restricted_matching() {
        let ctrl = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice", "did:key:bob"]),
        };
        assert!(ctrl.permits_override(Some(&crate::VerifiedIdentity::new("did:key:alice"))));
        assert!(ctrl.permits_override(Some(&crate::VerifiedIdentity::new("did:key:bob"))));
    }

    #[test]
    fn permits_override_identity_restricted_non_matching() {
        let ctrl = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        assert!(!ctrl.permits_override(Some(&crate::VerifiedIdentity::new("did:key:bob"))));
    }

    #[test]
    fn permits_override_identity_restricted_anonymous() {
        let ctrl = OverrideControl::IdentityRestricted {
            allowed_identities: identity_set(&["did:key:alice"]),
        };
        assert!(!ctrl.permits_override(None));
    }

    #[test]
    fn permits_override_identity_restricted_empty_set() {
        let ctrl = OverrideControl::IdentityRestricted {
            allowed_identities: HashSet::new(),
        };
        assert!(!ctrl.permits_override(Some(&crate::VerifiedIdentity::new("did:key:alice"))));
        assert!(!ctrl.permits_override(None));
    }

    // --- LedgerConfig defaults ---

    #[test]
    fn ledger_config_default_is_unconfigured() {
        let config = LedgerConfig::default();
        assert!(config.config_id.is_none());
        assert!(config.policy.is_none());
        assert!(config.shacl.is_none());
        assert!(config.reasoning.is_none());
        assert!(config.datalog.is_none());
        assert!(config.transact.is_none());
        assert!(config.graph_overrides.is_empty());
    }

    #[test]
    fn placement_intent_keeps_user_graph_overrides() {
        let indexing = |p| {
            Some(IndexingDefaults {
                graph_placement: Some(p),
            })
        };
        let config = LedgerConfig {
            indexing: indexing(GraphPlacement::Dedicated),
            graph_overrides: vec![
                GraphConfig {
                    target_graph: "http://ex/g".into(),
                    indexing: indexing(GraphPlacement::Auto),
                    ..Default::default()
                },
                GraphConfig {
                    target_graph: fluree_vocab::config_iris::DEFAULT_GRAPH.into(),
                    indexing: indexing(GraphPlacement::Auto),
                    ..Default::default()
                },
                GraphConfig {
                    target_graph: "http://ex/no-placement".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let intent = GraphPlacementIntent::from_config(&config);
        assert_eq!(intent.default, GraphPlacement::Dedicated);
        assert_eq!(
            intent.overrides,
            vec![("http://ex/g".to_string(), GraphPlacement::Auto)]
        );
        assert_eq!(
            GraphPlacementIntent::from_config(&LedgerConfig::default()).default,
            GraphPlacement::Auto
        );
    }

    #[test]
    fn an_absent_control_permits_defaults_but_not_guarantees() {
        let anyone = crate::VerifiedIdentity::new("did:key:anyone");
        for identity in [None, Some(&anyone)] {
            assert!(OverrideControl::permits_default_override(None, identity));
            assert!(!OverrideControl::permits_guarantee_override(None, identity));
        }
        let all = OverrideControl::AllowAll;
        assert!(OverrideControl::permits_guarantee_override(
            Some(&all),
            None
        ));
        let none = OverrideControl::None;
        assert!(!OverrideControl::permits_default_override(
            Some(&none),
            Some(&anyone)
        ));
    }

    #[test]
    fn merge_per_graph_keeps_a_control_named_on_either_side() {
        let none = OverrideControl::None;
        let all = OverrideControl::AllowAll;
        assert!(OverrideControl::merge_per_graph(None, None).is_none());
        assert!(matches!(
            OverrideControl::merge_per_graph(None, Some(&all)),
            Some(OverrideControl::AllowAll)
        ));
        assert!(matches!(
            OverrideControl::merge_per_graph(Some(&none), None),
            Some(OverrideControl::None)
        ));
        assert!(matches!(
            OverrideControl::merge_per_graph(Some(&all), Some(&none)),
            Some(OverrideControl::None)
        ));
    }
}
