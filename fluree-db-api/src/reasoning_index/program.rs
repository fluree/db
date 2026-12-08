//! A reasoning index's program: what is registered, and the settled form a
//! query is matched against.
//!
//! A program is registered as the reasoning keys a query would carry
//! (`reasoning`, `rules`, `ontology`, `reasoningTime`, `@context`) plus an
//! optional `graph`, the IRI of the graph it reasons against. Both the worker
//! and a query settle reasoning the same way — ledger-config defaults,
//! precedence, rule sources, the schema bundle — and the **settled key** is a
//! digest of what that produced. A query is served from a generation only when
//! its settled key equals the generation's, so a change to the ledger's
//! reasoning configuration can never be answered from an index computed under
//! the old one.

use fluree_db_core::reasoning_index::{program_id, ClockPolicy, SemanticKey};
use fluree_db_core::{ContentId, ContentKind, GraphId};
use fluree_db_query::datalog_rules::{ImportOrigin, ImportedRules, RuleLanguage};
use fluree_db_query::ir::ReasoningConfig;
use serde_json::{Map, Value as JsonValue};
use sha2::{Digest, Sha256};

use crate::{ApiError, Result};

/// The keys a registered program may carry.
const PROGRAM_KEYS: &[&str] = &[
    "@context",
    "reasoning",
    "rules",
    "ontology",
    "reasoningTime",
    "reasoningBudget",
    "graph",
];

/// The query keys a program contributes when it is settled like a query.
pub(crate) const QUERY_KEYS: &[&str] = &[
    "@context",
    "reasoning",
    "rules",
    "ontology",
    "reasoningTime",
    "reasoningBudget",
];

/// JSON with object keys sorted at every depth, so equal programs encode to
/// equal bytes.
pub(crate) fn canonical(value: &JsonValue) -> JsonValue {
    match value {
        JsonValue::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for key in keys {
                out.insert(key.clone(), canonical(&map[key]));
            }
            JsonValue::Object(out)
        }
        JsonValue::Array(items) => JsonValue::Array(items.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

/// Canonical bytes: a sorted-key JSON encoding.
pub(crate) fn canonical_bytes(value: &JsonValue) -> Vec<u8> {
    // `canonical` builds maps in sorted order; serde_json writes them in
    // iteration order whether or not `preserve_order` is enabled.
    serde_json::to_vec(&canonical(value)).expect("JSON value serializes")
}

/// Validate a registration request and return its canonical form.
pub(crate) fn canonical_program(program: &JsonValue) -> Result<JsonValue> {
    let obj = program
        .as_object()
        .ok_or_else(|| ApiError::invalid_query("a reasoning program is a JSON object"))?;
    if let Some(key) = obj.keys().find(|k| !PROGRAM_KEYS.contains(&k.as_str())) {
        return Err(ApiError::invalid_query(format!(
            "a reasoning program carries only {PROGRAM_KEYS:?}; found `{key}`"
        )));
    }
    if !obj.contains_key("reasoning") && !obj.contains_key("rules") {
        return Err(ApiError::invalid_query(
            "a reasoning program names its reasoning (`reasoning`) or its rules (`rules`)",
        ));
    }
    if let Some(graph) = obj.get("graph") {
        if !graph.is_string() {
            return Err(ApiError::invalid_query(
                "a reasoning program's `graph` is the IRI of the graph it reasons against",
            ));
        }
    }
    Ok(canonical(program))
}

/// The registration's semantic key: the program by content, its graph and
/// its clock.
pub(crate) fn registration_key(canonical_program: &JsonValue) -> SemanticKey {
    let clock = match canonical_program
        .get("reasoningTime")
        .and_then(|v| v.as_str())
    {
        Some(time) => ClockPolicy::Fixed {
            time: time.to_string(),
        },
        None => ClockPolicy::SnapshotCommitTime,
    };
    SemanticKey {
        program: program_id(&canonical_bytes(canonical_program)),
        reasoned_graph: canonical_program
            .get("graph")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        clock,
    }
}

/// The query a program is settled as: its reasoning keys over a pattern that
/// is never executed.
pub(crate) fn settling_query(canonical_program: &JsonValue) -> JsonValue {
    let mut query = Map::new();
    for &key in QUERY_KEYS {
        if let Some(value) = canonical_program.get(key) {
            query.insert(key.to_string(), value.clone());
        }
    }
    query.insert("select".to_string(), serde_json::json!(["?s"]));
    query.insert(
        "where".to_string(),
        serde_json::json!({"@id": "?s", "?p": "?o"}),
    );
    JsonValue::Object(query)
}

/// The digest of settled reasoning, as a query and the worker both reach it,
/// for the graph `g_id` it reasons against, under `engine` semantics. Budgets
/// are left out: an index holds only complete results, so a budget never
/// changes what it holds.
pub(crate) fn settled_key(reasoning: &ReasoningConfig, g_id: GraphId, engine: u32) -> ContentId {
    let mut settled = settled_value(reasoning, g_id);
    settled["engine"] = engine.into();
    ContentId::new(ContentKind::LedgerConfig, &canonical_bytes(&settled))
}

/// The settled key a build before engine versioning digested.
#[cfg(test)]
pub(crate) fn unversioned_settled_key(reasoning: &ReasoningConfig, g_id: GraphId) -> ContentId {
    ContentId::new(
        ContentKind::LedgerConfig,
        &canonical_bytes(&settled_value(reasoning, g_id)),
    )
}

fn settled_value(reasoning: &ReasoningConfig, g_id: GraphId) -> JsonValue {
    let modes = &reasoning.modes;
    let schema_digest = reasoning
        .schema_bundle
        .as_ref()
        .filter(|bundle| !bundle.is_empty())
        .map(|bundle| {
            let mut hasher = Sha256::new();
            for flake in bundle.flakes_for_merge() {
                hasher.update(serde_json::to_vec(&flake).expect("flake serializes"));
            }
            hex::encode(hasher.finalize())
        });
    let mut settled = serde_json::json!({
        "rdfs": modes.rdfs,
        "owl2ql": modes.owl2ql,
        "datalog": modes.datalog,
        "owl2rl": modes.owl2rl,
        "owlDatalog": modes.owl_datalog,
        "rules": modes.rules.iter().map(canonical).collect::<Vec<_>>(),
        "ontology": modes.ontology.as_ref().map(canonical),
        "evaluationTime": modes.evaluation_time.as_ref().map(ToString::to_string),
        "rulesSource": reasoning.rules_source_g_id,
        "graph": g_id,
        "schema": schema_digest,
    });
    // Present only with rules from another ledger, so every other settled
    // key is the one it was.
    if let Some(imported) = reasoning.imported_rules.as_deref() {
        settled["importedRules"] = imported_rules_value(imported);
    }
    settled
}

/// Rules read from another ledger, as a settled key holds them: whether they
/// run beside the ledger's own stored rules or in their place, and each rule
/// by IRI, language and the digest of its source. Not where or when they were
/// read: the same rules derive the same facts.
fn imported_rules_value(imported: &ImportedRules) -> JsonValue {
    let mut rules: Vec<(&str, &str, String)> = imported
        .rules
        .iter()
        .map(|rule| {
            let language = match rule.language {
                RuleLanguage::JsonLd => "jsonld",
                RuleLanguage::Sparql => "sparql",
            };
            let source = hex::encode(Sha256::digest(rule.source.as_bytes()));
            (rule.id.as_str(), language, source)
        })
        .collect();
    rules.sort();
    let origin = match imported.origin {
        ImportOrigin::RulesSource => "rulesSource",
        ImportOrigin::RulesFrom => "rulesFrom",
    };
    serde_json::json!({"origin": origin, "rules": rules})
}

/// Whether settled reasoning runs anything an index could hold.
pub(crate) fn materializes(reasoning: &ReasoningConfig) -> bool {
    let modes = &reasoning.modes;
    modes.owl2rl || modes.owl_datalog || modes.datalog || !modes.rules.is_empty()
}

/// Whether a query served from an index under this settled reasoning still
/// rewrites its patterns. `rdfs` and `owl2ql` widen the query rather than
/// materialize, so an index cannot hold what they add; OWL 2 RL
/// materializes all of it, and the rewrite steps aside when it runs.
pub(crate) fn serves_rewrites(reasoning: &ReasoningConfig) -> bool {
    let modes = &reasoning.modes;
    !modes.owl2rl && (modes.rdfs || modes.owl2ql)
}

/// The reasoning a query runs with against an index: the settled reasoning
/// without what the index materialized.
pub(crate) fn served_reasoning(settled: &ReasoningConfig) -> ReasoningConfig {
    if !serves_rewrites(settled) {
        return ReasoningConfig {
            modes: fluree_db_query::ir::ReasoningModes::none(),
            ..Default::default()
        };
    }
    let mut served = settled.clone();
    let modes = &mut served.modes;
    modes.datalog = false;
    modes.owl_datalog = false;
    modes.rules.clear();
    served.rules_source_g_id = None;
    served.imported_rules = None;
    served
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn equal_programs_have_equal_keys_whatever_their_key_order() {
        let a =
            canonical_program(&json!({"reasoning": "owl2rl", "@context": {"ex": "x:"}})).unwrap();
        let b =
            canonical_program(&json!({"@context": {"ex": "x:"}, "reasoning": "owl2rl"})).unwrap();
        assert_eq!(registration_key(&a), registration_key(&b));
    }

    #[test]
    fn a_fixed_time_is_part_of_the_key() {
        let fixed = canonical_program(
            &json!({"reasoning": "datalog", "reasoningTime": "2026-01-01T00:00:00Z"}),
        )
        .unwrap();
        assert!(matches!(
            registration_key(&fixed).clock,
            ClockPolicy::Fixed { .. }
        ));
        let snapshot = canonical_program(&json!({"reasoning": "datalog"})).unwrap();
        assert_eq!(
            registration_key(&snapshot).clock,
            ClockPolicy::SnapshotCommitTime
        );
    }

    /// Rules from another ledger are part of the key, by content and by
    /// whether they replace the ledger's own; without them the key is the
    /// one it was.
    #[test]
    fn imported_rules_are_part_of_the_settled_key() {
        use fluree_db_query::datalog_rules::ImportedRule;
        let rule = |id: &str, source: &str| ImportedRule {
            id: id.to_string(),
            language: RuleLanguage::JsonLd,
            source: source.to_string(),
        };
        let imported = |origin, rules: Vec<ImportedRule>| ReasoningConfig {
            imported_rules: Some(std::sync::Arc::new(ImportedRules {
                ledger: "rules:main".to_string(),
                graph: "http://example.org/rules".to_string(),
                t: 1,
                commit_id: None,
                rules,
                origin,
            })),
            ..Default::default()
        };
        let key = |config: &ReasoningConfig| settled_key(config, 0, 1);
        let configured = imported(ImportOrigin::RulesSource, vec![rule("ex:a", "{}")]);

        let none = ReasoningConfig::default();
        assert!(settled_value(&none, 0).get("importedRules").is_none());

        assert_ne!(key(&none), key(&configured));
        assert_ne!(
            key(&configured),
            key(&imported(ImportOrigin::RulesFrom, vec![rule("ex:a", "{}")]))
        );
        assert_ne!(
            key(&configured),
            key(&imported(
                ImportOrigin::RulesSource,
                vec![rule("ex:a", "{ }")]
            ))
        );
        let mut elsewhere = imported(ImportOrigin::RulesSource, vec![rule("ex:a", "{}")]);
        if let Some(rules) = elsewhere.imported_rules.as_mut() {
            let rules = std::sync::Arc::make_mut(rules);
            rules.ledger = "other:main".to_string();
            rules.t = 9;
        }
        assert_eq!(key(&configured), key(&elsewhere));
    }

    #[test]
    fn unknown_keys_and_empty_programs_are_refused() {
        assert!(canonical_program(&json!({"reasoning": "owl2rl", "where": {}})).is_err());
        assert!(canonical_program(&json!({"@context": {}})).is_err());
        assert!(canonical_program(&json!({"reasoning": "owl2rl", "graph": 3})).is_err());
    }
}
