//! Term-neutral wire form for cross-ledger policy artifacts.
//!
//! See `docs/design/cross-ledger-model-enforcement.md`. The wire form
//! is what a cross-ledger resolver produces and what the per-instance
//! governance-artifact cache stores: IRIs throughout, no Sids. It is
//! shareable across every data ledger that references the same model
//! graph at the same model-t.
//!
//! Translation to a Sid-form [`PolicySet`] happens at request time
//! against the data ledger's term space via
//! [`build_policy_set_from_wire`]. The translation function takes a
//! closure for IRI resolution so this crate stays free of
//! `LedgerSnapshot` references; production passes a closure wrapping
//! `LedgerSnapshot::encode_iri`.

use crate::error::Result;
use crate::index::build_policy_set;
use crate::types::{
    ConditionState, PolicyAction, PolicyQuery, PolicyQueryLanguage, PolicyRestriction, PolicySet,
    PolicyValue, TargetMode, WriteVerbs,
};
use fluree_db_core::{IndexStats, Sid};
use std::collections::HashSet;

/// Term-neutral policy artifact materialized from a model ledger.
///
/// Cached by the API layer keyed on `(origin.model_ledger_id,
/// origin.graph_iri, origin.resolved_t, origin.commit_id)`.
#[derive(Debug, Clone)]
pub struct PolicyArtifactWire {
    /// Provenance for diagnostics and cache key derivation.
    pub origin: WireOrigin,
    /// Policy rules in the order they were read from the model graph.
    pub restrictions: Vec<WireRestriction>,
}

/// Provenance for a wire artifact.
#[derive(Debug, Clone)]
pub struct WireOrigin {
    /// Canonical model ledger id (`NsRecord.ledger_id`), never a
    /// user-typed alias.
    pub model_ledger_id: String,
    /// Graph IRI within the model ledger whose triples produced this
    /// artifact.
    pub graph_iri: String,
    /// Model ledger `t` at which the artifact was materialized.
    pub resolved_t: i64,
    /// Model ledger head commit at `resolved_t`.
    pub commit_id: Option<fluree_db_core::ContentId>,
}

/// IRI-form mirror of [`PolicyRestriction`].
///
/// `targets` and `for_classes` are `Vec<String>` (not `HashSet`)
/// because ordering is irrelevant to PolicySet construction and Vec
/// serializes more efficiently. They are rebuilt into HashSets during
/// translation.
///
/// `policy_types` carries the rule subject's `rdf:type` IRIs so the
/// translation step can filter by the data ledger's configured
/// `f:policyClass` set via exact IRI intersection. This keeps the
/// cross-ledger cache shareable across every data ledger that
/// references the same model graph — different policy-class
/// configurations don't produce different wire artifacts.
#[derive(Debug, Clone)]
pub struct WireRestriction {
    /// Policy rule IRI (subject in the source graph).
    pub id: String,
    /// Every `rdf:type` value declared on the rule subject in the
    /// source graph (decoded to IRI form). Used by the translator to
    /// intersect with the data ledger's configured `f:policyClass`
    /// set. Phase 1a uses exact IRI matching only; subclass
    /// entailment is a later enhancement.
    pub policy_types: Vec<String>,
    /// Targeting mode (`f:onSubject` / `f:onProperty` / `f:onClass` /
    /// default).
    pub target_mode: TargetMode,
    /// Target IRIs: subjects or properties, per `target_mode`.
    pub targets: Vec<String>,
    /// The subjects an `OnProperty` rule is narrowed to, if it names any.
    pub for_subjects: Option<Vec<String>>,
    /// `f:action`.
    pub action: PolicyAction,
    /// Explicit write verbs (`f:create`/`f:update`/`f:delete`), if any.
    /// `None` = bare `f:modify` legacy semantics.
    pub verbs: Option<WriteVerbs>,
    /// `f:allow` / `f:query` effect.
    pub value: WirePolicyValue,
    /// `f:required` flag.
    pub required: bool,
    /// Optional `f:exMessage`.
    pub message: Option<String>,
    /// `f:onClass` was set, alone or beside other targets.
    pub class_policy: bool,
    /// Target class IRIs for `f:onClass` policies.
    pub for_classes: Vec<String>,
}

/// IRI-form mirror of [`PolicyValue`].
///
/// `Query` stores its source text verbatim (plus the language tag) — it
/// is already term-neutral; the policy query executor re-interns IRIs at
/// execution time against the data ledger's term space.
#[derive(Debug, Clone)]
pub enum WirePolicyValue {
    Allow,
    Deny,
    Query {
        source: String,
        language: PolicyQueryLanguage,
        state: ConditionState,
    },
}

/// Translate a wire artifact into a list of Sid-form
/// [`PolicyRestriction`]s against a data ledger's term space.
///
/// This is the lower-level entry point used by the API layer when it
/// needs to merge cross-ledger restrictions into the existing
/// `build_policy_context_from_opts` flow (which builds the indexed
/// `PolicySet` itself with stats applied later). Callers that just
/// want a ready-to-use `PolicySet` should use
/// [`build_policy_set_from_wire`] instead.
///
/// `resolve_iri` is the term-translation hook. Production wraps
/// `LedgerSnapshot::encode_iri`; tests can pass an in-memory stub.
///
/// `policy_class_filter` (optional) is an exact IRI intersection
/// against each restriction's `policy_types`. When `Some(set)`:
///
/// - A restriction passes if any IRI in its `policy_types` appears
///   in `set`.
/// - A restriction whose `policy_types` is empty is **dropped**
///   (an untyped policy can never satisfy a class-based filter).
///
/// When `None`, every restriction in the wire artifact is included
/// — useful for callers that have already filtered, or for tests.
///
/// IRIs that fail to resolve are dropped from their target set; the
/// restriction is still included in the result with the unresolvable
/// targets removed. Its `id` remains observable for diagnostics. The
/// resolver itself decides whether unresolved IRIs should be
/// interned on demand against D — this function preserves whatever
/// the closure returns and applies no policy of its own.
pub fn wire_to_restrictions<R>(
    wire: &PolicyArtifactWire,
    resolve_iri: R,
    policy_class_filter: Option<&HashSet<String>>,
) -> Result<Vec<PolicyRestriction>>
where
    R: Fn(&str) -> Option<Sid>,
{
    let mut out = Vec::with_capacity(wire.restrictions.len());
    for w in &wire.restrictions {
        if let Some(filter) = policy_class_filter {
            if !w.policy_types.iter().any(|t| filter.contains(t)) {
                continue;
            }
        }
        // Translate target IRIs against D's term space. IRIs M
        // references but D has never seen drop here.
        //
        // A WARN log surfaces the drop so operators can debug a
        // cross-ledger policy that quietly narrows scope: if every
        // target IRI is M-only, the resulting restriction has an
        // empty target set and `build_policy_set` treats it as
        // "applies to nothing" — effectively a no-op. The
        // alternative (dropping the entire restriction on
        // any-targets-empty) would diverge from same-ledger
        // semantics, where a same-ledger policy with the same IRI
        // set also produces an empty `targets` and the same
        // engine behavior. We surface the discrepancy via logs
        // rather than silently changing scope OR diverging from
        // the same-ledger contract.
        let total_targets = w.targets.len();
        let targets: HashSet<Sid> = w
            .targets
            .iter()
            .filter_map(|iri| resolve_iri(iri))
            .collect();
        if total_targets > 0 && targets.len() < total_targets {
            tracing::warn!(
                restriction_id = ?w.id,
                requested = total_targets,
                resolved = targets.len(),
                "cross-ledger policy restriction has target IRIs not registered \
                 on the data ledger; those targets will not be enforced. Register \
                 the IRIs on D, or remove them from the model ledger restriction."
            );
        }
        // Stays `Some` when every subject drops: the rule then matches none,
        // where `None` would match them all.
        let for_subjects: Option<HashSet<Sid>> = w
            .for_subjects
            .as_ref()
            .map(|iris| iris.iter().filter_map(|iri| resolve_iri(iri)).collect());
        let requested_subjects = w.for_subjects.as_ref().map_or(0, Vec::len);
        let resolved_subjects = for_subjects.as_ref().map_or(0, HashSet::len);
        if resolved_subjects < requested_subjects {
            tracing::warn!(
                restriction_id = ?w.id,
                requested = requested_subjects,
                resolved = resolved_subjects,
                "cross-ledger policy restriction has for-subject IRIs not registered \
                 on the data ledger; subject scope will be narrower than authored."
            );
        }
        let total_for_classes = w.for_classes.len();
        let for_classes: HashSet<Sid> = w
            .for_classes
            .iter()
            .filter_map(|iri| resolve_iri(iri))
            .collect();
        if total_for_classes > 0 && for_classes.len() < total_for_classes {
            tracing::warn!(
                restriction_id = ?w.id,
                requested = total_for_classes,
                resolved = for_classes.len(),
                "cross-ledger policy restriction has for-class IRIs not registered \
                 on the data ledger; class scope will be narrower than authored."
            );
        }
        let value = match &w.value {
            WirePolicyValue::Allow => PolicyValue::Allow,
            WirePolicyValue::Deny => PolicyValue::Deny,
            WirePolicyValue::Query {
                source,
                language,
                state,
            } => PolicyValue::Query(PolicyQuery {
                source: source.clone(),
                language: *language,
                state: *state,
            }),
        };
        out.push(PolicyRestriction {
            id: w.id.clone(),
            target_mode: w.target_mode,
            targets,
            action: w.action,
            verbs: w.verbs,
            value,
            required: w.required,
            message: w.message.clone(),
            for_subjects,
            class_policy: w.class_policy,
            for_classes,
            // Class checks are decided per index entry by
            // `build_policy_set`.
            class_check_needed: false,
        });
    }
    Ok(out)
}

/// Translate a wire artifact directly into a Sid-form [`PolicySet`].
///
/// Thin wrapper over [`wire_to_restrictions`] + [`build_policy_set`]
/// — useful for callers (and tests) that don't need to fold the
/// restrictions into the same-ledger materializer's flow. Does no
/// `policy_class` filtering; pass a pre-filtered wire artifact (or
/// use `wire_to_restrictions` directly with a filter).
pub fn build_policy_set_from_wire<R>(
    wire: &PolicyArtifactWire,
    resolve_iri: R,
    stats: Option<&IndexStats>,
    action_filter: PolicyAction,
) -> Result<PolicySet>
where
    R: Fn(&str) -> Option<Sid>,
{
    let restrictions = wire_to_restrictions(wire, resolve_iri, None)?;
    // Cross-ledger wire policies apply in the data ledger's term space, but
    // this path has no hierarchy handle yet — no RDFS expansion (matches the
    // pre-entailment behavior for wire policies).
    Ok(build_policy_set(restrictions, stats, action_filter, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PropertyPolicyEntry;
    use std::collections::HashMap;

    /// Build an IRI→Sid resolver from a static map.
    fn stub_resolver(entries: &[(&str, Sid)]) -> impl Fn(&str) -> Option<Sid> {
        let map: HashMap<String, Sid> = entries
            .iter()
            .map(|(iri, sid)| ((*iri).to_string(), sid.clone()))
            .collect();
        move |iri| map.get(iri).cloned()
    }

    fn sid(ns: u16, name: &str) -> Sid {
        Sid::new(ns, name)
    }

    fn wire_origin() -> WireOrigin {
        WireOrigin {
            model_ledger_id: "test/model:main".into(),
            graph_iri: "http://example.org/policy".into(),
            resolved_t: 42,
            commit_id: None,
        }
    }

    #[test]
    fn empty_wire_produces_empty_policy_set() {
        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![],
        };
        let set = build_policy_set_from_wire(&wire, stub_resolver(&[]), None, PolicyAction::View)
            .expect("translate empty wire");
        assert!(set.restrictions.is_empty());
        assert!(set.by_property.is_empty());
        assert!(set.by_subject.is_empty());
        assert!(set.defaults.is_empty());
    }

    #[test]
    fn on_property_restriction_indexed_under_translated_sid() {
        let name_iri = "http://example.org/name";
        let name_sid = sid(100, "name");

        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "http://example.org/rules/allow-name".into(),
                policy_types: vec!["https://ns.flur.ee/db#AccessPolicy".into()],
                target_mode: TargetMode::OnProperty,
                targets: vec![name_iri.into()],
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Allow,
                required: false,
                message: None,
                for_subjects: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };

        let set = build_policy_set_from_wire(
            &wire,
            stub_resolver(&[(name_iri, name_sid.clone())]),
            None,
            PolicyAction::View,
        )
        .expect("translate property-target wire");

        assert_eq!(set.restrictions.len(), 1);
        let entries = set
            .by_property
            .get(&name_sid)
            .expect("name should be indexed");
        assert_eq!(entries.len(), 1);
        let PropertyPolicyEntry { idx, .. } = entries[0];
        assert_eq!(
            set.restrictions[idx].id,
            "http://example.org/rules/allow-name"
        );
    }

    #[test]
    fn unresolved_target_iri_is_dropped_from_set_but_restriction_preserved() {
        // Two targets: one resolvable, one not. The restriction must
        // still appear in the result so its presence is observable;
        // only the unresolvable IRI is dropped from the index.
        let name_iri = "http://example.org/name";
        let unknown_iri = "http://example.org/never-seen";
        let name_sid = sid(100, "name");

        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "http://example.org/rules/partial".into(),
                policy_types: vec!["https://ns.flur.ee/db#AccessPolicy".into()],
                target_mode: TargetMode::OnProperty,
                targets: vec![name_iri.into(), unknown_iri.into()],
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Deny,
                required: false,
                message: None,
                for_subjects: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };

        let set = build_policy_set_from_wire(
            &wire,
            stub_resolver(&[(name_iri, name_sid.clone())]),
            None,
            PolicyAction::View,
        )
        .expect("translate partial-resolution wire");

        assert_eq!(set.restrictions.len(), 1, "restriction must be preserved");
        let restriction = &set.restrictions[0];
        assert_eq!(restriction.targets.len(), 1);
        assert!(restriction.targets.contains(&name_sid));
        assert!(
            set.by_property.contains_key(&name_sid),
            "resolvable target must be indexed"
        );
    }

    #[test]
    fn behavior_matches_direct_local_construction() {
        // Build the same policy two ways: (a) directly as a
        // PolicyRestriction in the local Sid-form (the same-ledger
        // materializer's output shape), and (b) through the wire
        // form using equivalent IRIs and the same Sid bindings.
        // Then exercise both PolicySets via the public
        // restrictions_for_flake API and assert the decisions match.
        // Asserts behavior, not byte-equality — HashSet iteration
        // order and incidental diagnostic strings are not
        // load-bearing.

        let name_iri = "http://example.org/name";
        let name_sid = sid(100, "name");
        let alice_sid = sid(100, "alice");

        // (a) Direct local construction.
        let local_restriction = PolicyRestriction {
            id: "http://example.org/rules/r1".into(),
            target_mode: TargetMode::OnProperty,
            targets: [name_sid.clone()].into_iter().collect(),
            action: PolicyAction::View,
            verbs: None,
            value: PolicyValue::Allow,
            required: false,
            message: None,
            for_subjects: None,
            class_policy: false,
            for_classes: HashSet::new(),
            class_check_needed: false,
        };
        let local_set = build_policy_set(vec![local_restriction], None, PolicyAction::View, None);

        // (b) Wire form translated against the same Sid bindings.
        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "http://example.org/rules/r1".into(),
                policy_types: vec!["https://ns.flur.ee/db#AccessPolicy".into()],
                target_mode: TargetMode::OnProperty,
                targets: vec![name_iri.into()],
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Allow,
                required: false,
                message: None,
                for_subjects: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };
        let wire_set = build_policy_set_from_wire(
            &wire,
            stub_resolver(&[(name_iri, name_sid.clone())]),
            None,
            PolicyAction::View,
        )
        .expect("wire translate");

        // Both must produce the same lookup result for a representative
        // flake (alice's name) and the same empty result for an
        // unrelated property.
        let unrelated = sid(100, "age");

        let local_hits = local_set.restrictions_for_flake(&alice_sid, &name_sid, &[]);
        let wire_hits = wire_set.restrictions_for_flake(&alice_sid, &name_sid, &[]);
        assert_eq!(local_hits.len(), wire_hits.len());
        assert_eq!(local_hits[0].id, wire_hits[0].id);
        assert!(matches!(local_hits[0].value, PolicyValue::Allow));
        assert!(matches!(wire_hits[0].value, PolicyValue::Allow));

        let local_miss = local_set.restrictions_for_flake(&alice_sid, &unrelated, &[]);
        let wire_miss = wire_set.restrictions_for_flake(&alice_sid, &unrelated, &[]);
        assert_eq!(local_miss.len(), 0);
        assert_eq!(wire_miss.len(), 0);
    }

    #[test]
    fn policy_class_filter_keeps_matching_restrictions_and_drops_others() {
        // Two restrictions: one typed as f:AccessPolicy, one as
        // ex:OrgPolicy. Filtering on {ex:OrgPolicy} must keep only
        // the second; filtering on {f:AccessPolicy, ex:OrgPolicy}
        // must keep both; filtering on {ex:Unrelated} must keep
        // neither.
        let access_iri = "https://ns.flur.ee/db#AccessPolicy";
        let org_iri = "http://example.org/ns/OrgPolicy";
        let unrelated_iri = "http://example.org/ns/Unrelated";

        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![
                WireRestriction {
                    id: "ex:r-access".into(),
                    policy_types: vec![access_iri.into()],
                    target_mode: TargetMode::Default,
                    targets: vec![],
                    action: PolicyAction::View,
                    verbs: None,
                    value: WirePolicyValue::Allow,
                    required: false,
                    message: None,
                    for_subjects: None,
                    class_policy: false,
                    for_classes: vec![],
                },
                WireRestriction {
                    id: "ex:r-org".into(),
                    policy_types: vec![org_iri.into()],
                    target_mode: TargetMode::Default,
                    targets: vec![],
                    action: PolicyAction::View,
                    verbs: None,
                    value: WirePolicyValue::Allow,
                    required: false,
                    message: None,
                    for_subjects: None,
                    class_policy: false,
                    for_classes: vec![],
                },
            ],
        };

        // Only ex:OrgPolicy → drop the access-typed rule.
        let org_only: HashSet<String> = [org_iri.to_string()].into_iter().collect();
        let kept = wire_to_restrictions(&wire, stub_resolver(&[]), Some(&org_only))
            .expect("filter to org only");
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, "ex:r-org");

        // Both classes → keep both.
        let both: HashSet<String> = [access_iri.to_string(), org_iri.to_string()]
            .into_iter()
            .collect();
        let kept =
            wire_to_restrictions(&wire, stub_resolver(&[]), Some(&both)).expect("filter to both");
        assert_eq!(kept.len(), 2);

        // Unrelated class → drop everything.
        let unrelated: HashSet<String> = [unrelated_iri.to_string()].into_iter().collect();
        let kept = wire_to_restrictions(&wire, stub_resolver(&[]), Some(&unrelated))
            .expect("filter to unrelated");
        assert!(kept.is_empty());

        // None filter → keep everything.
        let kept = wire_to_restrictions(&wire, stub_resolver(&[]), None).expect("no filter");
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn policy_class_filter_drops_untyped_restrictions() {
        // A restriction with empty policy_types can never satisfy a
        // class filter — even one with a permissive class set —
        // because there's no rdf:type to match. Such restrictions
        // are dropped when any filter is supplied.
        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "ex:untyped".into(),
                policy_types: vec![],
                target_mode: TargetMode::Default,
                targets: vec![],
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Allow,
                required: false,
                message: None,
                for_subjects: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };

        let filter: HashSet<String> = ["https://ns.flur.ee/db#AccessPolicy".to_string()]
            .into_iter()
            .collect();
        let kept = wire_to_restrictions(&wire, stub_resolver(&[]), Some(&filter))
            .expect("filter with untyped");
        assert!(kept.is_empty(), "untyped restriction must be dropped");
    }

    /// A property rule narrowed to subjects the data ledger has never seen
    /// matches no subject, rather than losing the narrowing.
    #[test]
    fn unresolvable_for_subjects_match_no_subject() {
        let (name, alice) = (sid(100, "name"), sid(100, "alice"));
        let wire = |subject: &str| PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "http://example.org/rules/alice-name".into(),
                policy_types: vec![],
                target_mode: TargetMode::OnProperty,
                targets: vec!["ex:name".into()],
                for_subjects: Some(vec![subject.into()]),
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Allow,
                required: false,
                message: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };
        let hits = |subject: &str| {
            let terms = [("ex:name", name.clone()), ("ex:alice", alice.clone())];
            build_policy_set_from_wire(
                &wire(subject),
                stub_resolver(&terms),
                None,
                PolicyAction::View,
            )
            .expect("translate")
            .restrictions_for_flake(&alice, &name, &[])
            .len()
        };
        assert_eq!(hits("ex:alice"), 1);
        assert_eq!(hits("ex:elsewhere"), 0);
    }

    #[test]
    fn query_value_passes_through_verbatim() {
        // Query JSON is term-neutral by construction (the query engine
        // re-interns IRIs at execution time), so translation must not
        // touch it.
        let json_payload = r#"{"@id": "ex:Bob"}"#;
        let wire = PolicyArtifactWire {
            origin: wire_origin(),
            restrictions: vec![WireRestriction {
                id: "http://example.org/rules/cond".into(),
                policy_types: vec!["https://ns.flur.ee/db#AccessPolicy".into()],
                target_mode: TargetMode::Default,
                targets: vec![],
                action: PolicyAction::View,
                verbs: None,
                value: WirePolicyValue::Query {
                    source: json_payload.into(),
                    language: PolicyQueryLanguage::JsonLd,
                    state: ConditionState::Pre,
                },
                required: false,
                message: None,
                for_subjects: None,
                class_policy: false,
                for_classes: vec![],
            }],
        };
        let set = build_policy_set_from_wire(&wire, stub_resolver(&[]), None, PolicyAction::View)
            .expect("translate query-value wire");

        assert_eq!(set.restrictions.len(), 1);
        match &set.restrictions[0].value {
            PolicyValue::Query(q) => {
                assert_eq!(q.source, json_payload);
                assert_eq!(q.language, PolicyQueryLanguage::JsonLd);
            }
            other => panic!("expected Query, got {other:?}"),
        }
    }
}
