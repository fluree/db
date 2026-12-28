//! Write-verb policy enforcement tests (`f:create` / `f:update` / `f:delete`).
//!
//! Verbs classify each subject's lifecycle within the transaction —
//! (exists pre, exists post): create (no, yes), update (yes, yes),
//! delete (yes, no) — and every staged flake inherits its subject's verb.
//! Class targeting for verb policies uses pre∪post classes, and `rdf:type`
//! flakes match by the class they assert or retract (minting C = operation
//! on C). Bare `f:modify` keeps legacy pre-state class semantics.

use crate::support;
use crate::support::{assert_index_defaults, genesis_ledger};
use fluree_db_api::policy_builder;
use fluree_db_api::{
    CommitOpts, FlureeBuilder, GovernanceOptions, IndexConfig, LedgerState,
    TrackedTransactionInput, TxnOpts, TxnType,
};
use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;

fn index_config() -> IndexConfig {
    IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    }
}

/// Inline view-allow-everything policy so WHERE clauses read normally under
/// default-deny; write behavior is then governed entirely by the verb
/// policies under test.
fn view_all() -> JsonValue {
    json!({
        "@id": "ex:viewAll",
        "f:action": "f:view",
        "f:allow": true
    })
}

/// Seed a Lead (with two properties) and a Person.
async fn seed(fluree: &support::MemoryFluree, ledger_id: &str) -> LedgerState {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let txn = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@graph": [
            {"@id": "ex:lead1", "@type": "ex:Lead", "ex:name": "First", "ex:stage": "new"},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:nickname": "Bob"}
        ]
    });
    fluree.insert(ledger0, &txn).await.expect("seed").ledger
}

async fn policy_ctx(ledger: &LedgerState, policies: JsonValue) -> fluree_db_policy::PolicyContext {
    let qc_opts = GovernanceOptions {
        policy: Some(policies),
        default_allow: Some(false),
        ..Default::default()
    };
    policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context")
}

async fn try_txn(
    fluree: &support::MemoryFluree,
    ledger: LedgerState,
    txn_type: TxnType,
    txn: &JsonValue,
    ctx: &fluree_db_policy::PolicyContext,
) -> std::result::Result<LedgerState, String> {
    let input = TrackedTransactionInput::new(txn_type, txn, TxnOpts::default(), ctx);
    fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_config())
        .await
        .map(|(tx_result, _tally)| tx_result.ledger)
        .map_err(|e| format!("{e:?}"))
}

/// "May create new Leads": a create-scoped class allow permits inserting a
/// brand-new subject typed as the class, including never-before-seen
/// properties — inexpressible before write verbs (class targeting resolved
/// pre-state, where a new subject has no class).
#[tokio::test]
async fn create_allows_new_instance_of_class() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_create_allow").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:leadCreators",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:create",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead2",
        "@type": "ex:Lead",
        "ex:name": "Second",
        "ex:brandNewField": 7
    });
    let result = try_txn(&fluree, ledger, TxnType::Insert, &insert, &ctx).await;
    assert!(
        result.is_ok(),
        "create-scoped class allow must permit a new instance: {result:?}"
    );
}

/// The create grant is class-exact: `rdf:type` flakes match by the class
/// they mint, so an allow scoped to Lead can never mint another class —
/// alone or smuggled alongside a legitimate Lead typing.
#[tokio::test]
async fn create_denies_minting_other_class() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_create_mint").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:leadCreators",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:create",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    let other_class = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:c1",
        "@type": "ex:Contract",
        "ex:name": "Sneaky"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &other_class, &ctx).await;
    assert!(result.is_err(), "minting ex:Contract must be denied");

    // Multi-typing a legitimate Lead with a second class must also fail:
    // the rdf:type ex:Contract flake matches no create grant even though
    // the subject IS a (post-state) Lead.
    let smuggled = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead3",
        "@type": ["ex:Lead", "ex:Contract"],
        "ex:name": "Smuggler"
    });
    let result = try_txn(&fluree, ledger, TxnType::Insert, &smuggled, &ctx).await;
    assert!(
        result.is_err(),
        "smuggling a second class alongside a permitted one must be denied"
    );
}

/// A create-only grant covers creation, not modification of existing
/// instances.
#[tokio::test]
async fn create_does_not_allow_update() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_create_not_update").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:leadCreators",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:create",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    let edit = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead1",
        "ex:name": "Renamed"
    });
    let result = try_txn(&fluree, ledger, TxnType::Insert, &edit, &ctx).await;
    assert!(
        result.is_err(),
        "create-only grant must not permit modifying an existing instance"
    );
}

/// Update covers value changes (retract old + assert new) and partial
/// retraction of a persisting subject — but neither creation nor entity
/// removal.
#[tokio::test]
async fn update_scopes_to_existing_persisting_subjects() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_update").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:leadEditors",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:update",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    // Value change: retract old + assert new, both classify as update.
    let change = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "qualified"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &change, &ctx).await;
    assert!(result.is_ok(), "value change must be update: {result:?}");
    let ledger = result.unwrap();
    // The policy context pins pre-txn state for its own lookups but is
    // rebuilt per request in production; rebuild it on the advanced head.
    let ctx = policy_ctx(
        &ledger,
        json!([
            view_all(),
            {
                "@id": "ex:leadEditors",
                "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
                "f:action": "f:update",
                "f:allow": true
            }
        ]),
    )
    .await;

    // Partial retraction: clear one property, subject persists.
    let clear = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:name": "?n"},
        "delete": {"@id": "ex:lead1", "ex:name": "?n"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &clear, &ctx).await;
    assert!(
        result.is_ok(),
        "partial retraction must be update: {result:?}"
    );

    // Creation is not update.
    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead9",
        "@type": "ex:Lead",
        "ex:name": "New"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &insert, &ctx).await;
    assert!(
        result.is_err(),
        "update-only grant must not permit creation"
    );

    // Entity removal is not update: retracting ALL of the subject's flakes
    // classifies as delete.
    let remove = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "?p": "?o"},
        "delete": {"@id": "ex:lead1", "?p": "?o"}
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &remove, &ctx).await;
    assert!(
        result.is_err(),
        "update-only grant must not permit entity removal"
    );
}

/// Delete covers entity removal only — not value edits, not partial
/// retraction.
#[tokio::test]
async fn delete_allows_entity_removal_only() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_delete").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:leadReapers",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:delete",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    // Value change is update, not delete.
    let change = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "qualified"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &change, &ctx).await;
    assert!(
        result.is_err(),
        "delete-only grant must not permit value changes"
    );

    // Full removal of the entity is delete.
    let remove = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "?p": "?o"},
        "delete": {"@id": "ex:lead1", "?p": "?o"}
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &remove, &ctx).await;
    assert!(
        result.is_ok(),
        "delete grant must permit entity removal: {result:?}"
    );
}

/// The audit-log pattern, verb form: deny update+delete, allow create.
/// New events insert; edits, un-typing, and removal are all denied —
/// including the un-typing escape (retracting `rdf:type` while keeping the
/// entity), which matches by the class being retracted.
#[tokio::test]
async fn immutable_audit_events_with_verbs() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "verbs_audit").await;
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt1",
        "@type": "ex:AuditEvent",
        "ex:detail": "created account"
    });
    let ledger = fluree.insert(ledger0, &seed).await.expect("seed").ledger;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:auditImmutable",
            "f:onClass": [{"@id": "http://example.org/ns/AuditEvent"}],
            "f:action": [{"@id": "f:update"}, {"@id": "f:delete"}],
            "f:allow": false,
            "f:exMessage": "Audit events are immutable."
        },
        {
            "@id": "ex:auditAppend",
            "f:onClass": [{"@id": "http://example.org/ns/AuditEvent"}],
            "f:action": "f:create",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    // New events insert freely.
    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt2",
        "@type": "ex:AuditEvent",
        "ex:detail": "login"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &insert, &ctx).await;
    assert!(result.is_ok(), "new audit events must insert: {result:?}");

    // Edits are denied.
    let edit = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt1",
        "ex:detail": "tampered"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &edit, &ctx).await;
    assert!(result.is_err(), "audit events must not be editable");

    // The un-typing escape is closed: retracting rdf:type while the entity
    // persists is an update ON ex:AuditEvent (object-class matching).
    let untype = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:evt1", "@type": "?t"},
        "delete": {"@id": "ex:evt1", "@type": "?t"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &untype, &ctx).await;
    assert!(result.is_err(), "un-typing an audit event must be denied");

    // Entity removal is denied.
    let remove = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:evt1", "?p": "?o"},
        "delete": {"@id": "ex:evt1", "?p": "?o"}
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &remove, &ctx).await;
    assert!(result.is_err(), "audit events must not be removable");
}

/// Bare `f:modify` keeps its legacy pre-state class semantics: a
/// class-targeted deny does not catch creation of new instances (the
/// documented immutable-records pattern relies on this to keep new inserts
/// flowing under default-allow).
#[tokio::test]
async fn legacy_modify_class_semantics_preserved() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "verbs_legacy_modify").await;
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt1",
        "@type": "ex:AuditEvent",
        "ex:detail": "created account"
    });
    let ledger = fluree.insert(ledger0, &seed).await.expect("seed").ledger;

    let policies = json!([{
        "@id": "ex:auditImmutableLegacy",
        "f:required": true,
        "f:onClass": [{"@id": "http://example.org/ns/AuditEvent"}],
        "f:action": "f:modify",
        "f:allow": false
    }]);
    let qc_opts = GovernanceOptions {
        policy: Some(policies),
        default_allow: Some(true),
        ..Default::default()
    };
    let ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // Legacy semantics: a NEW AuditEvent has no pre-state class, so the
    // class-targeted deny does not match and default-allow admits it.
    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt2",
        "@type": "ex:AuditEvent",
        "ex:detail": "login"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &insert, &ctx).await;
    assert!(
        result.is_ok(),
        "legacy f:modify deny must not catch creates: {result:?}"
    );

    // Existing instances stay protected.
    let edit = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:evt1",
        "ex:detail": "tampered"
    });
    let result = try_txn(&fluree, ledger, TxnType::Insert, &edit, &ctx).await;
    assert!(result.is_err(), "legacy f:modify deny must catch edits");
}

/// Stored verb policies (loaded via `policy-class`) parse identically to
/// inline ones: the loader recognizes f:create/f:update/f:delete action
/// IRIs and applies exact lifecycle semantics.
#[tokio::test]
async fn stored_verb_policy_via_policy_class() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_stored").await;

    let stored = json!({
        "@context": {"ex": "http://example.org/ns/", "f": "https://ns.flur.ee/db#"},
        "@graph": [
            {
                "@id": "ex:leadCreators",
                "@type": ["f:AccessPolicy", "ex:AppPolicy"],
                "f:onClass": [{"@id": "ex:Lead"}],
                "f:action": {"@id": "f:create"},
                "f:allow": true
            },
            {
                "@id": "ex:viewAllStored",
                "@type": ["f:AccessPolicy", "ex:AppPolicy"],
                "f:action": {"@id": "f:view"},
                "f:allow": true
            }
        ]
    });
    let ledger = fluree
        .insert(ledger, &stored)
        .await
        .expect("store policies")
        .ledger;

    let qc_opts = GovernanceOptions {
        policy_class: Some(vec!["http://example.org/ns/AppPolicy".to_string()]),
        default_allow: Some(false),
        ..Default::default()
    };
    let ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead5",
        "@type": "ex:Lead",
        "ex:name": "Stored"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &insert, &ctx).await;
    assert!(
        result.is_ok(),
        "stored create grant must permit a new Lead: {result:?}"
    );

    let edit = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead1",
        "ex:name": "Renamed"
    });
    let result = try_txn(&fluree, ledger, TxnType::Insert, &edit, &ctx).await;
    assert!(
        result.is_err(),
        "stored create grant must not permit editing an existing Lead"
    );
}

/// `?$value` / `?$op` condition bindings: a required value gate on a
/// property constrains what may be ASSERTED while exempting retractions —
/// a value change retracts the old value, whose `?$value` would otherwise
/// fail the constraint.
#[tokio::test]
async fn value_op_gate_constrains_asserted_values_sparql() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_value_gate").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:stageGate",
            "f:required": true,
            "f:onProperty": [{"@id": "http://example.org/ns/stage"}],
            "f:action": "f:modify",
            "f:exMessage": "stage may only be set to 'qualified'",
            "f:query": {
                "@type": "f:sparql",
                "@value": "ASK { FILTER($op = \"retract\" || $value = \"qualified\") }"
            }
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    let good = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "qualified"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &good, &ctx).await;
    assert!(
        result.is_ok(),
        "setting stage to the allowed value must pass: {result:?}"
    );

    let bad = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "junk"}
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &bad, &ctx).await;
    assert!(
        result.is_err(),
        "setting stage to a disallowed value must be denied"
    );
}

/// The same value gate in the JSON-LD `ask` form: `?$value` / `?$op` bind
/// in every condition language.
#[tokio::test]
async fn value_op_gate_constrains_asserted_values_jsonld() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_value_gate_jsonld").await;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:stageGate",
            "f:required": true,
            "f:onProperty": [{"@id": "http://example.org/ns/stage"}],
            "f:action": "f:modify",
            "f:query": serde_json::to_string(&json!({
                "ask": [["filter", "(or (= ?$op \"retract\") (= ?$value \"qualified\"))"]]
            }))
            .unwrap()
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    let good = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "qualified"}
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Update, &good, &ctx).await;
    assert!(result.is_ok(), "allowed value must pass: {result:?}");

    let bad = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "ex:lead1", "ex:stage": "?s"},
        "delete": {"@id": "ex:lead1", "ex:stage": "?s"},
        "insert": {"@id": "ex:lead1", "ex:stage": "junk"}
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &bad, &ctx).await;
    assert!(result.is_err(), "disallowed value must be denied");
}

/// `f:queryState f:postState`: "may create Leads owned by self" — the
/// condition must see the ex:owner property being asserted in the same
/// transaction, which pre-state (the default) cannot.
#[tokio::test]
async fn post_state_condition_sees_staged_flakes() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_post_state").await;

    let create_own = |query_state: Option<&str>| {
        let mut policy = json!({
            "@id": "ex:leadCreatorsOwnOnly",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:create",
            "f:query": {
                "@type": "f:sparql",
                "@value": "ASK { $this <http://example.org/ns/owner> $identity }"
            }
        });
        if let Some(state) = query_state {
            policy["f:queryState"] = json!({"@id": state});
        }
        json!([view_all(), policy])
    };

    let opts_for = |policies: serde_json::Value| GovernanceOptions {
        policy: Some(policies),
        policy_values: Some(HashMap::from([(
            "?$identity".to_string(),
            json!({"@id": "http://example.org/ns/apiUser"}),
        )])),
        default_allow: Some(false),
        ..Default::default()
    };

    // The identity must resolve to a subject for $identity to bind.
    let seed_identity = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:apiUser",
        "ex:kind": "service"
    });
    let ledger = fluree
        .insert(ledger, &seed_identity)
        .await
        .expect("seed identity")
        .ledger;

    let owned = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead7",
        "@type": "ex:Lead",
        "ex:name": "Mine",
        "ex:owner": {"@id": "ex:apiUser"}
    });

    // Post-state condition sees the staged ex:owner assert → allowed.
    let post_opts = opts_for(create_own(Some("f:postState")));
    let ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &post_opts,
        &[0],
    )
    .await
    .expect("build policy context");
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &owned, &ctx).await;
    assert!(
        result.is_ok(),
        "post-state create-with-owner condition must pass: {result:?}"
    );

    // Without an owner the condition never holds.
    let unowned = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead8",
        "@type": "ex:Lead",
        "ex:name": "Nobody's"
    });
    let result = try_txn(&fluree, ledger.clone(), TxnType::Insert, &unowned, &ctx).await;
    assert!(result.is_err(), "ownerless create must be denied");

    // Control: the same policy WITHOUT f:queryState evaluates against
    // pre-state, where the new Lead's owner does not exist yet → denied.
    // This pins that the selector is what switches the state.
    let pre_opts = opts_for(create_own(None));
    let pre_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &pre_opts,
        &[0],
    )
    .await
    .expect("build policy context");
    let result = try_txn(&fluree, ledger, TxnType::Insert, &owned, &pre_ctx).await;
    assert!(
        result.is_err(),
        "pre-state (default) condition must not see staged flakes"
    );
}

/// End-to-end contract for `fluree model access enable --profile write`:
/// the scaffolder's exact output — a policy class + a thin view policy +
/// one create/update/delete policy on the class, STORED in the ledger and
/// selected via `policy-class` with a bind-only identity — grants full
/// instance ownership of the class and nothing else. No property
/// allow-list, no rdf:type entry: verb semantics alone make it exact.
#[tokio::test]
async fn scaffolder_write_profile_grants_class_ownership_only() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed(&fluree, "verbs_scaffolder_write").await;

    // Byte-for-byte the shape `fluree model access enable` emits, hand-copied
    // because importing the CLI compiler here would invert the crate
    // dependency. SYNC with fluree-db-cli
    // access::tests::write_profile_emits_class_view_and_verb_policy — if
    // `access::compile()` changes, update both.
    let class = "http://example.org/ns/Lead/access/write";
    let stored = json!({
        "@context": {"f": "https://ns.flur.ee/db#"},
        "@graph": [
            {
                "@id": class,
                "@type": "http://www.w3.org/2000/01/rdf-schema#Class",
                "http://www.w3.org/2000/01/rdf-schema#label": "write access: http://example.org/ns/Lead"
            },
            {
                "@id": format!("{class}/view"),
                "@type": ["f:AccessPolicy", class],
                "f:action": {"@id": "f:view"},
                "f:onClass": {"@id": "http://example.org/ns/Lead"},
                "f:allow": true
            },
            {
                "@id": format!("{class}/write"),
                "@type": ["f:AccessPolicy", class],
                "f:action": [
                    {"@id": "f:create"},
                    {"@id": "f:update"},
                    {"@id": "f:delete"}
                ],
                "f:onClass": {"@id": "http://example.org/ns/Lead"},
                "f:allow": true
            }
        ]
    });
    let ledger = fluree
        .insert(ledger, &stored)
        .await
        .expect("store scaffolder policies")
        .ledger;

    // Production selection shape: bind-only identity + policy-class.
    let qc_opts = GovernanceOptions {
        identity: Some("app-user@example.com".to_string()),
        policy_class: Some(vec![class.to_string()]),
        default_allow: Some(false),
        ..Default::default()
    };
    let ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // 1. Creating a new Lead (with a never-seen property) is allowed.
    let create_lead = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead9",
        "@type": "ex:Lead",
        "ex:name": "Scaffolded",
        "ex:score": 42
    });
    let ledger = try_txn(&fluree, ledger, TxnType::Insert, &create_lead, &ctx)
        .await
        .expect("write profile must allow creating a Lead");

    // 2. Updating an existing Lead is allowed.
    let update_lead = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where": [{"@id": "ex:lead1", "ex:stage": "?s"}],
        "delete": [{"@id": "ex:lead1", "ex:stage": "?s"}],
        "insert": [{"@id": "ex:lead1", "ex:stage": "qualified"}]
    });
    let ledger = try_txn(&fluree, ledger, TxnType::Update, &update_lead, &ctx)
        .await
        .expect("write profile must allow updating a Lead");

    // 3. Minting a different class is denied (class-mint constraint).
    let create_person = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:mallory",
        "@type": "ex:Person",
        "ex:nickname": "Mallory"
    });
    let denied = try_txn(
        &fluree,
        ledger.clone(),
        TxnType::Insert,
        &create_person,
        &ctx,
    )
    .await;
    assert!(
        denied.is_err(),
        "Lead write profile must NOT mint a Person: {denied:?}"
    );

    // 4. Updating an instance of another class is denied.
    let update_person = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where": [{"@id": "ex:bob", "ex:nickname": "?n"}],
        "delete": [{"@id": "ex:bob", "ex:nickname": "?n"}],
        "insert": [{"@id": "ex:bob", "ex:nickname": "Robert"}]
    });
    // The profile cannot see a Person, so the WHERE matches nothing: the
    // update is a no-op that writes nothing and does not advance the ledger.
    let before_t = ledger.t();
    let after = try_txn(&fluree, ledger, TxnType::Update, &update_person, &ctx)
        .await
        .expect("a view-filtered no-match update is a no-op, not an error");
    assert_eq!(
        after.t(),
        before_t,
        "Lead write profile must NOT edit a Person"
    );
}

/// Removing a reifier outright is a delete although its derived
/// `rdf:reifies` link outlives the transaction: no transaction writes a link,
/// so it must not count toward the subject persisting.
#[tokio::test]
async fn removing_a_reifier_is_a_delete_despite_its_link() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "verbs_delete_reifier").await;
    let ledger = fluree
        .insert(
            ledger0,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:Person",
                "ex:knows": {
                    "@id": "ex:bob",
                    "@annotation": {
                        "@id": "ex:claim1",
                        "@type": "ex:Claim",
                        "ex:source": {"@id": "ex:hr"}
                    }
                }
            }),
        )
        .await
        .expect("seed")
        .ledger;

    let policies = json!([
        view_all(),
        {
            "@id": "ex:personEditors",
            "f:onClass": [{"@id": "http://example.org/ns/Person"}],
            "f:action": "f:update",
            "f:allow": true
        },
        {
            "@id": "ex:claimReapers",
            "f:onClass": [{"@id": "http://example.org/ns/Claim"}],
            "f:action": "f:delete",
            "f:allow": true
        }
    ]);
    let ctx = policy_ctx(&ledger, policies).await;

    // The base edge's retract cascades the attachment; the body goes
    // explicitly.
    let remove = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where": {"@id": "ex:claim1", "?p": "?o"},
        "delete": [
            {"@id": "ex:claim1", "?p": "?o"},
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}}
        ]
    });
    let result = try_txn(&fluree, ledger, TxnType::Update, &remove, &ctx).await;
    assert!(
        result.is_ok(),
        "a delete grant must permit removing the reifier: {result:?}"
    );
}

/// Seed the owner-only fixture, store `policies` under it, and build the
/// writer's policy context: `ex:writerIdentity` (bind-only) selecting
/// `ex:CorpPolicy` under `default-allow: true`. The writer's identity record
/// is their own profile, owned by their user `ex:u1`; `ex:mine` is theirs and
/// `ex:theirs` belongs to `ex:u2`.
async fn owner_only_fixture(
    fluree: &support::MemoryFluree,
    ledger_id: &str,
    policies: JsonValue,
) -> (LedgerState, fluree_db_policy::PolicyContext) {
    let context = json!({"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"});
    let seed = json!({"@context": context, "@graph": [
        {"@id": "ex:writerIdentity", "ex:user": {"@id": "ex:u1"}, "ex:owner": {"@id": "ex:u1"}},
        {"@id": "ex:mine", "ex:owner": {"@id": "ex:u1"}, "ex:title": "mine"},
        {"@id": "ex:theirs", "ex:owner": {"@id": "ex:u2"}, "ex:title": "theirs"}
    ]});
    let ledger = genesis_ledger(fluree, ledger_id).await;
    let ledger = fluree.insert(ledger, &seed).await.expect("seed").ledger;
    let stored = json!({"@context": context, "@graph": policies});
    let ledger = fluree
        .insert(ledger, &stored)
        .await
        .expect("store policies")
        .ledger;
    let opts = GovernanceOptions {
        identity: Some("http://example.org/writerIdentity".to_string()),
        policy_class: Some(vec!["http://example.org/CorpPolicy".to_string()]),
        default_allow: Some(true),
        ..Default::default()
    };
    let ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &opts,
        &[0],
    )
    .await
    .expect("build policy context");
    (ledger, ctx)
}

/// Replace `subject`'s `property` value with `value`.
fn owner_only_replace(subject: &str, property: &str, value: JsonValue) -> JsonValue {
    json!({
        "@context": {"ex": "http://example.org/"},
        "where": {"@id": subject, property: "?old"},
        "delete": {"@id": subject, property: "?old"},
        "insert": {"@id": subject, property: value}
    })
}

/// Create `ex:<id>` with `owner` (if any) and a title, plus `extra` nodes.
fn owner_only_create(id: &str, owner: Option<&str>, extra: &[JsonValue]) -> JsonValue {
    let mut node = json!({"@id": format!("ex:{id}"), "ex:title": "new"});
    if let Some(owner) = owner {
        node["ex:owner"] = json!({"@id": owner});
    }
    let mut graph = vec![node];
    graph.extend_from_slice(extra);
    json!({"@context": {"ex": "http://example.org/"}, "@graph": graph})
}

/// The "Owner-only edits" policies from
/// `docs/security/policy-in-transactions.md`, stored exactly as the page
/// gives them. Edits and deletes check the record's owner before the write,
/// so a writer edits and removes their own records but cannot edit or take
/// over another's. Creates check the owner after the write, so a create that
/// names the writer's user as owner commits and one naming another user, or
/// no owner, does not. The identity's `ex:user` link is write-protected, even
/// on a profile the writer owns, so the writer cannot re-point it in the same
/// transaction to create records in another user's name.
#[tokio::test]
async fn owner_only_edits_doc_example() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let policies = support::doc_json_after(
        include_str!("../../../docs/security/policy-in-transactions.md"),
        "### Owner-only edits",
    );
    let (ledger, ctx) = owner_only_fixture(&fluree, "verbs_owner_only_doc", policies.clone()).await;

    const OWNER_ONLY: &str = "Only the owner may change or remove a record.";
    const CREATOR_OWNS: &str = "New records must name their creator as owner.";
    const LINK_LOCKED: &str = "Identity links are managed by administrators.";
    let forge_link = owner_only_create(
        "new4",
        Some("ex:u2"),
        &[json!({"@id": "ex:writerIdentity", "ex:user": {"@id": "ex:u2"}})],
    );
    // (case, transaction type, transaction, None = commits, Some(message) =
    // denied with that message)
    let cases: Vec<(&str, TxnType, JsonValue, Option<&str>)> = vec![
        (
            "edit own record",
            TxnType::Update,
            owner_only_replace("ex:mine", "ex:title", json!("mine v2")),
            None,
        ),
        (
            "edit own profile",
            TxnType::Insert,
            json!({"@context": {"ex": "http://example.org/"},
                   "@id": "ex:writerIdentity", "ex:title": "me"}),
            None,
        ),
        (
            "delete own record",
            TxnType::Update,
            json!({"@context": {"ex": "http://example.org/"},
                   "where": {"@id": "ex:mine", "?p": "?o"},
                   "delete": {"@id": "ex:mine", "?p": "?o"}}),
            None,
        ),
        (
            "create own record",
            TxnType::Insert,
            owner_only_create("new1", Some("ex:u1"), &[]),
            None,
        ),
        (
            "edit another's record",
            TxnType::Update,
            owner_only_replace("ex:theirs", "ex:title", json!("defaced")),
            Some(OWNER_ONLY),
        ),
        (
            "take over another's record",
            TxnType::Update,
            owner_only_replace("ex:theirs", "ex:owner", json!({"@id": "ex:u1"})),
            Some(OWNER_ONLY),
        ),
        (
            "create a record owned by another user",
            TxnType::Insert,
            owner_only_create("new2", Some("ex:u2"), &[]),
            Some(CREATOR_OWNS),
        ),
        (
            "create a record with no owner",
            TxnType::Insert,
            owner_only_create("new3", None, &[]),
            Some(CREATOR_OWNS),
        ),
        (
            "re-point the identity link and create in its name",
            TxnType::Insert,
            forge_link.clone(),
            Some(LINK_LOCKED),
        ),
    ];
    // Cases run in order; an allowed one commits and the next starts from it.
    let mut ledger = ledger;
    for (case, txn_type, txn, denied_with) in cases {
        let result = try_txn(&fluree, ledger.clone(), txn_type, &txn, &ctx).await;
        match (denied_with, &result) {
            (None, Ok(next)) => ledger = next.clone(),
            (Some(message), Err(e)) => {
                assert!(
                    e.contains(message),
                    "{case}: denied, but not by {message:?}: {e}"
                );
            }
            _ => panic!("{case}: expected denied_with {denied_with:?}, got {result:?}"),
        }
    }

    // Without the lock, the post-state create condition accepts a link the
    // same transaction writes: the forged create commits.
    let unlocked = JsonValue::Array(
        policies
            .as_array()
            .expect("the documented policies are an array")
            .iter()
            .filter(|p| p["@id"] != "ex:user-link-locked")
            .cloned()
            .collect(),
    );
    assert_eq!(unlocked.as_array().map(Vec::len), Some(2));
    let (ledger, ctx) = owner_only_fixture(&fluree, "verbs_owner_only_unlocked", unlocked).await;
    let result = try_txn(&fluree, ledger, TxnType::Insert, &forge_link, &ctx).await;
    assert!(
        result.is_ok(),
        "without the lock a post-state condition is self-satisfiable: {result:?}"
    );
}

/// The SPARQL post-state create condition from "Conditions on the subject
/// being created" in `docs/security/policy-in-transactions.md`, stored
/// exactly as the page gives it: a create naming the writer's user as owner
/// commits, one naming another user does not. On its own it trusts the
/// identity's `ex:user` link, so a create that re-points the link in the
/// same transaction commits too, as the page warns.
#[tokio::test]
async fn create_condition_doc_example() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let policy = support::doc_json_after(
        include_str!("../../../docs/security/policy-in-transactions.md"),
        "### Conditions on the subject being created",
    );
    assert_eq!(policy["f:queryState"], json!({"@id": "f:postState"}));
    let (ledger, ctx) =
        owner_only_fixture(&fluree, "verbs_create_condition_doc", json!([policy])).await;

    let own = owner_only_create("new1", Some("ex:u1"), &[]);
    let ledger = try_txn(&fluree, ledger, TxnType::Insert, &own, &ctx)
        .await
        .expect("a create naming the writer's user as owner commits");

    let another = owner_only_create("new2", Some("ex:u2"), &[]);
    let denied = try_txn(&fluree, ledger.clone(), TxnType::Insert, &another, &ctx).await;
    assert!(
        denied.is_err(),
        "a create naming another user as owner is denied"
    );

    let forge_link = owner_only_create(
        "new3",
        Some("ex:u2"),
        &[json!({"@id": "ex:writerIdentity", "ex:user": {"@id": "ex:u2"}})],
    );
    let forged = try_txn(&fluree, ledger, TxnType::Insert, &forge_link, &ctx).await;
    assert!(
        forged.is_ok(),
        "an unprotected link satisfies the post-state condition: {forged:?}"
    );
}
