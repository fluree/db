//! Policy transaction (modify) enforcement tests.
//!
//! Scenario reference: `fluree.snapshot.policy.tx-test`
//!
//! Tests modify-policy enforcement including:
//! - f:onProperty modify policies with f:query
//! - View-only policies blocking all modifications
//! - Custom error messages via f:exMessage

use crate::support;
use crate::support::{assert_index_defaults, genesis_ledger};
use fluree_db_api::policy_builder;
use fluree_db_api::{
    CommitOpts, FlureeBuilder, GovernanceOptions, IndexConfig, TrackedTransactionInput, TxnOpts,
    TxnType,
};
use serde_json::json;
use std::collections::HashMap;

/// Helper to seed test data with users.
async fn seed_users(fluree: &support::MemoryFluree, ledger_id: &str) -> fluree_db_api::LedgerState {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;

    let txn = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": "http://example.org/ns/alice",
                "@type": "http://example.org/ns/User",
                "http://schema.org/name": "Alice",
                "http://schema.org/email": "alice@flur.ee",
                "http://schema.org/ssn": "111-11-1111"
            },
            {
                "@id": "http://example.org/ns/john",
                "@type": "http://example.org/ns/User",
                "http://schema.org/name": "John",
                "http://schema.org/email": "john@flur.ee",
                "http://schema.org/ssn": "888-88-8888"
            },
            // Identity subjects linking to users
            {
                "@id": "http://example.org/ns/aliceIdentity",
                "http://example.org/ns/user": {"@id": "http://example.org/ns/alice"}
            },
            {
                "@id": "http://example.org/ns/johnIdentity",
                "http://example.org/ns/user": {"@id": "http://example.org/ns/john"}
            }
        ]
    });

    fluree.insert(ledger0, &txn).await.unwrap().ledger
}

/// Test: User can modify their own email (property policy allows)
///
/// property-policy-tx-enforcement (john-allowed case)
#[tokio::test]
async fn modify_policy_allows_own_property() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_users(&fluree, "modify_policy_allows_own").await;

    // Policy: only identity's own user can modify their email
    let policy = json!([
        {
            "@id": "ex:emailRestriction",
            "f:required": true,
            "f:onProperty": [{"@id": "http://schema.org/email"}],
            "f:action": [{"@id": "f:modify"}],
            "f:exMessage": "Only users can update their own emails.",
            "f:query": serde_json::to_string(&json!({
                "where": {
                    "@id": "?$identity",
                    "http://example.org/ns/user": {"@id": "?$this"}
                }
            })).unwrap()
        },
        {
            "@id": "ex:defaultAllow",
            "f:action": [{"@id": "f:view"}, {"@id": "f:modify"}],
            "f:allow": true
        }
    ]);

    // Build policy context with John as identity
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        policy_values: Some(HashMap::from([(
            "?$identity".to_string(),
            json!({"@id": "http://example.org/ns/johnIdentity"}),
        )])),
        default_allow: Some(false),
        ..Default::default()
    };

    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // John updating his own email - should succeed
    let update_txn = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "where": {
            "@id": "ex:john",
            "schema:email": "?email"
        },
        "delete": {
            "@id": "ex:john",
            "schema:email": "?email"
        },
        "insert": {
            "@id": "ex:john",
            "schema:email": "updated@flur.ee"
        }
    });

    // This should succeed - John is updating his own email
    let input = TrackedTransactionInput::new(
        TxnType::Update,
        &update_txn,
        TxnOpts::default(),
        &policy_ctx,
    );
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;

    assert!(
        result.is_ok(),
        "John should be allowed to update his own email: {:?}",
        result.err()
    );

    // Verify the update happened
    let (tx_result, _tally) = result.unwrap();
    let query = json!({
        "select": "?email",
        "where": {
            "@id": "http://example.org/ns/john",
            "http://schema.org/email": "?email"
        }
    });

    let query_result = support::query_jsonld(&fluree, &tx_result.ledger, &query)
        .await
        .unwrap();
    let rows = query_result.to_jsonld(&tx_result.ledger.snapshot).unwrap();
    let arr = rows.as_array().unwrap();

    assert_eq!(arr.len(), 1, "Should have 1 row, got: {arr:?}");
    assert_eq!(
        arr[0], "updated@flur.ee",
        "Email should be updated, got: {arr:?}"
    );
}

/// Test: User cannot modify another user's email (property policy denies)
///
/// property-policy-tx-enforcement (alice-not-allowed case)
#[tokio::test]
async fn modify_policy_denies_other_property() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_users(&fluree, "modify_policy_denies_other").await;

    // Policy: only identity's own user can modify their email
    let policy = json!([
        {
            "@id": "ex:emailRestriction",
            "f:required": true,
            "f:onProperty": [{"@id": "http://schema.org/email"}],
            "f:action": [{"@id": "f:modify"}],
            "f:exMessage": "Only users can update their own emails.",
            "f:query": serde_json::to_string(&json!({
                "where": {
                    "@id": "?$identity",
                    "http://example.org/ns/user": {"@id": "?$this"}
                }
            })).unwrap()
        },
        {
            "@id": "ex:defaultAllow",
            "f:action": [{"@id": "f:view"}, {"@id": "f:modify"}],
            "f:allow": true
        }
    ]);

    // Build policy context with Alice as identity
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        policy_values: Some(HashMap::from([(
            "?$identity".to_string(),
            json!({"@id": "http://example.org/ns/aliceIdentity"}),
        )])),
        default_allow: Some(false),
        ..Default::default()
    };

    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // Alice trying to update John's email - should fail
    let update_txn = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "where": {
            "@id": "ex:john",
            "schema:email": "?email"
        },
        "delete": {
            "@id": "ex:john",
            "schema:email": "?email"
        },
        "insert": {
            "@id": "ex:john",
            "schema:email": "hacked@evil.com"
        }
    });

    // This should fail - Alice is not allowed to update John's email
    let input = TrackedTransactionInput::new(
        TxnType::Update,
        &update_txn,
        TxnOpts::default(),
        &policy_ctx,
    );
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;

    assert!(
        result.is_err(),
        "Alice should NOT be allowed to update John's email"
    );

    let err = result.unwrap_err();

    // Should contain the custom error message
    assert_eq!(
        err.error, "Only users can update their own emails.",
        "Error should be the custom f:exMessage"
    );
}

/// Test: View-only policy blocks all modifications
///
/// view-only-policy-restricts-tx (first test case)
#[tokio::test]
async fn view_only_policy_blocks_modify() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "view_only_blocks").await;

    // Insert some data
    let txn = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "insert": {
            "@id": "ex:alice",
            "ex:name": "Alice"
        }
    });

    let ledger = fluree.update(ledger0, &txn).await.unwrap().ledger;

    // Policy: only allows view, no modify
    let policy = json!([{
        "@id": "ex:viewOnly",
        "f:action": [{"@id": "f:view"}],
        "f:allow": true
    }]);

    // Build policy context (no modify policies)
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(false),
        ..Default::default()
    };

    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // Try to insert new data - should fail
    let update_txn = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "insert": {
            "@id": "ex:john",
            "ex:name": "John"
        }
    });

    let input = TrackedTransactionInput::new(
        TxnType::Update,
        &update_txn,
        TxnOpts::default(),
        &policy_ctx,
    );
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;

    assert!(
        result.is_err(),
        "View-only policy should block modifications, but got: {result:?}"
    );

    let err = result.unwrap_err();
    // "Database policy denies all modifications."
    // Rust uses: "Policy enforcement prevents modification."
    assert!(
        err.error.contains("denied")
            || err.error.contains("Policy")
            || err.error.contains("modification"),
        "Error should indicate policy denial: {}",
        err.error
    );
}

/// Test: Always-false modify query denies with custom message
///
/// view-only-policy-restricts-tx (second test case)
#[tokio::test]
async fn modify_query_always_false_denies() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "modify_always_false").await;

    // Insert some data
    let txn = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "insert": {
            "@id": "ex:alice",
            "ex:name": "Alice"
        }
    });

    let ledger = fluree.update(ledger0, &txn).await.unwrap().ledger;

    // Policy: modify query always returns false (impossible pattern)
    let policy = json!([
        {
            "@id": "ex:alwaysFalseModify",
            "f:required": true,
            "f:action": [{"@id": "f:modify"}],
            "f:exMessage": "Sample policy always returns false - denied!",
            "f:query": serde_json::to_string(&json!({
                "where": {"http://nonexistent.org/blah": "?$this"}
            })).unwrap()
        },
        {
            "@id": "ex:viewAll",
            "f:action": [{"@id": "f:view"}],
            "f:allow": true
        }
    ]);

    // Build policy context
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(false),
        ..Default::default()
    };

    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // Try to insert new data - should fail with custom message
    let update_txn = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "insert": {
            "@id": "ex:john",
            "ex:name": "John"
        }
    });

    let input = TrackedTransactionInput::new(
        TxnType::Update,
        &update_txn,
        TxnOpts::default(),
        &policy_ctx,
    );
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;

    assert!(result.is_err(), "Always-false modify query should deny");

    let err = result.unwrap_err();
    // The custom message should be in the error
    assert_eq!(
        err.error, "Sample policy always returns false - denied!",
        "Error should be the custom f:exMessage"
    );
}

/// V4 regression: a transaction WHERE clause is a READ and must be filtered by
/// the requesting identity's view policy. Otherwise a writer with modify access
/// to some property can launder hidden values by conditionally writing based on
/// a WHERE match against data they cannot view — e.g.
/// `INSERT { ?s ex:exposed true } WHERE { ?s ex:salary ?sal }` reveals which
/// subjects have a salary even though the identity can't view `ex:salary`.
///
/// The fix attaches the view enforcer to the WHERE dataset, so the match phase
/// sees only viewable flakes. This test isolates the read filter: there is NO
/// modify restriction, so the writes themselves are always permitted — only the
/// WHERE read is constrained.
#[tokio::test]
async fn where_read_respects_view_policy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "where_view_policy").await;

    // Seed two users with a hidden salary and a visible name.
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@graph": [
            {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice", "ex:salary": 100},
            {"@id": "ex:bob",   "@type": "ex:User", "ex:name": "Bob",   "ex:salary": 500}
        ]
    });
    let ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;

    let index_cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };

    // --- Baseline (no policy): the salary-probe WHERE matches both users and
    // writes the flag, confirming the attack query is valid and WOULD leak
    // without view enforcement. ---
    let baseline = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "?s", "ex:salary": "?sal"},
        "insert": {"@id": "?s", "ex:rootexposed": true}
    });
    let ledger = fluree.update(ledger, &baseline).await.unwrap().ledger;
    let rootexposed = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": "?s", "where": {"@id": "?s", "http://example.org/ns/rootexposed": "?e"}}),
    )
    .await
    .unwrap()
    .to_jsonld(&ledger.snapshot)
    .unwrap();
    assert_eq!(
        rootexposed.as_array().map(Vec::len).unwrap_or(0),
        2,
        "baseline: an unrestricted salary-probe WHERE must match both users: {rootexposed:#?}"
    );

    // Everything is viewable + modifiable by default EXCEPT ex:salary, which a
    // required view-deny hides. No modify policy → writes are unconstrained, so
    // any blocked write is purely the WHERE read being filtered.
    let policy = json!([{
        "@id": "ex:salaryHidden",
        "f:required": true,
        "f:onProperty": [{"@id": "http://example.org/ns/salary"}],
        "f:action": [{"@id": "f:view"}],
        "f:allow": false
    }]);
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(true),
        ..Default::default()
    };

    // --- Attack under the restricted identity: salary is view-denied, so the
    // WHERE matches nothing → no flakes → a no-op update that commits nothing.
    // The flag is never written. (Before the fix the WHERE matched both users
    // and committed ex:exposed.) The attack does not advance the ledger, so
    // the control below runs on a clone of the pre-attack state. ---
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context (attack)");

    let attack = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "?s", "ex:salary": "?sal"},
        "insert": {"@id": "?s", "ex:exposed": true}
    });
    let input =
        TrackedTransactionInput::new(TxnType::Update, &attack, TxnOpts::default(), &policy_ctx);
    let attack_result = fluree
        .transact_tracked_with_policy(ledger.clone(), input, CommitOpts::default(), &index_cfg)
        .await;
    let (attack_result, _tally) = attack_result
        .unwrap_or_else(|e| panic!("a no-match update is a no-op, not an error: {}", e.error));
    assert_eq!(
        (attack_result.receipt.t, attack_result.receipt.flake_count),
        (ledger.t(), 0),
        "salary-probe WHERE must be fully view-filtered: nothing may be committed"
    );

    // --- Control: probe a VIEWABLE property; the WHERE must still match both
    // users (no over-filtering). ---
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context (control)");

    let control = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "where":  {"@id": "?s", "ex:name": "?n"},
        "insert": {"@id": "?s", "ex:greeted": true}
    });
    let input =
        TrackedTransactionInput::new(TxnType::Update, &control, TxnOpts::default(), &policy_ctx);
    let (control_result, _) = fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_cfg)
        .await
        .expect("control transaction should succeed (ex:name is viewable)");
    let ledger = control_result.ledger;

    let greeted = support::query_jsonld(
        &fluree,
        &ledger,
        &json!({"select": "?s", "where": {"@id": "?s", "http://example.org/ns/greeted": "?g"}}),
    )
    .await
    .unwrap()
    .to_jsonld(&ledger.snapshot)
    .unwrap();
    assert_eq!(
        greeted.as_array().map(Vec::len).unwrap_or(0),
        2,
        "WHERE over a viewable property must still match (no over-filtering): {greeted:#?}"
    );
}

/// W1/W2 regression: writing data as Turtle must enforce f:modify policy, just
/// like the JSON-LD/SPARQL paths. Before the fix the Turtle write path never
/// carried the PolicyContext into staging, so an authorized writer could bypass
/// fine-grained modify rules entirely by sending the same data as Turtle.
#[tokio::test]
async fn turtle_insert_enforces_modify_policy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "policy/turtle-modify:main").await;

    // Seed ex:secret so the property exists in the namespace table; the policy
    // must encode the same SID the write produces.
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@graph": [{"@id": "ex:item0", "ex:secret": "existing"}]
    });
    let ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;

    // Deny modifying ex:secret; everything else writable (default-allow: true),
    // so the only thing blocking the write is the f:modify rule on ex:secret.
    let policy = json!([{
        "@id": "ex:noSecretWrite",
        "f:required": true,
        "f:onProperty": [{"@id": "http://example.org/ns/secret"}],
        "f:action": "f:modify",
        "f:allow": false
    }]);
    let qc_opts = GovernanceOptions {
        policy: Some(policy),
        default_allow: Some(true),
        ..Default::default()
    };
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    let turtle = "@prefix ex: <http://example.org/ns/> .\nex:item1 ex:secret \"classified\" .\n";
    let cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };

    // With the modify policy: the Turtle write touches a denied property → rejected.
    let denied = fluree
        .insert_turtle_with_opts(
            ledger.clone(),
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &cfg,
            Some(&policy_ctx),
        )
        .await;
    assert!(
        denied.is_err(),
        "Turtle write of a modify-denied property must be rejected, got: {denied:?}"
    );

    // Without a policy (root): the identical Turtle write succeeds.
    let ok = fluree
        .insert_turtle_with_opts(
            ledger,
            turtle,
            TxnOpts::default(),
            CommitOpts::default(),
            &cfg,
            None,
        )
        .await;
    assert!(
        ok.is_ok(),
        "Turtle write must succeed without a modify policy, got: {:?}",
        ok.err()
    );
}

/// Test: `identity` + `policy-class` together — classes select, identity is
/// bind-only.
///
/// A request carrying BOTH an identity and an explicit policy-class must have
/// its policy set selected by the class (stored policies typed with it), with
/// the identity only binding `?$identity`. This is the shape gateways send
/// when they resolve grant-derived classes per request and forward them with
/// the authenticated identity — including identities that are not resolvable
/// IRIs (bare emails / UUID subjects), which must not poison the context.
#[tokio::test]
async fn identity_with_policy_class_selects_class_policies() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "identity_with_policy_class").await;

    // Store class-typed policies IN the ledger (class selection, not inline):
    // a view policy on ex:Lead and a modify property-whitelist.
    let policies = json!({
        "@context": {
            "f": "https://ns.flur.ee/db#",
            "ex": "http://example.org/ns/",
            "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
        },
        "@graph": [
            {
                "@id": "ex:leadView",
                "@type": ["f:AccessPolicy", "ex:LeadAppAccess"],
                "f:action": {"@id": "f:view"},
                "f:allow": true,
                "f:onClass": {"@id": "ex:Lead"}
            },
            {
                "@id": "ex:leadModify",
                "@type": ["f:AccessPolicy", "ex:LeadAppAccess"],
                "f:action": {"@id": "f:modify"},
                "f:allow": true,
                "f:onProperty": [
                    {"@id": "rdf:type"},
                    {"@id": "ex:name"},
                    {"@id": "ex:campaign"}
                ]
            }
        ]
    });
    let ledger = fluree.insert(ledger0, &policies).await.unwrap().ledger;

    let insert_lead = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead-1",
        "@type": "ex:Lead",
        "ex:name": "Maya",
        "ex:campaign": "trailhead"
    });
    let index_config = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };

    // ── identity + policy-class: classes select; insert is allowed ──
    // The identity is deliberately NOT a resolvable IRI: it must be treated
    // as bind-only (unbound `?$identity`), not poison rule selection.
    let qc_opts = GovernanceOptions {
        identity: Some("admin@fluree.local".to_string()),
        policy_class: Some(vec!["http://example.org/ns/LeadAppAccess".to_string()]),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    let input = TrackedTransactionInput::new(
        TxnType::Insert,
        &insert_lead,
        TxnOpts::default(),
        &policy_ctx,
    );
    // Transacting consumes the LedgerState; the denial sections below each
    // work on their own clone of the post-policies state.
    let ledger_for_identity_only = ledger.clone();
    let ledger_for_sneaky = ledger.clone();
    let result = fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_config)
        .await;
    assert!(
        result.is_ok(),
        "class-selected whitelist must allow the lead insert: {:?}",
        result.err()
    );

    // ── same identity WITHOUT policy-class: identity-mode → deny ──
    // Pins that the allow above came from the class arm, not a loosening of
    // identity-mode.
    let identity_only = GovernanceOptions {
        identity: Some("admin@fluree.local".to_string()),
        default_allow: Some(false),
        ..Default::default()
    };
    let ledger = ledger_for_identity_only;
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &identity_only,
        &[0],
    )
    .await
    .expect("build policy context");
    let insert_lead2 = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead-2",
        "@type": "ex:Lead",
        "ex:name": "Denied"
    });
    let input = TrackedTransactionInput::new(
        TxnType::Insert,
        &insert_lead2,
        TxnOpts::default(),
        &policy_ctx,
    );
    let result = fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_config)
        .await;
    assert!(
        result.is_err(),
        "identity-mode without classes must stay default-deny"
    );
    let ledger = ledger_for_sneaky;

    // ── class-selected but non-whitelisted property: still denied ──
    let qc_opts = GovernanceOptions {
        identity: Some("admin@fluree.local".to_string()),
        policy_class: Some(vec!["http://example.org/ns/LeadAppAccess".to_string()]),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");
    let sneaky = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:secret-1",
        "@type": "ex:Secret",
        "ex:val": "x"
    });
    let input =
        TrackedTransactionInput::new(TxnType::Insert, &sneaky, TxnOpts::default(), &policy_ctx);
    let result = fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &index_config)
        .await;
    assert!(
        result.is_err(),
        "non-whitelisted property must be denied even with the class selected"
    );
}

/// Modify `f:onClass` policies govern ALL flakes of the class's instances —
/// including properties the class has never used in committed data. The
/// former stats-driven expansion only covered stats-known properties, so a
/// class-scoped allow silently failed to cover novel properties (denied
/// under default-deny).
#[tokio::test]
async fn onclass_modify_allows_never_used_property() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "onclass_novel_property").await;

    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead1",
        "@type": "ex:Lead",
        "ex:name": "First"
    });
    let ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;

    let qc_opts = GovernanceOptions {
        policy: Some(json!([{
            "@id": "ex:leadEditors",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:modify",
            "f:allow": true
        }])),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // ex:campaignScore has never been used by any Lead (absent from stats).
    let insert = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:lead1",
        "ex:campaignScore": 42
    });
    let input =
        TrackedTransactionInput::new(TxnType::Insert, &insert, TxnOpts::default(), &policy_ctx);
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;
    assert!(
        result.is_ok(),
        "class-scoped modify allow must cover a never-used property on an instance: {:?}",
        result.err()
    );
}

/// A property that stats show as exclusive to a class must NOT extend that
/// class's modify allow to other subjects. The staged flake itself may be
/// the first counterexample to the stats — the former exclusivity shortcut
/// skipped the class check and let the allow leak.
#[tokio::test]
async fn onclass_modify_denies_exclusive_property_on_non_instance() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger0 = genesis_ledger(&fluree, "onclass_exclusive_leak").await;

    // ex:salary is used ONLY by Lead instances → stats mark it exclusive.
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@graph": [
            {"@id": "ex:lead1", "@type": "ex:Lead", "ex:salary": 100},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:nickname": "Bob"}
        ]
    });
    let ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;

    let qc_opts = GovernanceOptions {
        policy: Some(json!([{
            "@id": "ex:leadEditors",
            "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
            "f:action": "f:modify",
            "f:allow": true
        }])),
        default_allow: Some(false),
        ..Default::default()
    };
    let policy_ctx = policy_builder::build_policy_context_from_opts(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        &qc_opts,
        &[0],
    )
    .await
    .expect("build policy context");

    // Write the Lead-"exclusive" property onto a Person subject.
    let attack = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@id": "ex:bob",
        "ex:salary": 999
    });
    let input =
        TrackedTransactionInput::new(TxnType::Insert, &attack, TxnOpts::default(), &policy_ctx);
    let result = fluree
        .transact_tracked_with_policy(
            ledger,
            input,
            CommitOpts::default(),
            &IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await;
    assert!(
        result.is_err(),
        "Lead-scoped allow must not permit writing onto a Person subject"
    );
}

/// A modify-policy refusal, not a failure for some other reason.
fn assert_policy_refusal(refused: &fluree_db_api::TrackedErrorResponse) {
    assert_eq!(refused.status, 403, "{}", refused.error);
    assert!(
        refused
            .error
            .contains("Policy enforcement prevents modification"),
        "{}",
        refused.error
    );
}

/// A schema write is judged by modify policy like any other. View policy
/// targets widen through the property and class hierarchy, so an identity
/// that may write nothing could otherwise add `ex:ssn rdfs:subPropertyOf
/// ex:name`, or `ex:Secret rdfs:subClassOf ex:Public`, and widen what a
/// policy allowing `ex:name` or `ex:Public` lets others read. Root writing
/// either edge does widen it; an identity allowed to write the edge may.
#[tokio::test]
async fn schema_writes_follow_modify_policy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let seed = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "@graph": [
            {"@id": "ex:bob", "@type": "ex:Secret", "ex:name": "Bob", "ex:ssn": "123-45-6789"},
            {"@id": "ex:carol", "@type": "ex:Public", "ex:name": "Carol"}
        ]
    });
    let seeded = |name: &'static str| {
        let (fluree, seed) = (&fluree, seed.clone());
        async move {
            let ledger0 =
                genesis_ledger(fluree, &format!("policy/schema-writes-{name}:main")).await;
            fluree.insert(ledger0, &seed).await.unwrap().ledger
        }
    };
    let ledger = seeded("subproperty").await;
    let cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let context = |ledger: fluree_db_api::LedgerState, policy: serde_json::Value| async move {
        let opts = GovernanceOptions {
            policy: Some(policy),
            default_allow: Some(false),
            ..Default::default()
        };
        policy_builder::build_policy_context_from_opts(
            &ledger.snapshot,
            ledger.novelty.as_ref(),
            Some(ledger.novelty.as_ref()),
            ledger.t(),
            &opts,
            &[0],
        )
        .await
        .expect("build policy context")
    };
    let reader = json!([
        {
            "@id": "ex:viewName",
            "f:onProperty": [{"@id": "http://example.org/ns/name"}],
            "f:action": "f:view",
            "f:allow": true
        },
        {
            "@id": "ex:viewPublic",
            "f:onClass": [{"@id": "http://example.org/ns/Public"}],
            "f:action": "f:view",
            "f:allow": true
        }
    ]);
    let ssns = |ledger: fluree_db_api::LedgerState| {
        let fluree = &fluree;
        let reader = reader.clone();
        async move {
            let policy = context(ledger.clone(), reader).await;
            let query = json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?ssn",
                "where": {"@id": "ex:bob", "ex:ssn": "?ssn"}
            });
            support::query_jsonld_with_policy(fluree, &ledger, &query, &policy)
                .await
                .expect("query")
                .to_jsonld(&ledger.snapshot)
                .expect("format")
        }
    };
    assert_eq!(
        ssns(ledger.clone()).await,
        json!([]),
        "hidden to begin with"
    );

    let edges = [
        (
            "subproperty",
            json!({"@id": "ex:ssn", "rdfs:subPropertyOf": {"@id": "ex:name"}}),
        ),
        (
            "subclass",
            json!({"@id": "ex:Secret", "rdfs:subClassOf": {"@id": "ex:Public"}}),
        ),
    ];
    let txn = |edge: &serde_json::Value| {
        json!({
            "@context": {
                "ex": "http://example.org/ns/",
                "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
            },
            "insert": edge
        })
    };
    let view_all = json!([{"@id": "ex:viewAll", "f:action": "f:view", "f:allow": true}]);
    for (name, edge) in &edges {
        let ledger = match *name {
            "subproperty" => ledger.clone(),
            other => seeded(other).await,
        };
        let writer = context(ledger.clone(), view_all.clone()).await;
        let txn = txn(edge);
        let input =
            TrackedTransactionInput::new(TxnType::Update, &txn, TxnOpts::default(), &writer);
        let refused = fluree
            .transact_tracked_with_policy(ledger.clone(), input, CommitOpts::default(), &cfg)
            .await
            .expect_err(&format!(
                "{edge}: an identity that may modify nothing wrote it"
            ));
        assert_policy_refusal(&refused);

        let widened = fluree.update(ledger.clone(), &txn).await.unwrap().ledger;
        assert_eq!(
            ssns(widened).await,
            json!(["123-45-6789"]),
            "{edge}: written by root, it widens the reader's view"
        );
    }

    let may_write_subproperties = json!([{
        "@id": "ex:writeSubproperties",
        "f:onProperty": [{"@id": "http://www.w3.org/2000/01/rdf-schema#subPropertyOf"}],
        "f:action": "f:modify",
        "f:allow": true
    }]);
    let ledger = seeded("allowed").await;
    let writer = context(ledger.clone(), may_write_subproperties).await;
    let txn = txn(&edges[0].1);
    let input = TrackedTransactionInput::new(TxnType::Update, &txn, TxnOpts::default(), &writer);
    fluree
        .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &cfg)
        .await
        .expect("an identity allowed to write the edge may");
}

/// The ontology maintainer grant `docs/security/policy-in-transactions.md`
/// suggests: modify on the four schema properties, and on `rdf:type` whose
/// value is a class or property type. Its holder declares classes and
/// properties, new or existing, and writes their hierarchy, domain and range,
/// but cannot give a subject any other type or write any other property.
#[tokio::test]
async fn ontology_maintainer_grant_covers_schema_triples_only() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    let context = json!({
        "ex": "http://example.org/ns/",
        "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
        "owl": "http://www.w3.org/2002/07/owl#",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    });
    let ledger0 = genesis_ledger(&fluree, "policy/ontology-maintainer:main").await;
    let seed = json!({
        "@context": context,
        "@graph": [
            {"@id": "ex:Super", "@type": "rdfs:Class"},
            {"@id": "ex:bob", "@type": "ex:Person", "ex:name": "Bob"}
        ]
    });
    let mut ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;
    let maintainer = json!([
        {"@id": "ex:viewAll", "f:action": {"@id": "f:view"}, "f:allow": true},
        {
            "@id": "ex:ontologyEdges",
            "f:action": {"@id": "f:modify"},
            "f:allow": true,
            "f:onProperty": [
                {"@id": "http://www.w3.org/2000/01/rdf-schema#subClassOf"},
                {"@id": "http://www.w3.org/2000/01/rdf-schema#subPropertyOf"},
                {"@id": "http://www.w3.org/2000/01/rdf-schema#domain"},
                {"@id": "http://www.w3.org/2000/01/rdf-schema#range"}
            ]
        },
        {
            "@id": "ex:ontologyTerms",
            "f:action": {"@id": "f:modify"},
            "f:onProperty": [{"@id": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"}],
            "f:query": {
                "@type": "https://ns.flur.ee/db#sparql",
                "@value": "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> PREFIX owl: <http://www.w3.org/2002/07/owl#> ASK { FILTER($value IN (rdfs:Class, owl:Class, rdf:Property, owl:ObjectProperty, owl:DatatypeProperty)) }"
            }
        }
    ]);
    let cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let transact = |ledger: fluree_db_api::LedgerState, txn: serde_json::Value| {
        let (fluree, maintainer, cfg) = (&fluree, maintainer.clone(), &cfg);
        async move {
            let opts = GovernanceOptions {
                policy: Some(maintainer),
                default_allow: Some(false),
                ..Default::default()
            };
            let policy = policy_builder::build_policy_context_from_opts(
                &ledger.snapshot,
                ledger.novelty.as_ref(),
                Some(ledger.novelty.as_ref()),
                ledger.t(),
                &opts,
                &[0],
            )
            .await
            .expect("build policy context");
            let input =
                TrackedTransactionInput::new(TxnType::Update, &txn, TxnOpts::default(), &policy);
            fluree
                .transact_tracked_with_policy(ledger, input, CommitOpts::default(), cfg)
                .await
                .map(|(result, _)| result.ledger)
        }
    };
    let insert = |data: serde_json::Value| json!({"@context": context, "insert": data});

    for allowed in [
        insert(json!({
            "@id": "ex:Lead",
            "@type": "rdfs:Class",
            "rdfs:subClassOf": {"@id": "ex:Super"}
        })),
        insert(json!({"@id": "ex:Org", "@type": "owl:Class"})),
        insert(json!({"@id": "ex:Super", "@type": "owl:Class"})),
        insert(json!({
            "@id": "ex:email",
            "@type": "rdf:Property",
            "rdfs:domain": {"@id": "ex:Super"},
            "rdfs:range": {"@id": "xsd:string"}
        })),
        insert(json!([
            {"@id": "ex:worksFor", "@type": "owl:ObjectProperty"},
            {"@id": "ex:age", "@type": "owl:DatatypeProperty"},
            {"@id": "ex:nickname", "rdfs:subPropertyOf": {"@id": "ex:name"}}
        ])),
        json!({
            "@context": context,
            "delete": {"@id": "ex:Lead", "rdfs:subClassOf": {"@id": "ex:Super"}}
        }),
    ] {
        ledger = transact(ledger, allowed.clone())
            .await
            .unwrap_or_else(|e| panic!("{allowed}: {}", e.error));
    }

    for refused in [
        insert(json!({"@id": "ex:bob", "@type": "ex:Super"})),
        insert(json!({"@id": "ex:bob", "@type": "rdfs:Class", "ex:name": "Robert"})),
        insert(json!({"@id": "ex:Lead", "rdfs:label": "Lead"})),
    ] {
        let err = transact(ledger.clone(), refused.clone())
            .await
            .expect_err(&refused.to_string());
        assert_policy_refusal(&err);
    }
}

/// A condition reads a term in a namespace the write itself registers by its
/// IRI: `STR()` of it is the IRI, not the namespace code and local name. A
/// check that must hold then admits the write, and one that must not hold
/// refuses it instead of passing on text that never matches.
#[tokio::test]
async fn a_condition_reads_the_iri_of_a_term_the_write_registers() {
    const FRESH: &str = "http://example.org/fresh/";
    let sparql = |filter: String| json!({"@type": "https://ns.flur.ee/db#sparql", "@value": format!("ASK {{ FILTER({filter}) }}")});
    let jsonld = |filter: String| {
        json!(serde_json::to_string(&json!({"where": [["filter", filter]]})).unwrap())
    };
    let cases = [
        (sparql(format!("STRSTARTS(STR($value), \"{FRESH}\")")), true),
        (
            sparql(format!("!STRSTARTS(STR($value), \"{FRESH}\")")),
            false,
        ),
        (sparql(format!("STR($this) = \"{FRESH}s1\"")), true),
        (
            jsonld(format!("(strStarts (str ?$value) \"{FRESH}\")")),
            true,
        ),
        (
            jsonld(format!("(not (strStarts (str ?$value) \"{FRESH}\"))")),
            false,
        ),
    ];
    let cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let mut wrong = Vec::new();
    for (n, (condition, admitted)) in cases.into_iter().enumerate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger0 = genesis_ledger(&fluree, &format!("policy/str-new-namespace-{n}:main")).await;
        // The predicate's namespace is registered; the subject's and the
        // value's are not.
        let seed = json!({
            "@id": "http://example.org/s0",
            "http://example.org/vocab/link": "x"
        });
        let ledger = fluree.insert(ledger0, &seed).await.unwrap().ledger;
        assert!(ledger.snapshot.namespaces().code(FRESH).is_none());

        let opts = GovernanceOptions {
            policy: Some(json!([{
                "@id": "http://example.org/policy/p",
                "f:action": [{"@id": "f:modify"}],
                "f:onProperty": [{"@id": "http://example.org/vocab/link"}],
                "f:query": condition.clone()
            }])),
            default_allow: Some(false),
            ..Default::default()
        };
        let policy = policy_builder::build_policy_context_from_opts(
            &ledger.snapshot,
            ledger.novelty.as_ref(),
            Some(ledger.novelty.as_ref()),
            ledger.t(),
            &opts,
            &[0],
        )
        .await
        .expect("build policy context");
        let write = json!({
            "insert": {
                "@id": format!("{FRESH}s1"),
                "http://example.org/vocab/link": {"@id": format!("{FRESH}item")}
            }
        });
        let input =
            TrackedTransactionInput::new(TxnType::Update, &write, TxnOpts::default(), &policy);
        let result = fluree
            .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &cfg)
            .await;
        match (result, admitted) {
            (Ok(_), true) => {}
            (Err(refused), false) => assert_policy_refusal(&refused),
            (Ok(_), false) => wrong.push(format!("admitted under {condition}")),
            (Err(refused), true) => {
                wrong.push(format!("refused under {condition}: {}", refused.error));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An `f:onProperty` rule governs its property when the write is the first
/// to use the property's namespace.
#[tokio::test]
async fn an_on_property_rule_governs_a_property_whose_namespace_the_write_registers() {
    let cfg = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    for (n, (holds, admitted)) in [("true", true), ("false", false)].into_iter().enumerate() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = genesis_ledger(
            &fluree,
            &format!("policy/on-property-new-namespace-{n}:main"),
        )
        .await;
        let opts = GovernanceOptions {
            policy: Some(json!([{
                "@id": "http://example.org/policy/p",
                "f:action": [{"@id": "f:modify"}],
                "f:onProperty": [{"@id": "http://example.org/vocab/link"}],
                "f:query": {
                    "@type": "https://ns.flur.ee/db#sparql",
                    "@value": format!("ASK {{ FILTER({holds}) }}")
                }
            }])),
            default_allow: Some(false),
            ..Default::default()
        };
        let policy = policy_builder::build_policy_context_from_opts(
            &ledger.snapshot,
            ledger.novelty.as_ref(),
            Some(ledger.novelty.as_ref()),
            ledger.t(),
            &opts,
            &[0],
        )
        .await
        .expect("build policy context");
        let write = json!({
            "insert": {"@id": "http://example.org/s1", "http://example.org/vocab/link": "x"}
        });
        let input =
            TrackedTransactionInput::new(TxnType::Update, &write, TxnOpts::default(), &policy);
        let result = fluree
            .transact_tracked_with_policy(ledger, input, CommitOpts::default(), &cfg)
            .await;
        match (result, admitted) {
            (Ok(_), true) => {}
            (Err(refused), false) => assert_policy_refusal(&refused),
            (Ok(_), false) => panic!("FILTER({holds}) must refuse the write"),
            (Err(refused), true) => panic!("FILTER({holds}) must admit: {}", refused.error),
        }
    }
}
