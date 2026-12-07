//! End-to-end cross-ledger policy enforcement.
//!
//! Data ledger D's `#config` declares `f:policySource` with `f:ledger`
//! pointing at model ledger M and `f:graphSelector` pointing at a
//! named graph in M that holds policy rules. A query against D under
//! `db_with_policy` must enforce M's rules — the data D's own graphs
//! never see the policy IRIs, the rules live exclusively in M.

#![cfg(feature = "native")]

use crate::support::{genesis_ledger, instances_sharing_storage};
use fluree_db_api::{
    CommitOpts, FlureeBuilder, GovernanceOptions, IndexConfig, ReindexOptions, TxnOpts,
};
use serde_json::json;

fn config_graph_iri(ledger_id: &str) -> String {
    format!("urn:fluree:{ledger_id}#config")
}

/// Data ledger D references a deny-on-class policy in model ledger M.
/// A query that targets the denied class against D must return empty;
/// a query that targets unrelated data must return normally. M's rules
/// govern D without any policy IRIs ever being written into D.
#[tokio::test]
async fn data_ledger_query_enforces_model_ledger_deny_policy() {
    let fluree = FlureeBuilder::memory().build_memory();

    // --- model ledger M: holds a deny-on-class policy in a named graph
    let model_id = "test/cross-ledger-e2e/model:main";
    let model = genesis_ledger(&fluree, model_id).await;

    let policy_graph_iri = "http://example.org/m-policies";
    let m_trig = format!(
        r"
        @prefix f:    <https://ns.flur.ee/db#> .
        @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
        @prefix ex:   <http://example.org/ns/> .

        GRAPH <{policy_graph_iri}> {{
            ex:denyUsers
                rdf:type    f:AccessPolicy ;
                f:action    f:view ;
                f:onClass   ex:User ;
                f:allow     false .
        }}
    "
    );
    fluree
        .stage_owned(model)
        .upsert_turtle(&m_trig)
        .execute()
        .await
        .expect("seed M policy graph");

    // --- data ledger D: holds user data plus a cross-ledger config
    let data_id = "test/cross-ledger-e2e/data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    // First write the actual user data into D's default graph.
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"},
                    {"@id": "ex:doc1",  "@type": "ex:Doc",  "ex:title": "Spec"}
                ]
            }),
        )
        .await
        .expect("seed D user + doc");
    let data = r1.ledger;

    // Then write D's #config: defaultAllow=false, policy_class points
    // at f:AccessPolicy so the cross-ledger restriction's policy_types
    // intersection passes, and f:policySource carries f:ledger so the
    // resolver routes to M.
    let config_iri = config_graph_iri(data_id);
    let d_config = format!(
        r"
        @prefix f:    <https://ns.flur.ee/db#> .
        @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

        GRAPH <{config_iri}> {{
            <urn:cfg:main> rdf:type f:LedgerConfig .
            <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
            <urn:cfg:policy> f:defaultAllow false .
            <urn:cfg:policy> f:policyClass f:AccessPolicy .
            <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
            <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                 f:graphSource <urn:cfg:policy-src> .
            <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                 f:graphSelector <{policy_graph_iri}> .
        }}
    "
    );
    fluree
        .stage_owned(data)
        .upsert_turtle(&d_config)
        .execute()
        .await
        .expect("seed D cross-ledger config");

    // --- query D under cross-ledger policy
    let opts = GovernanceOptions::default();
    let wrapped = fluree
        .db_with_policy(data_id, &opts)
        .await
        .expect("db_with_policy must route cross-ledger config through M");

    // Query 1: target the denied class (ex:User). M's deny rule must
    // apply against D's data — alice is filtered out.
    let q_users = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": "?u",
        "where": {"@id": "?u", "@type": "ex:User"}
    });
    let users = fluree
        .query(&wrapped, &q_users)
        .await
        .expect("query ex:User under cross-ledger policy");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld users");
    assert_eq!(
        users_jsonld,
        json!([]),
        "M's deny-on-ex:User must filter alice out of D's results, got {users_jsonld}"
    );

    // Query 2: target an unrelated class (ex:Doc). M's rule doesn't
    // touch ex:Doc, but the config's defaultAllow=false means every
    // class must be governed by an explicit allow. Phase 1a's
    // f:AccessPolicy filter only loaded the deny rule; ex:Doc has
    // no allow policy, so it should also be denied under
    // defaultAllow=false. This verifies the cross-ledger policies
    // are the only ones in play (no silent fallthrough to default-
    // graph rules in D).
    let q_docs = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": "?d",
        "where": {"@id": "?d", "@type": "ex:Doc"}
    });
    let docs = fluree
        .query(&wrapped, &q_docs)
        .await
        .expect("query ex:Doc under cross-ledger policy");
    let docs_jsonld = docs.to_jsonld(&wrapped.snapshot).expect("jsonld docs");
    assert_eq!(
        docs_jsonld,
        json!([]),
        "defaultAllow=false with only M's deny rule must also block ex:Doc, got {docs_jsonld}"
    );
}

/// A selector naming a config graph IRI, the model ledger's own or another
/// ledger's, is refused: any ledger's config graph IRI names M's config
/// graph, which is never a cross-ledger governance target.
#[tokio::test]
async fn a_config_graph_selector_is_refused_in_any_ledgers_name() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-e2e/config-selector-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let model_config = config_graph_iri(model_id);
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:  <http://example.org/ns/> .

            GRAPH <{model_config}> {{
                ex:denyUsers rdf:type f:AccessPolicy ;
                             f:action f:view ;
                             f:onClass ex:User ;
                             f:allow false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed a policy in M's config graph");

    for (n, selector) in [model_config.clone(), config_graph_iri("nowhere:main")]
        .iter()
        .enumerate()
    {
        let data_id = format!("test/cross-ledger-e2e/config-selector-data-{n}:main");
        let data = genesis_ledger(&fluree, &data_id).await;
        let data_config = config_graph_iri(&data_id);
        fluree
            .stage_owned(data)
            .upsert_turtle(&format!(
                r"
                @prefix f:   <https://ns.flur.ee/db#> .
                @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

                GRAPH <{data_config}> {{
                    <urn:cfg:main> rdf:type f:LedgerConfig ;
                                   f:policyDefaults <urn:cfg:policy> .
                    <urn:cfg:policy> f:defaultAllow true ;
                                     f:policyClass f:AccessPolicy ;
                                     f:policySource <urn:cfg:policy-ref> .
                    <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                         f:graphSource <urn:cfg:policy-src> .
                    <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                         f:graphSelector <{selector}> .
                }}
            "
            ))
            .execute()
            .await
            .expect("seed D's cross-ledger config");

        let Err(err) = fluree
            .db_with_policy(&data_id, &GovernanceOptions::default())
            .await
        else {
            panic!("{selector}: a config graph selector must be refused");
        };
        assert!(
            matches!(
                err,
                fluree_db_api::ApiError::CrossLedger(
                    fluree_db_api::cross_ledger::CrossLedgerError::ReservedGraphSelected { .. }
                )
            ),
            "{selector}: {err:?}"
        );
    }
}

// =============================================================================
// Class-filter contract — exact-IRI resolution at the wire→Sid boundary.
//
// The cross-ledger contract says: the data ledger's configured
// `f:policyClass` set is intersected against each wire restriction's
// `policy_types` by exact IRI match (no subclass entailment). The three
// tests below pin both sides of that filter:
//
//   1. A custom-typed policy in M is enforced iff D's config names the
//      exact same class IRI in `f:policyClass`.
//   2. The same policy is silently skipped (no enforcement) when D's
//      config names any other class — even if M holds a perfectly valid
//      policy resource and D would otherwise allow alice to be seen.
//   3. Direct `f:AccessPolicy` remains the baseline / default —
//      configurations targeting it work the same way they would in a
//      same-ledger setup.
// =============================================================================

/// Custom-class enforcement: a policy typed as `ex:OrgPolicy` in M is
/// enforced against D iff D's `f:policyClass` config lists exactly
/// `ex:OrgPolicy`. This is the "include the class → enforcement
/// applies" side of the filter contract.
#[tokio::test]
async fn custom_class_policy_enforced_when_data_ledger_includes_class() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/custom-included/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/custom-policies";

    // Policy typed as ex:OrgPolicy (NOT f:AccessPolicy).
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:orgDenyUsers
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M custom-typed policy");

    let data_id = "test/cross-ledger-filter/custom-included/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:User",
                "ex:name": "Alice"
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    // D config: defaultAllow=true so absence-of-deny means visible;
    // policyClass names ex:OrgPolicy *exactly* — the same IRI M
    // typed the policy with.
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policyClass ex:OrgPolicy .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config including ex:OrgPolicy");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");

    let users = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?u",
                "where": {"@id": "?u", "@type": "ex:User"}
            }),
        )
        .await
        .expect("query ex:User");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld");
    assert_eq!(
        users_jsonld,
        json!([]),
        "policyClass = ex:OrgPolicy must include the custom-typed rule and deny ex:User, got {users_jsonld}"
    );
}

/// Filter exclusion: the same custom-class policy in M is *not*
/// enforced when D's `f:policyClass` config names a different class.
/// Exact IRI matching, no subclass entailment — `f:AccessPolicy` does
/// not subsume `ex:OrgPolicy`, even though both are policy types.
#[tokio::test]
async fn custom_class_policy_skipped_when_data_ledger_omits_class() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/custom-omitted/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/custom-policies";

    // Identical M setup to the previous test — custom-typed policy.
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:orgDenyUsers
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M custom-typed policy");

    let data_id = "test/cross-ledger-filter/custom-omitted/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:User",
                "ex:name": "Alice"
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    // D config: defaultAllow=true; policyClass names f:AccessPolicy,
    // which is NOT what M's policy is typed as. The wire restriction
    // must be filtered out at translation time and no deny applies.
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policyClass f:AccessPolicy .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config naming f:AccessPolicy");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");

    let users = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?u",
                "where": {"@id": "?u", "@type": "ex:User"}
            }),
        )
        .await
        .expect("query ex:User");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld");
    // alice MUST be visible — the policy was typed ex:OrgPolicy, the
    // config asked only for f:AccessPolicy, the filter rejects it,
    // defaultAllow=true governs and the data is returned. If the
    // filter were absent or subsumptive, alice would be hidden.
    let rendered = users_jsonld.to_string();
    assert!(
        rendered.contains("alice"),
        "policyClass = f:AccessPolicy must NOT pull in ex:OrgPolicy-typed rules; \
         alice should remain visible, got {users_jsonld}"
    );
}

/// A configured cross-ledger `f:policySource` whose `f:policyClass`
/// selects **zero** model-ledger rules must NOT collapse to a root
/// (unrestricted) context. With `defaultAllow=false` the empty
/// restriction set has to deny — a configured policy source that
/// happens to match no rules is still "policy is in effect," not
/// "no policy." Regression for the fail-open where an empty
/// cross-ledger restriction set on an anonymous request made
/// `is_root=true` and dropped enforcement entirely.
#[tokio::test]
async fn empty_cross_ledger_restrictions_fail_closed_under_default_deny() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/empty-deny/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/empty-policies";

    // M holds a custom-typed (ex:OrgPolicy) rule — nothing typed
    // f:AccessPolicy lives here.
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:orgDenyUsers
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M custom-typed policy");

    let data_id = "test/cross-ledger-filter/empty-deny/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:User",
                "ex:name": "Alice"
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    // D config: defaultAllow=false; NO f:policyClass at all. For an
    // anonymous request the resolver applies its default {f:AccessPolicy}
    // filter, which matches NONE of M's rules (typed ex:OrgPolicy), so
    // the restriction set is empty — but `effective_opts.policy_class`
    // stays None, so nothing marks the request as policy-bearing except
    // the configured cross-ledger source itself. The built context must
    // still enforce (fall back to defaultAllow=false) rather than
    // treating the empty set as root.
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow false .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config with cross-ledger source, no policyClass");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");

    let users = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?u",
                "where": {"@id": "?u", "@type": "ex:User"}
            }),
        )
        .await
        .expect("query ex:User");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld");
    // alice MUST be hidden: the cross-ledger source is configured, the
    // class filter selected no rules, and defaultAllow=false denies.
    // If the empty restriction set collapsed to root, alice would leak.
    assert_eq!(
        users_jsonld,
        json!([]),
        "configured cross-ledger source with an empty restriction set must \
         fail closed under defaultAllow=false, got {users_jsonld}"
    );
}

/// Allow twin of the test above. A configured cross-ledger source whose class
/// filter selects zero rules under `defaultAllow=true` can deny nothing, so
/// the context must be root. Non-root here would change no answer — it would
/// only force every scan onto the policy-filtered fallback, decline every
/// probe lane, and strip statistics from explain.
#[tokio::test]
async fn empty_cross_ledger_restrictions_under_default_allow_are_root() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/empty-allow/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/empty-allow-policies";

    // Custom-typed rule only: the default {f:AccessPolicy} filter selects none.
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:orgDenyUsers
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M custom-typed policy");

    let data_id = "test/cross-ledger-filter/empty-allow/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:User",
                "ex:name": "Alice"
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config with cross-ledger source, defaultAllow=true");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");
    assert!(
        wrapped.is_root(),
        "a configured source that selects zero rules under defaultAllow=true \
         must build a root (unrestricted) context"
    );

    let query = json!({
        "@context": {"ex": "http://example.org/ns/"},
        "select": "?u",
        "where": {"@id": "?u", "@type": "ex:User"}
    });
    let users = fluree.query(&wrapped, &query).await.expect("query ex:User");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld");
    assert_eq!(
        users_jsonld.as_array().map(Vec::len),
        Some(1),
        "nothing can be denied, so alice must be returned, got {users_jsonld}"
    );

    // Root explains carry no policy notice. (This novelty-only ledger has no
    // statistics at all, which explain reports on its own; that reason is
    // unrelated to policy.)
    let explain = fluree.explain(&wrapped, &query).await.expect("explain");
    let reason = explain["plan"]["reason"].as_str().unwrap_or_default();
    assert!(
        !reason.contains("by policy"),
        "a root context must not mark the explain as policy-scoped: {explain}"
    );
}

/// Same configuration over a persisted index: the fast paths must actually
/// fire. Pinned by routing stamp, not by the answer — every fast path here has
/// a fallback that computes the same rows, so a silent decline is invisible to
/// a value assertion.
#[tokio::test(flavor = "current_thread")]
async fn empty_cross_ledger_restrictions_under_default_allow_keep_fast_paths() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/empty-allow-indexed/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/empty-allow-indexed-policies";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:orgDenyUsers
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M custom-typed policy");

    let data_id = "test/cross-ledger-filter/empty-allow-indexed/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let config_iri = config_graph_iri(data_id);
    let data = fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config with cross-ledger source, defaultAllow=true")
        .ledger;

    // Hold off background indexing so the reindex below is the only build.
    let no_background = IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };
    fluree
        .insert_with_opts(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"},
                    {"@id": "ex:bob", "@type": "ex:User", "ex:name": "Bob"}
                ]
            }),
            TxnOpts::default(),
            CommitOpts::default(),
            &no_background,
        )
        .await
        .expect("insert users");
    fluree
        .reindex(data_id, ReindexOptions::default())
        .await
        .expect("reindex");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");
    assert!(
        wrapped.is_root(),
        "zero rules under defaultAllow=true is root"
    );
    assert!(
        wrapped.snapshot.stats.is_some(),
        "the indexed view must carry statistics for the count fold to be planned"
    );

    let (store, tracing_guard) = crate::support::span_capture::init_test_tracing();
    let counts = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": ["?p", "(as (count ?s) ?n)"],
                "where": {"@id": "?s", "?p": "?o"},
                "groupBy": ["?p"]
            }),
        )
        .await
        .expect("count by predicate");
    drop(tracing_guard);
    let counts_jsonld = counts.to_jsonld(&wrapped.snapshot).expect("jsonld");
    assert!(
        counts_jsonld
            .as_array()
            .is_some_and(|rows| !rows.is_empty()),
        "count by predicate returned no rows: {counts_jsonld}"
    );

    let outcomes: Vec<(String, String)> = store
        .find_events("fast-path outcome")
        .iter()
        .filter_map(|e| {
            Some((
                e.fields.get("site")?.clone(),
                e.fields.get("outcome")?.clone(),
            ))
        })
        .collect();
    assert!(
        outcomes.iter().any(|(_, outcome)| outcome == "proceed"),
        "no fast path proceeded under a root context: {outcomes:?}"
    );
    assert!(
        !outcomes
            .iter()
            .any(|(_, outcome)| outcome == "fallback:gate_declined"),
        "a root context must not make any fast path decline at its policy gate: {outcomes:?}"
    );
}

/// Baseline: direct `f:AccessPolicy` typing is the canonical policy
/// class, and a configuration that names it enforces the rule. This
/// is the same shape as the data-ledger-deny test at the top of the
/// file, but with `defaultAllow=true` and a non-deny query so the
/// assertion isolates "rule applied" from "default policy applied."
#[tokio::test]
async fn baseline_access_policy_class_enforced() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/baseline/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/access-policies";

    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:denyUsers
                    rdf:type    f:AccessPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M baseline policy");

    let data_id = "test/cross-ledger-filter/baseline/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice",
                "@type": "ex:User",
                "ex:name": "Alice"
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policyClass f:AccessPolicy .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config with f:AccessPolicy class");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");

    let users = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?u",
                "where": {"@id": "?u", "@type": "ex:User"}
            }),
        )
        .await
        .expect("query ex:User");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld");
    assert_eq!(
        users_jsonld,
        json!([]),
        "policyClass = f:AccessPolicy must enforce M's deny on ex:User, got {users_jsonld}"
    );
}

/// When D's config sets `f:policySource` cross-ledger but omits
/// `f:policyClass` entirely, the filter must default to
/// `{f:AccessPolicy}` — NOT "every rule in M's policy graph." A
/// model graph containing both an `f:AccessPolicy` and an
/// `ex:OrgPolicy` rule must enforce only the former; the operator
/// has to opt into custom-class enforcement explicitly.
#[tokio::test]
async fn omitted_policy_class_defaults_to_access_policy_only() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-filter/default-class/model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/mixed-policies";

    // M holds two policies: one canonical, one custom-typed. Both
    // are deny-on-class — the canonical one targets ex:User, the
    // custom one targets ex:Doc. The custom one MUST NOT be picked
    // up under default-class filtering.
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:denyUsers
                    rdf:type    f:AccessPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     false .

                ex:orgDenyDocs
                    rdf:type    ex:OrgPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:Doc ;
                    f:allow     false .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M with mixed policy classes");

    let data_id = "test/cross-ledger-filter/default-class/data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User"},
                    {"@id": "ex:doc1", "@type": "ex:Doc"}
                ]
            }),
        )
        .await
        .unwrap();
    let data = r1.ledger;

    // D config: defaultAllow=true; no f:policyClass set at all;
    // f:policySource points at M.
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config (no policy_class)");

    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");

    // ex:User: canonical f:AccessPolicy rule must enforce → empty.
    let users = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?u",
                "where": {"@id": "?u", "@type": "ex:User"}
            }),
        )
        .await
        .expect("query users");
    let users_jsonld = users.to_jsonld(&wrapped.snapshot).expect("jsonld users");
    assert_eq!(
        users_jsonld,
        json!([]),
        "default f:AccessPolicy filter must enforce the canonical-typed rule; got {users_jsonld}"
    );

    // ex:Doc: only the custom-typed ex:OrgPolicy rule denies it. With
    // no f:policyClass set, the default filter is {f:AccessPolicy},
    // so the custom rule is dropped at translation. defaultAllow=true
    // governs and ex:doc1 must remain visible.
    let docs = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": "?d",
                "where": {"@id": "?d", "@type": "ex:Doc"}
            }),
        )
        .await
        .expect("query docs");
    let docs_rendered = docs
        .to_jsonld(&wrapped.snapshot)
        .expect("jsonld docs")
        .to_string();
    assert!(
        docs_rendered.contains("doc1"),
        "omitted f:policyClass must NOT pick up ex:OrgPolicy-typed rules; \
         ex:doc1 should remain visible, got {docs_rendered}"
    );
}

/// Identity + cross-ledger with a policy class available (from D's
/// config): rules load from M via the class filter and the identity
/// binds `?$identity` against D, driving M's f:query rules. The
/// owner-only view rule hides bob's email from aliceIdentity while
/// alice's own email stays visible — proving both that the request
/// no longer fails closed and that the binding is live.
#[tokio::test]
async fn identity_with_policy_class_engages_cross_ledger_rules() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-e2e/id-bind-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/id-bind-policies";
    // Full IRIs inside f:query — it executes against D.
    let owner_query =
        r#"{"where": {"@id": "?$identity", "http://example.org/ns/user": {"@id": "?$this"}}}"#;
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r#"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:  <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:ownerEmailOnly
                    rdf:type     f:AccessPolicy ;
                    f:required   true ;
                    f:onProperty ex:email ;
                    f:action     f:view ;
                    f:query      """{owner_query}""" .
            }}
        "#
        ))
        .execute()
        .await
        .expect("seed M owner-only view rule");

    let data_id = "test/cross-ledger-e2e/id-bind-data:main";
    let data = genesis_ledger(&fluree, data_id).await;
    let r1 = fluree
        .insert(
            data,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": [
                    {"@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice", "ex:email": "alice@flur.ee"},
                    {"@id": "ex:bob",   "@type": "ex:User", "ex:name": "Bob",   "ex:email": "bob@flur.ee"},
                    {"@id": "ex:aliceIdentity", "ex:user": {"@id": "ex:alice"}}
                ]
            }),
        )
        .await
        .expect("seed D users + identity");
    let data = r1.ledger;

    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policyClass f:AccessPolicy .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D cross-ledger config with policyClass");

    // Identity-carrying request — previously a hard config error.
    let opts = GovernanceOptions {
        identity: Some("http://example.org/ns/aliceIdentity".into()),
        ..Default::default()
    };
    let wrapped = fluree
        .db_with_policy(data_id, &opts)
        .await
        .expect("identity + config policyClass must not fail closed");

    let emails = fluree
        .query(
            &wrapped,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "select": ["?who", "?email"],
                "where": {"@id": "?who", "ex:email": "?email"}
            }),
        )
        .await
        .expect("query emails under cross-ledger identity binding");
    let rendered = emails
        .to_jsonld(&wrapped.snapshot)
        .expect("jsonld")
        .to_string();
    assert!(
        rendered.contains("alice@flur.ee"),
        "aliceIdentity must see its own user's email via ?$identity binding, got {rendered}"
    );
    assert!(
        !rendered.contains("bob@flur.ee"),
        "aliceIdentity must NOT see bob's email — M's owner-only rule must filter it, got {rendered}"
    );
}

/// Combining `opts.identity` with cross-ledger `f:policySource` is
/// a fail-closed config error when no policy class is available
/// anywhere (request or config): the identity is bind-only and can't
/// select rules, so the operator must name which classes govern.
#[tokio::test]
async fn cross_ledger_plus_identity_mode_fails_closed() {
    let fluree = FlureeBuilder::memory().build_memory();

    let model_id = "test/cross-ledger-e2e/id-model:main";
    let model = genesis_ledger(&fluree, model_id).await;
    let policy_graph_iri = "http://example.org/id-policies";
    fluree
        .stage_owned(model)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:rule1 rdf:type f:AccessPolicy ; f:action f:view ; f:allow true .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M");

    let data_id = "test/cross-ledger-e2e/id-data:main";
    let data = genesis_ledger(&fluree, data_id).await;

    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");

    let opts = GovernanceOptions {
        identity: Some("http://example.org/users/alice".into()),
        ..Default::default()
    };

    let err = fluree
        .db_with_policy(data_id, &opts)
        .await
        .expect_err("identity + cross-ledger must fail closed");

    let msg = err.to_string();
    assert!(
        msg.contains("identity") && msg.contains("cross-ledger"),
        "expected fail-closed diagnostic mentioning both, got: {msg}"
    );
}

/// Two class-targeted `f:query` rules in M govern the same class in D.
/// Whichever the materializer loads first, an identity that satisfies
/// either rule must see the instance, and the answer must be stable across
/// re-materializations (each M commit produces a fresh governance-cache
/// key). Before the fix, the evaluator denied on the first failing targeted
/// f:query and the load order came from a `HashSet`, so roughly half of the
/// M versions denied one identity or the other.
#[tokio::test]
async fn multiple_targeted_query_rules_any_allow_grants_across_materializations() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ctx = json!({"ex": "http://example.org/", "f": "https://ns.flur.ee/db#"});

    let model_id = "test/cross-ledger-e2e/multi-query-model:main";
    let mut model = fluree
        .insert(
            genesis_ledger(&fluree, model_id).await,
            &json!({"@context": ctx, "@graph": [
                {"@id": "ex:one-hop", "@type": "f:AccessPolicy", "f:action": {"@id": "f:view"},
                 "f:onClass": [{"@id": "ex:Line"}],
                 "f:query": "{\"where\":{\"@id\":\"?$this\",\"http://example.org/supplier\":{\"@id\":\"?$identity\"}}}"},
                {"@id": "ex:two-hop", "@type": "f:AccessPolicy", "f:action": {"@id": "f:view"},
                 "f:onClass": [{"@id": "ex:Line"}],
                 "f:query": "{\"where\":{\"@id\":\"?$this\",\"http://example.org/supplier\":{\"@id\":\"?rec\",\"http://example.org/canonical\":{\"@id\":\"?$identity\"}}}}"}
            ]}),
        )
        .await
        .expect("seed M rules")
        .ledger;

    let data_id = "test/cross-ledger-e2e/multi-query-data:main";
    let data = fluree
        .insert(
            genesis_ledger(&fluree, data_id).await,
            &json!({"@context": ctx, "@graph": [
                {"@id": "ex:acme", "@type": "ex:Supplier"},
                {"@id": "ex:acme-rome", "@type": "ex:SupplierRecord", "ex:canonical": {"@id": "ex:acme"}},
                {"@id": "ex:line1", "@type": "ex:Line", "ex:supplier": {"@id": "ex:acme-rome"}},
                {"@id": "ex:line2", "@type": "ex:Line", "ex:supplier": {"@id": "ex:nobody"}}
            ]}),
        )
        .await
        .expect("seed D")
        .ledger;
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow false ; f:policyClass f:AccessPolicy ;
                                 f:policySource <urn:cfg:ref> .
                <urn:cfg:ref> rdf:type f:GraphRef ; f:graphSource <urn:cfg:src> .
                <urn:cfg:src> f:ledger <{model_id}> ; f:graphSelector f:defaultGraph .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");

    let lines = |identity: &str| {
        let opts = GovernanceOptions {
            identity: Some(identity.into()),
            ..Default::default()
        };
        let fluree = &fluree;
        async move {
            let wrapped = fluree
                .db_with_policy(data_id, &opts)
                .await
                .expect("db_with_policy");
            fluree
                .query(
                    &wrapped,
                    &json!({"@context": {"ex": "http://example.org/"}, "select": ["?l"],
                            "where": {"@id": "?l", "@type": "ex:Line"}}),
                )
                .await
                .expect("query")
                .to_jsonld(&wrapped.snapshot)
                .expect("jsonld")
        }
    };

    for round in 0..16 {
        // Unrelated M commit: new resolved_t, fresh materialization.
        model = fluree
            .insert(
                model,
                &json!({"@context": ctx, "@id": "ex:tick", "ex:n": round}),
            )
            .await
            .expect("tick")
            .ledger;
        assert_eq!(
            lines("http://example.org/acme").await,
            json!([["ex:line1"]]),
            "round {round}: two-hop rule must grant acme"
        );
        assert_eq!(
            lines("http://example.org/acme-rome").await,
            json!([["ex:line1"]]),
            "round {round}: one-hop rule must grant acme-rome"
        );
    }
}

const USER_POLICY_GRAPH: &str = "http://example.org/m-policies";

/// Commit model ledger `model`'s one policy, in a named graph: users are
/// visible only if `allow`.
async fn seed_user_policy(fluree: &fluree_db_api::Fluree, model: &str, allow: bool) {
    fluree
        .stage_owned(genesis_ledger(fluree, &format!("{model}:main")).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex:   <http://example.org/ns/> .

            GRAPH <{USER_POLICY_GRAPH}> {{
                ex:users
                    rdf:type    f:AccessPolicy ;
                    f:action    f:view ;
                    f:onClass   ex:User ;
                    f:allow     {allow} .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M");
}

/// Drop model ledger `model` and create it again with the policy `allow`
/// picks. Its one commit puts the new ledger at the dropped one's `t`.
async fn recreate_user_policy(fluree: &fluree_db_api::Fluree, model: &str, allow: bool) {
    fluree
        .drop_ledger(model, fluree_db_api::DropMode::Hard)
        .await
        .expect("drop M");
    seed_user_policy(fluree, model, allow).await;
}

/// Data ledger `data_id` holds one user, and enforces `model`'s user policy
/// with nothing allowed by default.
async fn seed_data_governed_by(fluree: &fluree_db_api::Fluree, data_id: &str, model: &str) {
    let data = fluree
        .insert(
            genesis_ledger(fluree, data_id).await,
            &json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@id": "ex:alice", "@type": "ex:User", "ex:name": "Alice"
            }),
        )
        .await
        .expect("seed D")
        .ledger;
    let config_iri = config_graph_iri(data_id);
    fluree
        .stage_owned(data)
        .upsert_turtle(&format!(
            r"
            @prefix f:    <https://ns.flur.ee/db#> .
            @prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow false .
                <urn:cfg:policy> f:policyClass f:AccessPolicy .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model}:main> ;
                                     f:graphSelector <{USER_POLICY_GRAPH}> .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed D config");
}

/// The users `fluree`'s policy view of `data_id` shows.
async fn visible_users(fluree: &fluree_db_api::Fluree, data_id: &str) -> serde_json::Value {
    let wrapped = fluree
        .db_with_policy(data_id, &GovernanceOptions::default())
        .await
        .expect("db_with_policy");
    fluree
        .query(
            &wrapped,
            &json!({"@context": {"ex": "http://example.org/ns/"}, "select": "?u",
                    "where": {"@id": "?u", "@type": "ex:User"}}),
        )
        .await
        .expect("query")
        .to_jsonld(&wrapped.snapshot)
        .expect("jsonld")
}

/// A model ledger dropped and created again under its name restarts at the
/// same `t`. The policies D enforces are the new ledger's, never the dropped
/// one's cached at that `t`.
#[tokio::test]
async fn recreated_model_ledger_policies_replace_the_dropped_ones() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model = "test/cross-ledger-recreate/model";
    let data_id = "test/cross-ledger-recreate/data:main";
    seed_user_policy(&fluree, model, false).await;
    seed_data_governed_by(&fluree, data_id, model).await;
    assert_eq!(
        visible_users(&fluree, data_id).await,
        json!([]),
        "M denies users"
    );

    recreate_user_policy(&fluree, model, true).await;
    assert_eq!(
        visible_users(&fluree, data_id).await,
        json!(["ex:alice"]),
        "the new M, at the dropped M's t, allows users"
    );
}

/// The same, with M recreated by another instance sharing the storage and
/// nameservice. Nothing clears this instance's cached handle of the dropped
/// M, which sits at the `t` the new M reaches; the policies are still read
/// from the new M.
#[tokio::test]
async fn model_ledger_recreated_by_another_instance_replaces_the_dropped_policies() {
    let (writer, reader) = instances_sharing_storage();
    let model = "test/cross-ledger-recreate-shared/model";
    let data_id = "test/cross-ledger-recreate-shared/data:main";
    seed_user_policy(&writer, model, true).await;
    seed_data_governed_by(&writer, data_id, model).await;
    assert_eq!(
        visible_users(&reader, data_id).await,
        json!(["ex:alice"]),
        "M allows users, and the reader caches M"
    );

    recreate_user_policy(&writer, model, false).await;
    assert_eq!(
        visible_users(&writer, data_id).await,
        json!([]),
        "the writer enforces the new M"
    );
    assert_eq!(
        visible_users(&reader, data_id).await,
        json!([]),
        "the reader enforces the new M, not its cached handle of the dropped one"
    );
}

/// Policy is the exception to "a config write never depends on a model
/// ledger": policy decides who may write the config, so a cross-ledger
/// `f:policySource` whose model ledger is gone still fails every write
/// closed, config writes included. Every surface that applies config policy
/// to a write builds its context with `build_transact_policy_context`, which
/// refuses here even for a request with no policy inputs of its own.
#[tokio::test]
async fn dropped_policy_model_still_fails_writes_closed() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_name = "test/cross-ledger-e2e/dropped-policy-model";
    let model_id = format!("{model_name}:main");
    let policy_graph_iri = "http://example.org/governance/policy";
    fluree
        .stage_owned(genesis_ledger(&fluree, &model_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:  <https://ns.flur.ee/db#> .
            @prefix ex: <http://example.org/ns/> .

            GRAPH <{policy_graph_iri}> {{
                ex:allowAll a f:AccessPolicy ;
                            f:action f:view, f:modify ;
                            f:allow true .
            }}
        "
        ))
        .execute()
        .await
        .expect("seed M policy graph");

    let data_id = "test/cross-ledger-e2e/dropped-policy-data:main";
    let data = fluree
        .stage_owned(genesis_ledger(&fluree, data_id).await)
        .upsert_turtle(&format!(
            r"
            @prefix f:   <https://ns.flur.ee/db#> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

            GRAPH <{config_iri}> {{
                <urn:cfg:main> rdf:type f:LedgerConfig .
                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                <urn:cfg:policy> f:defaultAllow true .
                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                     f:graphSource <urn:cfg:policy-src> .
                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                     f:graphSelector <{policy_graph_iri}> .
            }}
        ",
            config_iri = config_graph_iri(data_id),
        ))
        .execute()
        .await
        .expect("seed D cross-ledger policy config")
        .ledger;
    fluree
        .drop_ledger(model_name, fluree_db_api::DropMode::Soft)
        .await
        .expect("drop M");

    let err = fluree_db_api::build_transact_policy_context(
        &fluree,
        &data.snapshot,
        data.novelty.as_ref(),
        Some(data.novelty.as_ref()),
        data.t(),
        &GovernanceOptions::default(),
    )
    .await
    .expect_err("an unresolvable policy source fails every write closed");
    assert!(
        err.to_string().contains(model_name) || err.to_string().contains("not present"),
        "the refusal names the missing model ledger: {err}"
    );
}

/// A write's policies and the class hierarchy they are expanded over come from
/// one version of their model ledger, though it commits between the two reads.
///
/// The commit withdraws the grant to modify reports and makes secrets reports.
/// A secret may be written at neither version, only under the old grant and
/// the new hierarchy together. A report may be written at the first only.
#[tokio::test]
async fn a_write_policy_and_its_hierarchy_read_one_model_version() {
    use crate::support::recording_ns::RecordingLookups;
    use fluree_db_api::NameServiceMode;
    let storage = fluree_db_core::MemoryStorage::new();
    let names = std::sync::Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let writer = std::sync::Arc::new(
        FlureeBuilder::memory()
            .build_with(storage.clone(), NameServiceMode::ReadWrite(names.clone())),
    );
    let recording = std::sync::Arc::new(RecordingLookups::new(names));
    let reader =
        FlureeBuilder::memory().build_with(storage, NameServiceMode::ReadOnly(recording.clone()));

    let model_id = "test/cross-ledger-write/one-version-model:main";
    let grant = json!({
        "@id": "ex:editReports", "@type": "f:AccessPolicy",
        "f:onClass": {"@id": "ex:Report"},
        "f:action": {"@id": "f:modify"}, "f:allow": true
    });
    let context = json!({
        "ex": "http://example.org/ns/",
        "f": "https://ns.flur.ee/db#",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#"
    });
    let model = writer
        .insert(
            genesis_ledger(&writer, model_id).await,
            &json!({"@context": context, "@graph": [grant]}),
        )
        .await
        .expect("seed M")
        .ledger;

    let data_id = "test/cross-ledger-write/one-version-data:main";
    let seeded = writer
        .insert(
            genesis_ledger(&writer, data_id).await,
            &json!({"@context": context, "@graph": [
                {"@id": "ex:r0", "@type": "ex:Report", "ex:title": "report"},
                {"@id": "ex:s0", "@type": "ex:Secret", "ex:title": "secret"}
            ]}),
        )
        .await
        .expect("seed D");
    let data = writer
        .stage_owned(seeded.ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            GRAPH <{config_iri}> {{
                <urn:cfg:main> a f:LedgerConfig ;
                    f:policyDefaults <urn:cfg:policy> ;
                    f:reasoningDefaults <urn:cfg:reasoning> .
                <urn:cfg:policy> f:defaultAllow false ; f:policySource <urn:cfg:ref> .
                <urn:cfg:reasoning> f:schemaSource <urn:cfg:ref> .
                <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:src> .
                <urn:cfg:src> f:ledger <{model_id}> ; f:graphSelector f:defaultGraph .
            }}
        ",
            config_iri = config_graph_iri(data_id),
        ))
        .execute()
        .await
        .expect("configure D")
        .ledger;

    let policy = || async {
        fluree_db_api::build_transact_policy_context(
            &reader,
            &data.snapshot,
            data.novelty.as_ref(),
            Some(data.novelty.as_ref()),
            data.t(),
            &GovernanceOptions::default(),
        )
        .await
        .expect("policy")
        .expect("a configured policy source governs writes")
    };
    let may_write = |policy: fluree_db_api::PolicyContext, subject: &'static str, note: i32| {
        let writer = &writer;
        async move {
            let turtle =
                format!("<http://example.org/ns/{subject}> <http://example.org/ns/note> {note} .");
            let written = writer
                .insert_turtle_with_opts(
                    writer.ledger(data_id).await.expect("D"),
                    &turtle,
                    fluree_db_api::TxnOpts::default(),
                    fluree_db_api::CommitOpts::default(),
                    &fluree_db_api::IndexConfig {
                        reindex_min_bytes: 100_000,
                        reindex_max_bytes: 1_000_000_000,
                    },
                    Some(&policy),
                )
                .await;
            match written {
                Ok(_) => true,
                Err(fluree_db_api::ApiError::Transact(
                    fluree_db_api::TransactError::PolicyViolation(_),
                )) => false,
                Err(e) => panic!("{subject}: {e}"),
            }
        }
    };

    let before = policy().await;
    let commit = {
        let writer = std::sync::Arc::clone(&writer);
        async move {
            writer
                .update(
                    model,
                    &json!({
                        "@context": context,
                        "delete": grant,
                        "insert": {"@id": "ex:Secret", "rdfs:subClassOf": {"@id": "ex:Report"}}
                    }),
                )
                .await
                .expect("commit to M");
        }
    };
    recording.after_next_live_head(model_id, commit);
    let during = policy().await;
    let after = policy().await;

    let mut allowed = Vec::new();
    for (note, (when, policy)) in
        (0..).zip([("before", before), ("during", during), ("after", after)])
    {
        let report = may_write(policy.clone(), "r0", note).await;
        let secret = may_write(policy, "s0", note).await;
        allowed.push((when, report, secret));
    }
    assert_eq!(
        allowed,
        [
            ("before", true, false),
            ("during", true, false),
            ("after", false, false)
        ],
        "(when the policy was built, a report may be written, a secret may be written)"
    );
}

/// A write reads its uniqueness constraints from the model version its policy
/// was read from, though the model commits in between.
///
/// The commit withdraws the grant to write and the rule that emails are
/// unique. A duplicate email may be written at neither version: the first
/// refuses it as a duplicate, the second refuses every write.
#[tokio::test]
async fn a_write_reads_its_constraints_at_its_policys_model_version() {
    let fluree = FlureeBuilder::memory().build_memory();
    let model_id = "test/cross-ledger-write/constraints-model:main";
    let context = json!({"ex": "http://example.org/ns/", "f": "https://ns.flur.ee/db#"});
    let rules = json!([
        {"@id": "ex:writeAll", "@type": "f:AccessPolicy",
         "f:action": {"@id": "f:modify"}, "f:allow": true},
        {"@id": "ex:email", "f:enforceUnique": true}
    ]);
    let model = fluree
        .insert(
            genesis_ledger(&fluree, model_id).await,
            &json!({"@context": context, "@graph": rules}),
        )
        .await
        .expect("seed M")
        .ledger;

    let data_id = "test/cross-ledger-write/constraints-data:main";
    let seeded = fluree
        .insert(
            genesis_ledger(&fluree, data_id).await,
            &json!({"@context": context, "@id": "ex:a", "ex:email": "a@example.org"}),
        )
        .await
        .expect("seed D");
    fluree
        .stage_owned(seeded.ledger)
        .upsert_turtle(&format!(
            r"
            @prefix f: <https://ns.flur.ee/db#> .
            GRAPH <{config_iri}> {{
                <urn:cfg:main> a f:LedgerConfig ;
                    f:policyDefaults <urn:cfg:policy> ;
                    f:transactDefaults <urn:cfg:transact> .
                <urn:cfg:policy> f:defaultAllow false ; f:policySource <urn:cfg:ref> .
                <urn:cfg:transact> f:uniqueEnabled true ; f:constraintsSource <urn:cfg:ref> .
                <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:src> .
                <urn:cfg:src> f:ledger <{model_id}> ; f:graphSelector f:defaultGraph .
            }}
        ",
            config_iri = config_graph_iri(data_id),
        ))
        .execute()
        .await
        .expect("configure D");

    let policy = || async {
        let data = fluree.ledger(data_id).await.expect("D");
        fluree_db_api::build_transact_policy_context(
            &fluree,
            &data.snapshot,
            data.novelty.as_ref(),
            Some(data.novelty.as_ref()),
            data.t(),
            &GovernanceOptions::default(),
        )
        .await
        .expect("policy")
        .expect("a configured policy source governs writes")
    };
    // What refused a write of `email` to `subject`, if anything.
    let refusal = |policy: fluree_db_api::PolicyContext,
                   subject: &'static str,
                   email: &'static str| {
        let fluree = &fluree;
        async move {
            let turtle = format!(
                "<http://example.org/ns/{subject}> <http://example.org/ns/email> \"{email}\" ."
            );
            let written = fluree
                .insert_turtle_with_opts(
                    fluree.ledger(data_id).await.expect("D"),
                    &turtle,
                    fluree_db_api::TxnOpts::default(),
                    fluree_db_api::CommitOpts::default(),
                    &fluree_db_api::IndexConfig {
                        reindex_min_bytes: 100_000,
                        reindex_max_bytes: 1_000_000_000,
                    },
                    Some(&policy),
                )
                .await;
            match written {
                Ok(_) => None,
                Err(fluree_db_api::ApiError::Transact(
                    fluree_db_api::TransactError::PolicyViolation(_),
                )) => Some("policy"),
                Err(e) if e.to_string().contains("Unique constraint violation") => Some("unique"),
                Err(e) => panic!("{subject}: {e}"),
            }
        }
    };

    let before = policy().await;
    fluree
        .update(model, &json!({"@context": context, "delete": rules}))
        .await
        .expect("commit to M");

    assert_eq!(
        refusal(before.clone(), "b", "a@example.org").await,
        Some("unique"),
        "a duplicate under the policy read before the commit"
    );
    assert_eq!(
        refusal(before, "c", "c@example.org").await,
        None,
        "a new email under the policy read before the commit"
    );
    assert_eq!(
        refusal(policy().await, "d", "d@example.org").await,
        Some("policy"),
        "under the policy read after the commit"
    );
}

#[derive(Clone, Copy, Debug)]
enum WriteLane {
    JsonLd,
    Turtle,
    /// The JSON-LD write as the second operation of a `Transaction` whose
    /// first registers `http://hr.example/`.
    SecondOperation,
}

/// One write to `data_id` under the policy `opts` and the ledger's config
/// select, built on the ledger as it stands before the write.
async fn write_under_policy(
    fluree: &fluree_db_api::Fluree,
    data_id: &str,
    opts: &GovernanceOptions,
    lane: WriteLane,
    (jsonld, turtle): (&serde_json::Value, &str),
) -> fluree_db_api::Result<()> {
    if let WriteLane::SecondOperation = lane {
        use fluree_db_api::{CommitOpts, TransactionOptions, TxnOperation};
        let mut txn = fluree
            .begin_transaction(
                data_id,
                TransactionOptions {
                    governance: opts.clone(),
                    ..Default::default()
                },
            )
            .await?;
        txn.stage(TxnOperation::Insert(json!({
            "@id": "http://example.org/ns/seed2",
            "http://hr.example/other": 1
        })))
        .await?;
        txn.stage(TxnOperation::Insert(jsonld.clone())).await?;
        return txn.commit(CommitOpts::default()).await.map(|_| ());
    }
    let data = fluree.ledger(data_id).await.expect("D");
    let policy = fluree_db_api::build_transact_policy_context(
        fluree,
        &data.snapshot,
        data.novelty.as_ref(),
        Some(data.novelty.as_ref()),
        data.t(),
        opts,
    )
    .await
    .expect("policy")
    .expect("a policy governs the write");
    drop(data);
    let graph = fluree.graph(data_id);
    let write = graph.transact();
    let write = match lane {
        WriteLane::JsonLd => write.insert(jsonld),
        WriteLane::Turtle => write.insert_turtle(turtle),
        WriteLane::SecondOperation => unreachable!("staged as a Transaction above"),
    };
    write.policy(policy).commit().await.map(|_| ())
}

/// A modify rule whose target sits in a namespace the write is the first to
/// register on the data ledger, and the same rule once the namespace is
/// registered.
#[tokio::test]
async fn modify_rule_targets_in_a_new_namespace() {
    const F: &str = "https://ns.flur.ee/db#";
    let inline = |action: &str, target: &str, iri: &str| GovernanceOptions {
        policy: Some(json!([{
            "@id": "http://example.org/ns/rule",
            format!("{F}action"): [{"@id": format!("{F}{action}")}],
            format!("{F}{target}"): [{"@id": iri}],
            format!("{F}allow"): false
        }])),
        default_allow: Some(true),
        ..Default::default()
    };
    let model = |action: &str, target: &str, iri: &str| {
        format!(
            "<http://example.org/ns/rule> a f:AccessPolicy ; f:action f:{action} ; \
             f:{target} <{iri}> ; f:allow false ."
        )
    };
    let grade = "http://hr.example/grade";
    let record = "http://hr.example/Record";
    let grade_write = (
        json!({"@id": "http://example.org/ns/alice", grade: 123}),
        format!("<http://example.org/ns/alice> <{grade}> 123 ."),
    );
    let record_write = (
        json!({"@id": "http://example.org/ns/r1", "@type": record}),
        format!("<http://example.org/ns/r1> a <{record}> ."),
    );
    // (label, the model ledger's rule or an inline one, the refused write)
    let cases = [
        (
            "model rule on a property",
            Some(model("modify", "onProperty", grade)),
            GovernanceOptions::default(),
            &grade_write,
        ),
        (
            "inline rule on a property",
            None,
            inline("modify", "onProperty", grade),
            &grade_write,
        ),
        (
            "model rule on a class",
            Some(model("create", "onClass", record)),
            GovernanceOptions::default(),
            &record_write,
        ),
        (
            "inline rule on a class",
            None,
            inline("create", "onClass", record),
            &record_write,
        ),
    ];

    let mut failures = Vec::new();
    let mut n = 0;
    for (label, model_rule, opts, (jsonld, turtle)) in &cases {
        for lane in [
            WriteLane::JsonLd,
            WriteLane::Turtle,
            WriteLane::SecondOperation,
        ] {
            for registered in [false, true] {
                n += 1;
                let fluree = FlureeBuilder::memory().build_memory();
                let data_id = format!("test/cross-ledger-e2e/new-ns-data-{n}:main");
                let config = match model_rule {
                    None => String::new(),
                    Some(rule) => {
                        let model_id = format!("test/cross-ledger-e2e/new-ns-model-{n}:main");
                        let policy_graph_iri = "http://example.org/governance/policy";
                        fluree
                            .stage_owned(genesis_ledger(&fluree, &model_id).await)
                            .upsert_turtle(&format!(
                                "@prefix f: <https://ns.flur.ee/db#> .
                                 GRAPH <{policy_graph_iri}> {{ {rule} }}"
                            ))
                            .execute()
                            .await
                            .expect("seed M policy graph");
                        format!(
                            r"
                            GRAPH <{config_iri}> {{
                                <urn:cfg:main> rdf:type f:LedgerConfig .
                                <urn:cfg:main> f:policyDefaults <urn:cfg:policy> .
                                <urn:cfg:policy> f:defaultAllow true .
                                <urn:cfg:policy> f:policySource <urn:cfg:policy-ref> .
                                <urn:cfg:policy-ref> rdf:type f:GraphRef ;
                                                     f:graphSource <urn:cfg:policy-src> .
                                <urn:cfg:policy-src> f:ledger <{model_id}> ;
                                                     f:graphSelector <{policy_graph_iri}> .
                            }}",
                            config_iri = config_graph_iri(&data_id),
                        )
                    }
                };
                let registers = if registered {
                    "<http://example.org/ns/seed> <http://hr.example/other> 1 ."
                } else {
                    "<http://example.org/ns/seed> <http://example.org/ns/other> 1 ."
                };
                fluree
                    .stage_owned(genesis_ledger(&fluree, &data_id).await)
                    .upsert_turtle(&format!(
                        "@prefix f:   <https://ns.flur.ee/db#> .
                         @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
                         {registers}
                         {config}"
                    ))
                    .execute()
                    .await
                    .expect("seed D");

                match write_under_policy(&fluree, &data_id, opts, lane, (jsonld, turtle)).await {
                    Err(fluree_db_api::ApiError::Transact(
                        fluree_db_api::TransactError::PolicyViolation(_),
                    )) => {}
                    other => failures.push(format!(
                        "{label}, {lane:?}, namespace registered before: {registered}: {:?}",
                        other.map(|()| "committed")
                    )),
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A post-state condition naming a property in a namespace the write is the
/// first to register reads the write's own flakes, as it does once the
/// namespace is registered.
#[tokio::test]
async fn post_state_condition_in_a_new_namespace() {
    let approved = "http://hr.example/approved";
    let locked = "http://hr.example/locked";
    let cypher_approved = format!("MATCH (t {{`{approved}`: true}}) WHERE id(t) = $this RETURN t");
    // (label, the condition, the write, whether the condition holds for it)
    let cases = [
        (
            "sparql, holds",
            json!({"@type": "f:sparql", "@value": format!("ASK {{ $this <{approved}> true }}")}),
            json!({"@id": "http://example.org/ns/doc1", approved: true}),
            true,
        ),
        (
            "json-ld, holds",
            json!({"@type": "@json", "@value": {"where": {"@id": "?$this", approved: true}}}),
            json!({"@id": "http://example.org/ns/doc1", approved: true}),
            true,
        ),
        (
            "sparql, does not hold",
            json!({"@type": "f:sparql", "@value": format!(
                "ASK {{ $this ?p ?o FILTER NOT EXISTS {{ $this <{locked}> true }} }}"
            )}),
            json!({"@id": "http://example.org/ns/doc1", locked: true}),
            false,
        ),
        (
            "cypher, holds",
            json!({"@type": "f:cypher", "@value": cypher_approved}),
            json!({"@id": "http://example.org/ns/doc1", approved: true}),
            true,
        ),
        (
            "cypher, does not hold",
            json!({"@type": "f:cypher", "@value": cypher_approved}),
            json!({"@id": "http://example.org/ns/doc1", approved: false}),
            false,
        ),
    ];

    let mut failures = Vec::new();
    let mut n = 0;
    for (label, condition, doc, holds) in &cases {
        for registered in [false, true] {
            n += 1;
            let fluree = FlureeBuilder::memory().build_memory();
            let data_id = format!("test/cross-ledger-e2e/post-state-new-ns-{n}:main");
            let registers = if registered {
                "<http://example.org/ns/seed> <http://hr.example/other> 1 ."
            } else {
                "<http://example.org/ns/seed> <http://example.org/ns/other> 1 ."
            };
            fluree
                .stage_owned(genesis_ledger(&fluree, &data_id).await)
                .upsert_turtle(registers)
                .execute()
                .await
                .expect("seed D");
            let opts = GovernanceOptions {
                policy: Some(json!([
                    {"@id": "ex:viewAll", "f:action": "f:view", "f:allow": true},
                    {"@id": "ex:conditional", "f:action": "f:modify",
                     "f:queryState": {"@id": "f:postState"}, "f:query": condition}
                ])),
                default_allow: Some(false),
                ..Default::default()
            };
            let written =
                write_under_policy(&fluree, &data_id, &opts, WriteLane::JsonLd, (doc, "")).await;
            let as_expected = match &written {
                Ok(()) => *holds,
                Err(fluree_db_api::ApiError::Transact(
                    fluree_db_api::TransactError::PolicyViolation(_),
                )) => !*holds,
                Err(_) => false,
            };
            if !as_expected {
                failures.push(format!(
                    "{label}, namespace registered before: {registered}: {:?}",
                    written.map(|()| "committed")
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
